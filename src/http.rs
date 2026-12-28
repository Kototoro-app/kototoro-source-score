//! 4 个路由、ETag、压缩协商、错误格式（设计稿第 2 章）。
use crate::db::{Cmd, IngestError, MAX_WRITES};
use crate::limit::Limiter;
use crate::model::*;
use crate::pow;
use crate::snapshot::Snapshots;
use arc_swap::ArcSwap;
use axum::body::{to_bytes, Body, Bytes};
use axum::extract::{RawQuery, State};
use axum::http::header::*;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use serde_json::json;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Semaphore};

/// 同时读取的请求体上限，配合 64 KiB 正文把在途内存封在 4 MiB。
pub const MAX_BODIES: usize = 64;
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const BUSY_RETRY: i64 = 300;

/// 只有「原因 → 次数」，不含任何标识。原因均为静态字符串，因此有界。
#[derive(Default)]
pub struct Stats(Mutex<BTreeMap<&'static str, u64>>);

impl Stats {
    pub fn add(&self, reason: &'static str, n: u32) {
        if n > 0 {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner).entry(reason).or_default() += u64::from(n);
        }
    }
    pub fn take(&self) -> BTreeMap<&'static str, u64> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

pub struct App {
    pub tx: mpsc::Sender<Cmd>,
    pub live: Arc<ArcSwap<Snapshots>>,
    pub limiter: Mutex<Limiter>,
    pub stats: Arc<Stats>,
    pub bodies: Semaphore,
    pub pow_bits: u32,
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/v1/sources/scores", get(scores))
        .route("/v1/sources/probes", post(probes))
        .route("/v1/meta", get(meta))
        .route("/healthz", get(healthz))
        .fallback(|| async { error(StatusCode::NOT_FOUND, "not_found", None) })
        .with_state(app)
}

fn json_response(status: StatusCode, cache: &'static str, body: String) -> Response {
    (status, [(CONTENT_TYPE, "application/json"), (CACHE_CONTROL, cache)], body).into_response()
}

fn error(status: StatusCode, code: &'static str, retry_after: Option<i64>) -> Response {
    let Some(secs) = retry_after.map(|s| s.max(1)) else {
        return json_response(status, "no-store", json!({ "error": code }).to_string());
    };
    let body = json!({ "error": code, "retry_after": secs }).to_string();
    let mut r = json_response(status, "no-store", body);
    r.headers_mut().insert(RETRY_AFTER, HeaderValue::from(secs));
    r
}

/// 服务只监听回环，X-Forwarded-For 由 Caddy 覆盖写入，取最后一个值。
fn client_ip(headers: &HeaderMap) -> IpAddr {
    headers
        .get_all("x-forwarded-for")
        .iter()
        .next_back()
        .and_then(|v| v.to_str().ok()?.rsplit(',').next()?.trim().parse().ok())
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST))
}

fn read_limited(app: &App, headers: &HeaderMap) -> Option<Response> {
    let mut l = app.limiter.lock().unwrap_or_else(PoisonError::into_inner);
    let wait = l.read(client_ip(headers), crate::now()).err()?;
    app.stats.add("read_limited", 1);
    Some(error(StatusCode::TOO_MANY_REQUESTS, "rate_limited", Some(wait)))
}

/// 返回 (br, gzip) 是否可接受。只看 q 是否为 0；服务端固定偏好 br。
fn accepted_encodings(headers: &HeaderMap) -> (bool, bool) {
    let (mut br, mut gzip, mut any) = (None, None, None);
    for item in headers.get_all(ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')) {
        let mut parts = item.split(';').map(str::trim);
        let name = parts.next().unwrap_or("");
        let ok = parts
            .find_map(|p| p.strip_prefix("q=").or(p.strip_prefix("Q=")))
            .map_or(Some(1.0), |q| q.trim().parse::<f32>().ok())
            .is_some_and(|q| q > 0.0);
        let slot = match name.to_ascii_lowercase().as_str() {
            "br" => &mut br,
            "gzip" | "x-gzip" => &mut gzip,
            "*" => &mut any,
            _ => continue,
        };
        *slot = Some(ok);
    }
    let any = any.unwrap_or(false);
    (br.unwrap_or(any), gzip.unwrap_or(any))
}

/// 弱比较：忽略 `W/`，支持列表与 `*`。
fn etag_matches(headers: &HeaderMap, etag: &HeaderValue) -> bool {
    let strip = |s: &str| s.trim().trim_start_matches("W/").to_owned();
    let own = strip(etag.to_str().unwrap_or(""));
    headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|t| t.trim() == "*" || strip(t) == own)
}

async fn scores(State(app): State<Arc<App>>, RawQuery(query): RawQuery, headers: HeaderMap) -> Response {
    if let Some(r) = read_limited(&app, &headers) {
        return r;
    }
    let region = query.as_deref().and_then(|q| q.split('&').find_map(|p| p.strip_prefix("region=")));
    let snap = app.live.load().by_region[query_region(region)].clone();
    let mut out = HeaderMap::with_capacity(8);
    out.insert(ETAG, snap.etag.clone());
    out.insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    out.insert(CACHE_CONTROL, HeaderValue::from_static("public, max-age=3600, stale-if-error=604800"));
    if etag_matches(&headers, &snap.etag) {
        return (StatusCode::NOT_MODIFIED, out).into_response();
    }
    out.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let body: Bytes = match accepted_encodings(&headers) {
        (true, _) => {
            out.insert(CONTENT_ENCODING, HeaderValue::from_static("br"));
            snap.br.clone()
        }
        (_, true) => {
            out.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            snap.gzip.clone()
        }
        _ => snap.plain.clone(),
    };
    (out, body).into_response()
}

async fn meta(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if let Some(r) = read_limited(&app, &headers) {
        return r;
    }
    let today = day_of(crate::now());
    let body = json!({
        "v": 1,
        "schema": crate::snapshot::SCHEMA,
        "algo": crate::score::ALGO,
        "pow_bits": app.pow_bits,
        "today": format_day(today),
        "upload_days": { "from": format_day(today - UPLOAD_DAYS), "to": format_day(today - 1) },
        "withdraw_days": { "from": format_day(today - WITHDRAW_DAYS), "to": format_day(today - 1) },
        "limits": {
            "body_bytes": MAX_BODY,
            "rows": MAX_ROWS,
            "sources": MAX_SOURCES,
            "writes_per_day": MAX_WRITES,
        },
    });
    json_response(StatusCode::OK, "public, max-age=300", body.to_string())
}

/// 写线程已退出时返回 503，便于外部发现。
async fn healthz(State(app): State<Arc<App>>) -> Response {
    if app.tx.is_closed() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "db_down", None);
    }
    json_response(StatusCode::OK, "no-store", json!({ "status": "ok" }).to_string())
}

type Refusal = (StatusCode, &'static str, Option<i64>);
const BUSY: Refusal = (StatusCode::SERVICE_UNAVAILABLE, "busy", Some(BUSY_RETRY));
const TOO_LARGE: Refusal = (StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", None);

fn refusal(r: Reject) -> Refusal {
    let (status, code) = match r {
        Reject::BadJson => (StatusCode::BAD_REQUEST, "bad_json"),
        Reject::UnsupportedVersion => (StatusCode::BAD_REQUEST, "unsupported_version"),
        Reject::BadRid => (StatusCode::BAD_REQUEST, "bad_rid"),
        Reject::BadProbe => (StatusCode::BAD_REQUEST, "bad_probe"),
        Reject::DayOutOfRange => (StatusCode::UNPROCESSABLE_ENTITY, "day_out_of_range"),
        Reject::TooManyRows => (StatusCode::UNPROCESSABLE_ENTITY, "too_many_rows"),
    };
    (status, code, None)
}

async fn probes(State(app): State<Arc<App>>, headers: HeaderMap, body: Body) -> Response {
    match accept(&app, &headers, body).await {
        Ok(a) => {
            app.stats.add("accepted", 1);
            app.stats.add("dropped_source", a.dropped.source);
            app.stats.add("dropped_duplicate", a.dropped.duplicate);
            app.stats.add("dropped_zero", a.dropped.zero);
            json_response(StatusCode::ACCEPTED, "no-store", json!(a).to_string())
        }
        Err((status, code, retry)) => {
            app.stats.add(code, 1);
            error(status, code, retry)
        }
    }
}

async fn read_body(app: &App, headers: &HeaderMap, body: Body) -> Result<Bytes, Refusal> {
    if headers.contains_key(CONTENT_ENCODING) {
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_encoding", None));
    }
    let declared = headers.get(CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if declared.is_some_and(|n| n > MAX_BODY as u64) {
        return Err(TOO_LARGE);
    }
    let _slot = app.bodies.try_acquire().map_err(|_| BUSY)?;
    match tokio::time::timeout(BODY_TIMEOUT, to_bytes(body, MAX_BODY)).await {
        Ok(Ok(b)) => Ok(b),
        Ok(Err(_)) => Err(TOO_LARGE), // 超长，或连接已断（此时响应无人接收）
        Err(_) => Err(BUSY),
    }
}

async fn accept(app: &App, headers: &HeaderMap, body: Body) -> Result<Accepted, Refusal> {
    let body = read_body(app, headers, body).await?;
    let now = crate::now();
    let batch = parse_batch(&body, pow::sha256(&body), day_of(now)).map_err(refusal)?;
    drop(body);

    if app.pow_bits > 0 {
        let nonce = headers.get("x-kss-pow").ok_or((StatusCode::FORBIDDEN, "pow_required", None))?;
        let (day, rid) = (format_day(batch.day), hex(&batch.rid));
        let ok = nonce.to_str().is_ok_and(|n| pow::verify(&day, &rid, &batch.body_hash, n, app.pow_bits));
        if !ok {
            return Err((StatusCode::FORBIDDEN, "pow_invalid", None));
        }
    }
    // 先占队列位再扣限额，避免 503 重试白白消耗额度
    let slot = app.tx.try_reserve().map_err(|_| BUSY)?;
    app.limiter
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .write(client_ip(headers), &batch.rid, batch.submitted, now)
        .map_err(|wait| (StatusCode::TOO_MANY_REQUESTS, "rate_limited", Some(wait)))?;
    let (reply, done) = oneshot::channel();
    slot.send(Cmd::Ingest { batch, reply });
    match done.await {
        Ok(Ok(a)) => Ok(a),
        Ok(Err(IngestError::Quota)) => {
            Err((StatusCode::TOO_MANY_REQUESTS, "rate_limited", Some(86_400 - now.rem_euclid(86_400))))
        }
        Ok(Err(IngestError::Db(e))) => {
            eprintln!("ingest: database error: {:?}", e.sqlite_error_code());
            Err(BUSY)
        }
        Err(_) => Err(BUSY),
    }
}
