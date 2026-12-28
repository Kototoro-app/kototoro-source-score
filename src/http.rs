//! 4 个路由、ETag、压缩协商、错误格式（设计稿第 2 章）。
use crate::db::{Cmd, IngestError, MAX_WRITES};
use crate::limit::Limiter;
use crate::model::*;
use crate::pow;
use crate::snapshot::Snapshots;
use crate::Signals;
use arc_swap::ArcSwap;
use axum::body::{to_bytes, Body, Bytes};
use axum::extract::{RawQuery, State};
use axum::http::header::*;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::serve::Listener;
use axum::Router;
use serde_json::json;
use std::collections::BTreeMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

/// 同时读取的请求体上限，配合 64 KiB 正文把在途内存封在 4 MiB。
pub const MAX_BODIES: usize = 64;
/// 同时处理的上传请求：正在读正文的，加上排队等写线程的。超出立即 503。
pub const MAX_INFLIGHT: usize = MAX_BODIES + crate::db::QUEUE;
/// 同时打开的连接数。多出的留在内核 backlog 里等待。
pub const MAX_CONNECTIONS: usize = 256;
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
/// 等写线程答复的上限，须短于反代的 response_header_timeout（15 秒）。
/// 超时即放弃该批：写线程发现没人等就不会再写。
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(12);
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
    pub inflight: Semaphore,
    /// 解析与 PoW 一次只做一个，做完让出线程，见 `accept`
    pub parsing: Semaphore,
    pub pow_bits: u32,
    pub reply_timeout: Duration,
    pub signals: Arc<Signals>,
}

impl App {
    pub fn new(tx: mpsc::Sender<Cmd>, live: Arc<ArcSwap<Snapshots>>, limiter: Limiter, pow_bits: u32) -> Self {
        App {
            tx,
            live,
            limiter: Mutex::new(limiter),
            stats: Default::default(),
            bodies: Semaphore::new(MAX_BODIES),
            inflight: Semaphore::new(MAX_INFLIGHT),
            parsing: Semaphore::new(1),
            pow_bits,
            reply_timeout: REPLY_TIMEOUT,
            signals: Default::default(),
        }
    }

    /// UTC 换日时换盐清表。由定时器调用，空闲时旧盐与哈希也不会过夜。
    pub fn roll_day(&self, now: i64) {
        let mut l = self.limiter.lock().unwrap_or_else(PoisonError::into_inner);
        l.roll(now);
        self.signals.salt_degraded.store(l.salt_degraded(), std::sync::atomic::Ordering::Relaxed);
    }
}

/// 限制同时打开的连接数：先占名额再 accept，名额随连接释放。
pub struct Limited {
    inner: TcpListener,
    slots: Arc<Semaphore>,
}

impl Limited {
    pub fn new(inner: TcpListener, max: usize) -> Self {
        Limited { inner, slots: Arc::new(Semaphore::new(max)) }
    }
}

pub struct Conn {
    io: TcpStream,
    _slot: Option<OwnedSemaphorePermit>,
}

impl Listener for Limited {
    type Io = Conn;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Conn, SocketAddr) {
        // 信号量从不关闭，因此总能拿到名额
        let slot = self.slots.clone().acquire_owned().await.ok();
        let (io, addr) = Listener::accept(&mut self.inner).await;
        (Conn { io, _slot: slot }, addr)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

impl AsyncRead for Conn {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context, buf: &mut ReadBuf) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Conn {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context,
        bufs: &[io::IoSlice],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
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

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Coding {
    Br,
    Gzip,
    Identity,
}

/// RFC 9110 的 qvalue，返回千分数。最多三位小数，范围 0–1，其他写法一律非法。
fn qvalue(s: &str) -> Option<u16> {
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    if !matches!(int, "0" | "1") || frac.len() > 3 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let q = int.parse::<u16>().ok()? * 1000 + format!("{frac:0<3}").parse::<u16>().ok()?;
    (q <= 1000).then_some(q)
}

/// 按 RFC 9110 §12.5.3 选择编码：取 q 最大者，同分时依次偏好 br、gzip、原文。
/// - 没有列出的 br / gzip 视为不接受，除非有 `*`；没有列出的原文可接受，但排在最后。
/// - q 非法的条目视为 q=0；同一编码重复出现时以最后一次为准。
/// - 三种表示全部被拒（原文须由 `identity;q=0` 或 `*;q=0` 明确拒绝）时返回 None，调用方答 406。
pub fn negotiate(headers: &HeaderMap) -> Option<Coding> {
    let (mut br, mut gzip, mut identity, mut any) = (None, None, None, None);
    for item in headers.get_all(ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')) {
        let mut parts = item.split(';').map(str::trim);
        let slot = match parts.next().unwrap_or("").to_ascii_lowercase().as_str() {
            "br" => &mut br,
            "gzip" | "x-gzip" => &mut gzip,
            "identity" => &mut identity,
            "*" => &mut any,
            _ => continue,
        };
        let q = parts.find_map(|p| {
            let (k, v) = p.split_once('=')?;
            k.trim().eq_ignore_ascii_case("q").then(|| qvalue(v.trim()).unwrap_or(0))
        });
        *slot = Some(q.unwrap_or(1000));
    }
    let q = |own: Option<u16>| own.or(any).unwrap_or(0);
    let mut best = (Coding::Identity, q(identity));
    for (coding, q) in [(Coding::Gzip, q(gzip)), (Coding::Br, q(br))] {
        if q > 0 && q >= best.1 {
            best = (coding, q);
        }
    }
    // 只有明确给出 q=0 才算拒绝原文，没提到不算
    let refused = best.1 == 0 && identity.or(any) == Some(0);
    (!refused).then_some(best.0)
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
    let Some(coding) = negotiate(&headers) else {
        let mut r = error(StatusCode::NOT_ACCEPTABLE, "not_acceptable", None);
        r.headers_mut().insert(VARY, HeaderValue::from_static("Accept-Encoding"));
        return r;
    };
    out.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let body: Bytes = match coding {
        Coding::Br => {
            out.insert(CONTENT_ENCODING, HeaderValue::from_static("br"));
            snap.br.clone()
        }
        Coding::Gzip => {
            out.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            snap.gzip.clone()
        }
        Coding::Identity => snap.plain.clone(),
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

/// 写线程已退出或正在关闭时返回 503；能服务但有待处理的问题（如过期伪名尚未从磁盘抹净）时为 degraded。
async fn healthz(State(app): State<Arc<App>>) -> Response {
    if app.tx.is_closed() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "db_down", None);
    }
    if app.signals.stopping() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", None);
    }
    let issues = app.signals.issues();
    let body = match issues.is_empty() {
        true => json!({ "status": "ok" }),
        false => json!({ "status": "degraded", "issues": issues }),
    };
    json_response(StatusCode::OK, "no-store", body.to_string())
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
            app.stats.add("dropped_budget", a.dropped.budget);
            app.stats.add("dropped_frozen", a.dropped.frozen);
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

/// 解析、校验与 PoW。全是 CPU 工作，按代价从低到高：结构不合格的正文不会走到哈希。
fn check(app: &App, headers: &HeaderMap, body: &[u8], now: i64) -> Result<Batch, Refusal> {
    let mut batch = parse_batch(body, [0; 32], day_of(now)).map_err(refusal)?;
    let nonce = headers.get("x-kss-pow");
    if app.pow_bits > 0 && nonce.is_none() {
        return Err((StatusCode::FORBIDDEN, "pow_required", None));
    }
    batch.body_hash = pow::sha256(body);
    if app.pow_bits > 0 {
        let (day, rid) = (format_day(batch.day), hex(&batch.rid));
        let ok = nonce
            .and_then(|n| n.to_str().ok())
            .is_some_and(|n| pow::verify(&day, &rid, &batch.body_hash, n, app.pow_bits));
        if !ok {
            return Err((StatusCode::FORBIDDEN, "pow_invalid", None));
        }
    }
    Ok(batch)
}

async fn accept(app: &App, headers: &HeaderMap, body: Body) -> Result<Accepted, Refusal> {
    let limited = |wait| (StatusCode::TOO_MANY_REQUESTS, "rate_limited", Some(wait));
    if app.signals.stopping() {
        return Err(BUSY);
    }
    // 从便宜到昂贵：并发名额与按 IP 的尝试次数都在读正文、解析、哈希之前检查
    let _inflight = app.inflight.try_acquire().map_err(|_| BUSY)?;
    let ip = client_ip(headers);
    app.limiter
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .attempt(ip, crate::now())
        .map_err(limited)?;
    let body = read_body(app, headers, body).await?;
    let now = crate::now();
    let batch = {
        // 单线程调度器会把就绪任务依次跑完。若几十个 64 KiB 正文同时就绪，读请求要等它们全部解析完。
        // 因此一轮只放行一个，做完先让出，读请求最多等一次解析。
        let _turn = app.parsing.acquire().await.map_err(|_| BUSY)?;
        let batch = check(app, headers, &body, now);
        tokio::task::yield_now().await;
        batch?
    };
    drop(body);

    // 读正文期间可能已开始退出。从这里到入队没有 await，因此 Shutdown 之后不会再有写入
    if app.signals.stopping() {
        return Err(BUSY);
    }
    // 先占队列位再扣限额，避免 503 重试白白消耗额度
    let slot = app.tx.try_reserve().map_err(|_| BUSY)?;
    app.limiter
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .write(ip, &batch.rid, batch.submitted, now)
        .map_err(limited)?;
    let (reply, done) = oneshot::channel();
    slot.send(Cmd::Ingest { batch, reply });
    let Ok(answer) = tokio::time::timeout(app.reply_timeout, done).await else {
        app.stats.add("reply_timeout", 1);
        return Err(BUSY);
    };
    match answer {
        Ok(Ok(a)) => Ok(a),
        Ok(Err(IngestError::Quota)) => Err(limited(86_400 - now.rem_euclid(86_400))),
        Ok(Err(IngestError::Db(e))) => {
            eprintln!("ingest: database error: {:?}", e.sqlite_error_code());
            Err(BUSY)
        }
        Err(_) => Err(BUSY),
    }
}
