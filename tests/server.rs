//! 端到端：启动真实二进制，经回环 HTTP 验证协议、限流、隐私与退出。
use serde_json::{json, Value};
use source_score::client::{self, Client, Response};
use source_score::model::{day_of, format_day};
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;

const BIN: &str = env!("CARGO_BIN_EXE_source-score");

struct Server {
    child: Child,
    addr: SocketAddr,
    log: Option<JoinHandle<String>>,
}
struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("kss-e2e-{}-{name}", std::process::id()));
        std::fs::create_dir(&p).unwrap();
        Dir(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start(dir: &Path, extra: &[&str]) -> Server {
    let mut child = Command::new(BIN)
        .args(["--listen", "127.0.0.1:0", "--pow-bits", "4", "--db"])
        .arg(dir.join("score.db"))
        .args(extra)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut err = BufReader::new(child.stderr.take().unwrap());
    let mut head = String::new();
    let addr = loop {
        let mut line = String::new();
        assert!(err.read_line(&mut line).unwrap() > 0, "server exited: {head}");
        head += &line;
        if let Some(a) = line.trim().strip_prefix("listening on ") {
            break a.parse().unwrap();
        }
    };
    let log = std::thread::spawn(move || {
        err.read_to_string(&mut head).unwrap();
        head
    });
    Server { child, addr, log: Some(log) }
}

impl Server {
    /// SIGTERM 后返回（退出码, 完整日志）。
    fn stop(mut self) -> (Option<i32>, String) {
        assert!(Command::new("kill").arg(self.child.id().to_string()).status().unwrap().success());
        let code = self.child.wait().unwrap().code();
        (code, self.log.take().unwrap().join().unwrap())
    }
    fn get(&self, path: &str, headers: &[(&str, &str)]) -> Response {
        Client::connect(self.addr).unwrap().send("GET", path, headers, b"").unwrap()
    }
    fn post(&self, ip: &str, body: &Value) -> Response {
        self.post_raw(ip, body.to_string().as_bytes(), body, &[])
    }
    fn post_raw(&self, ip: &str, raw: &[u8], v: &Value, extra: &[(&str, &str)]) -> Response {
        let s = |k: &str| v[k].as_str().unwrap_or("").to_owned();
        let nonce = client::solve(&s("day"), &s("rid"), raw, 4).to_string();
        let mut h = vec![("X-Forwarded-For", ip), ("X-Kss-Pow", &nonce)];
        h.extend(extra);
        Client::connect(self.addr).unwrap().send("POST", "/v1/sources/probes", &h, raw).unwrap()
    }
}

fn ago(days: i64) -> String {
    format_day(day_of(source_score::now()) - days)
}
fn rid(i: u32) -> String {
    format!("{i:032x}")
}
fn body(days_ago: i64, who: u32, ok: i64) -> Value {
    json!({"v":1,"day":ago(days_ago),"rid":rid(who),"region":"CN","probes":[
        {"source":"MANGADEX","medium":"manga","op":"details","ok":ok,"fail":1,"empty":0,"challenge":0,"p50_ms":900,"p90_ms":2400}]})
}
fn code(r: &Response) -> (u16, String) {
    let v: Value = serde_json::from_slice(&r.body).unwrap();
    (r.status, v["error"].as_str().unwrap_or("").to_owned())
}
fn wait_sources(s: &Server) {
    for i in 0..100 {
        let r = s.get("/v1/sources/scores", &[("X-Forwarded-For", &format!("192.0.2.{i}"))]);
        if r.text().contains("MANGADEX") {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("snapshot never published");
}

#[test]
fn read_api() {
    let d = Dir::new("read");
    let s = start(&d.0, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "1"]);
    let r = s.get("/v1/sources/scores?region=APAC", &[]);
    let v: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!((r.status, &v["region"], &v["sources"]), (200, &json!("APAC"), &json!([])));
    assert_eq!((&v["schema"], &v["algo"], &v["window_days"]), (&json!(1), &json!(1), &json!(30)));

    for who in 0..3 {
        assert_eq!(s.post("198.51.100.1", &body(1, who, 14)).status, 202);
    }
    wait_sources(&s);
    let path = "/v1/sources/scores?x=1&region=CN";
    let plain = s.get(path, &[]);
    assert_eq!(plain.header("content-encoding"), None);
    assert_eq!(plain.header("vary"), Some("Accept-Encoding"));
    assert_eq!(plain.header("content-type"), Some("application/json"));
    assert_eq!(plain.header("cache-control"), Some("public, max-age=3600, stale-if-error=604800"));
    let v: Value = serde_json::from_slice(&plain.body).unwrap();
    assert_eq!(v["region"], "CN");
    let e = &v["sources"][0];
    assert_eq!((&e["id"], &e["m"], &e["n"], &e["nr"], &e["p50"]), (&json!("MANGADEX"), &json!("manga"), &json!(41), &json!(41), &json!(900)));
    assert!(e["ops"][0].is_null() && e["ops"][1].is_number() && e.get("a").is_none());

    let etag = plain.header("etag").unwrap().to_owned();
    assert!(etag.starts_with("W/\"1-CN-") && etag.len() == 8 + 16 + 1, "{etag}");
    for (accept, want) in [("gzip, br", Some("br")), ("gzip", Some("gzip")), ("br;q=0, gzip;q=0.5", Some("gzip")),
                           ("*", Some("br")), ("br;q=0,*;q=0", None), ("identity", None), ("BR", Some("br"))] {
        let r = s.get(path, &[("Accept-Encoding", accept)]);
        assert_eq!(r.header("content-encoding"), want, "{accept}");
        assert_eq!(r.header("etag"), Some(etag.as_str()));
        let mut out = Vec::new();
        match want {
            Some("br") => { brotli::Decompressor::new(&r.body[..], 4096).read_to_end(&mut out).unwrap(); }
            Some(_) => { flate2::read::GzDecoder::new(&r.body[..]).read_to_end(&mut out).unwrap(); }
            None => out = r.body.clone(),
        }
        assert_eq!(out, plain.body, "{accept}");
    }
    let strong = etag.trim_start_matches("W/").to_owned();
    for inm in [etag.clone(), strong, "*".into(), format!("\"x\", {etag}")] {
        let r = s.get(path, &[("If-None-Match", &inm)]);
        assert_eq!((r.status, r.body.len(), r.header("etag")), (304, 0, Some(etag.as_str())), "{inm}");
        assert!(r.header("cache-control").is_some() && r.header("vary").is_some());
    }
    assert_eq!(s.get(path, &[("If-None-Match", "W/\"other\"")]).status, 200);
    let other = s.get("/v1/sources/scores?region=nowhere", &[("If-None-Match", &etag)]);
    assert_eq!(other.status, 200, "不同地区 ETag 不同");
    assert!(other.text().contains(r#""region":"GLOBAL""#));

    let m = s.get("/v1/meta", &[]);
    let v: Value = serde_json::from_slice(&m.body).unwrap();
    assert_eq!(m.header("cache-control"), Some("public, max-age=300"));
    assert_eq!((&v["pow_bits"], &v["upload_days"]["from"], &v["withdraw_days"]["from"]), (&json!(4), &json!(ago(3)), &json!(ago(7))));
    let h = s.get("/healthz", &[]);
    assert_eq!((h.status, h.header("cache-control")), (200, Some("no-store")));
    assert_eq!(s.get("/nope", &[]).status, 404);
    assert_eq!(s.get("/v1/sources/probes", &[]).status, 405);

    let ip = [("X-Forwarded-For", "192.0.2.200")];
    let codes: Vec<u16> = (0..61).map(|_| s.get("/v1/meta", &ip).status).collect();
    if codes[60] == 429 {
        assert!(codes[..60].iter().all(|c| *c == 200));
        assert!(s.get("/v1/meta", &ip).header("retry-after").is_some());
    } // 否则恰好跨过分钟边界；窗口逻辑另有确定性单测
}

#[test]
fn write_api_errors() {
    let d = Dir::new("errors");
    let s = start(&d.0, &[]);
    let ip = "198.51.100.1";
    let ok = s.post(ip, &body(1, 1, 5));
    assert_eq!((ok.status, ok.text().as_str()), (202, r#"{"accepted":1,"dropped":{"duplicate":0,"source":0,"zero":0}}"#));
    assert_eq!(ok.header("cache-control"), Some("no-store"));

    let edit = |k: &str, v: Value| { let mut b = body(1, 1, 5); b[k] = v; b };
    let check = |b: Value, status, name: &str| assert_eq!(code(&s.post(ip, &b)), (status, name.to_owned()));
    check(edit("v", json!(9)), 400, "unsupported_version");
    check(edit("rid", json!("zz")), 400, "bad_rid");
    check(edit("probes", json!([{}])), 400, "bad_probe");
    check(edit("probes", json!(vec![json!({}); 257])), 422, "too_many_rows");
    check(body(0, 1, 5), 422, "day_out_of_range");
    check(body(4, 1, 5), 422, "day_out_of_range");
    let b = body(1, 1, 5);
    let r = s.post_raw(ip, b"{secret-echo", &b, &[]);
    assert_eq!(code(&r), (400, "bad_json".into()));
    assert!(!r.text().contains("secret-echo"));
    assert_eq!(code(&s.post_raw(ip, b"{}", &b, &[("Content-Encoding", "gzip")])), (415, "unsupported_encoding".into()));

    let mut c = Client::connect(s.addr).unwrap();
    assert_eq!(code(&c.send("POST", "/v1/sources/probes", &[], b.to_string().as_bytes()).unwrap()), (403, "pow_required".into()));
    let raw = b.to_string();
    let good = client::solve(&ago(1), &rid(1), raw.as_bytes(), 4);
    let bad = (good + 1..).find(|n| !source_score::pow::meets(&source_score::pow::prefix(&ago(1), &rid(1), &source_score::pow::sha256(raw.as_bytes())), &n.to_string(), 4)).unwrap().to_string();
    assert_eq!(code(&c.send("POST", "/v1/sources/probes", &[("X-Kss-Pow", &bad)], raw.as_bytes()).unwrap()), (403, "pow_invalid".into()));

    // 恰好 64 KiB 通过长度检查，多 1 字节即 413
    let pad = |n: usize| { let mut v = raw.clone().into_bytes(); v.resize(n, b' '); v };
    assert_eq!(s.post_raw(ip, &pad(65_536), &b, &[]).status, 202);
    assert_eq!(code(&s.post_raw(ip, &pad(65_537), &b, &[])), (413, "body_too_large".into()));
}

#[test]
fn quota_withdraw_and_ip_limit() {
    let d = Dir::new("limits");
    let s = start(&d.0, &[]);
    for _ in 0..6 {
        assert_eq!(s.post("198.51.100.1", &body(1, 1, 1)).status, 202, "幂等重试");
    }
    for n in 2..=4 {
        assert_eq!(s.post("198.51.100.1", &body(1, 1, n)).status, 202);
    }
    let r = s.post("198.51.100.1", &body(1, 1, 5));
    assert_eq!(code(&r), (429, "rate_limited".into()));
    let v: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(r.header("retry-after").unwrap(), v["retry_after"].to_string());
    let mut w = body(7, 1, 0);
    w["probes"] = json!([]);
    assert_eq!(s.post("198.51.100.1", &w).status, 202, "7 天前可撤回");
    w["day"] = json!(ago(8));
    assert_eq!(s.post("198.51.100.1", &w).status, 422);

    let ok = (0..1000).filter(|i| s.post("203.0.113.9", &body(1, 1000 + i, 1)).status == 202).count();
    assert_eq!(ok, 32, "单 IP 提交 1,000 个 rid");
    let (code, _) = s.stop();
    assert_eq!(code, Some(0));
    let c = source_score::db::open(&d.0.join("score.db")).unwrap();
    let n: i64 = c.query_row("SELECT count(*) FROM report_day", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 33);
    let limited: i64 = c.query_row("SELECT count FROM ingest_stat_daily WHERE reason = 'rate_limited'", [], |r| r.get(0)).unwrap();
    assert_eq!(limited, 1 + 968);
}

#[test]
fn no_ip_on_disk_or_log_and_clean_restart() {
    let d = Dir::new("privacy");
    let s = start(&d.0, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "1"]);
    let ips = ["203.0.113.77", "2001:db8:77:88::99"];
    for (i, ip) in ips.iter().cycle().take(6).enumerate() {
        assert_eq!(s.post(ip, &body(1, i as u32, 14)).status, 202);
        s.post(ip, &json!({"v": 3})); // 走错误路径
        s.get("/v1/meta", &[("X-Forwarded-For", ip)]);
    }
    wait_sources(&s);
    let scan = |stage: &str, log: &str| {
        let v4: [u8; 4] = [203, 0, 113, 77];
        let v6 = ips[1].parse::<std::net::Ipv6Addr>().unwrap().octets();
        let mut files = 0;
        for f in std::fs::read_dir(&d.0).unwrap().map(|e| e.unwrap().path()).filter(|p| p.is_file()) {
            files += 1;
            let data = std::fs::read(&f).unwrap();
            for n in [ips[0].as_bytes(), ips[1].as_bytes(), b"203.0.113", b"2001:db8", &v4, &v6[..8]] {
                assert!(!data.windows(n.len()).any(|w| w == n), "{stage}: {f:?} 含 IP");
            }
        }
        assert!(files > 0);
        assert!(!log.contains("203.0.113") && !log.contains("2001:db8"), "{stage}: {log}");
        assert!(!log.contains(&rid(1)), "日志含 rid");
    };
    scan("运行中（含 WAL）", "");
    let (code, log) = s.stop();
    assert_eq!(code, Some(0), "{log}");
    assert!(log.contains("shutdown: complete") && log.contains("job recompute: ok"), "{log}");
    scan("退出后", &log);
    let wal = std::fs::metadata(d.0.join("score.db-wal")).map_or(0, |m| m.len());
    assert_eq!(wal, 0, "WAL 已截断");

    // 重启后不等重算即可读到快照
    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    assert!(s.get("/v1/sources/scores", &[]).text().contains("MANGADEX"));
}

#[test]
fn refuses_unsafe_config() {
    let d = Dir::new("config");
    let db = d.0.join("score.db");
    for args in [&["--listen", "0.0.0.0:0"][..], &["--pow-bits", "23"], &["--recompute-interval-secs", "0"], &["--wat"]] {
        let out = Command::new(BIN).arg("--db").arg(&db).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{args:?}");
    }
    assert!(!db.exists());
}

/// 队列满立即 503，且不扣 IP 限额。写线程用一个从不取件的接收端代替。
#[test]
fn full_queue_returns_503_without_charging() {
    use source_score::{db::Cmd, http, limit::Limiter};
    use std::sync::{Arc, Mutex};
    let d = Dir::new("queue");
    let conn = source_score::db::open(&d.0.join("score.db")).unwrap();
    let live = source_score::db::load_snapshots(&conn, source_score::now()).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Cmd>(1);
    let app = Arc::new(http::App {
        tx: tx.clone(),
        live: Arc::new(arc_swap::ArcSwap::from_pointee(live)),
        limiter: Mutex::new(Limiter::new(source_score::now()).unwrap()),
        stats: Default::default(),
        bodies: tokio::sync::Semaphore::new(http::MAX_BODIES),
        pow_bits: 4,
    });
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || rt.block_on(async { axum::serve(listener, http::router(app)).await }));
    let post = move |who| {
        let b = body(1, who, 5);
        let raw = b.to_string();
        let nonce = client::solve(&ago(1), &rid(who), raw.as_bytes(), 4).to_string();
        let h = [("X-Forwarded-For", "203.0.113.5"), ("X-Kss-Pow", nonce.as_str())];
        Client::connect(addr).unwrap().send("POST", "/v1/sources/probes", &h, raw.as_bytes()).unwrap()
    };
    tx.try_send(Cmd::Recompute).ok().unwrap(); // 占满
    for who in 0..100 {
        let r = post(who);
        assert_eq!(code(&r), (503, "busy".into()));
        assert_eq!(r.header("retry-after"), Some("300"));
    }
    assert!(matches!(rx.try_recv(), Ok(Cmd::Recompute)));
    // 若 503 扣过限额，这里会得到 429 而不是进入队列
    let t = std::thread::spawn(move || post(500).status);
    let Some(Cmd::Ingest { batch, reply }) = rx.blocking_recv() else { panic!() };
    let _ = reply.send(Ok(source_score::model::Accepted { accepted: batch.rows.len() as u32, dropped: batch.dropped }));
    assert_eq!(t.join().unwrap(), 202);
}
