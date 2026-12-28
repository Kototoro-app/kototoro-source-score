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
    log: Option<JoinHandle<()>>,
    /// 实时日志，供测试等待某个阶段开始
    live: std::sync::Arc<std::sync::Mutex<String>>,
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
    let live = std::sync::Arc::new(std::sync::Mutex::new(head));
    let sink = live.clone();
    let log = std::thread::spawn(move || {
        for line in err.lines() {
            *sink.lock().unwrap() += &(line.unwrap() + "\n");
        }
    });
    Server { child, addr, log: Some(log), live }
}

impl Server {
    fn logged(&self, what: &str) -> bool {
        self.live.lock().unwrap().contains(what)
    }
    /// SIGTERM 后返回（退出码, 完整日志）。
    fn stop(mut self) -> (Option<i32>, String) {
        assert!(Command::new("kill").arg(self.child.id().to_string()).status().unwrap().success());
        let code = self.child.wait().unwrap().code();
        self.log.take().unwrap().join().unwrap();
        let log = self.live.lock().unwrap().clone();
        (code, log)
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
                           ("*", Some("br")), ("br;q=0,gzip;q=0", None), ("identity", None), ("BR", Some("br"))] {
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
    let r = s.get(path, &[("Accept-Encoding", "br;q=0, gzip;q=0, identity;q=0")]);
    assert_eq!(code(&r), (406, "not_acceptable".into()));
    assert_eq!((r.header("vary"), r.header("cache-control"), r.header("etag")), (Some("Accept-Encoding"), Some("no-store"), None));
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
    for args in [&["--listen", "0.0.0.0:0"][..], &["--pow-bits", "23"], &["--recompute-interval-secs", "0"],
                 &["--max-sources", "0"], &["--max-sources", "100001"], &["--max-new-sources-per-day", "-1"], &["--wat"]] {
        let out = Command::new(BIN).arg("--db").arg(&db).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{args:?}");
    }
    assert!(!db.exists());
}

/// 队列满立即 503，且不扣 IP 限额。写线程用一个从不取件的接收端代替。
#[test]
fn full_queue_returns_503_without_charging() {
    use source_score::{db::Cmd, http, limit::Limiter};
    use std::sync::Arc;
    let d = Dir::new("queue");
    let conn = source_score::db::open(&d.0.join("score.db")).unwrap();
    let live = source_score::db::load_snapshots(&conn, source_score::now()).unwrap().0;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Cmd>(1);
    let live = Arc::new(arc_swap::ArcSwap::from_pointee(live));
    let app = Arc::new(http::App::new(tx.clone(), live, Limiter::new(source_score::now()).unwrap(), 4));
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
    // 多于单 IP 的 32 个 rid，少于每分钟尝试次数
    for who in 0..50 {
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

// ---------- 审查整改回归 ----------

fn wait_until(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while !ok() {
        assert!(std::time::Instant::now() < end, "超时：{what}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// P0-2：真实进程里 WAL 被外部读者占住时健康检查降级，释放后自动补偿截断。
#[test]
fn busy_wal_degrades_health_then_recovers() {
    let d = Dir::new("walretry");
    let path = d.0.join("score.db");
    let today = day_of(source_score::now());
    let marker = *b"EXPIRED-RID-0001";
    // 直接写一条 8 天前的伪名行，留在 WAL 里
    let mut seed = source_score::db::open(&path).unwrap();
    let row = source_score::model::Row {
        source: "A1".into(), medium: 1, op: 2, adult: None, ok: 5, fail: 0, empty: 0, challenge: 0, p50: None, p90: None };
    let batch = source_score::model::Batch { day: today - 8, rid: marker, region: 1, withdraw: false, submitted: 1,
        rows: vec![row], dropped: Default::default(), body_hash: [1; 32] };
    source_score::db::ingest(&mut seed, &batch, today - 7, Default::default()).unwrap();
    let reader = rusqlite::Connection::open(&path).unwrap();
    reader.execute_batch("BEGIN; SELECT count(*) FROM probe_raw;").unwrap();
    let n: i64 = reader.query_row("SELECT count(*) FROM probe_raw", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 1);

    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    let health = || s.get("/healthz", &[]).text();
    wait_until("截断失败", 10, || s.logged("job purge: failed: wal checkpoint incomplete: busy=1"));
    assert!(health().contains("purge_physical_pending"));
    let has = |f: &str| std::fs::read(d.0.join(f)).unwrap().windows(16).any(|w| w == marker);
    assert!(has("score.db-wal"), "残留仍在 WAL 里");
    reader.execute_batch("COMMIT").unwrap();
    wait_until("补偿截断", 40, || health() == r#"{"status":"ok"}"#);
    assert!(!has("score.db") && !has("score.db-wal"));
    drop((reader, seed));
    let (code, log) = s.stop();
    assert_eq!(code, Some(0), "{log}");
    assert!(log.contains("job purge: failed: wal checkpoint incomplete: busy=1"), "{log}");
    assert!(log.contains("ALERT purge") && log.contains("job purge_physical: ok"), "{log}");
}

/// P0-A：逻辑删除失败时健康检查降级，重启后仍可见；故障解除后自动补做，过期行清空。
#[test]
fn failed_logical_purge_degrades_health_then_recovers() {
    let d = Dir::new("logical");
    let path = d.0.join("score.db");
    let today = day_of(source_score::now());
    let marker = *b"EXPIRED-RID-0002";
    let mut side = source_score::db::open(&path).unwrap();
    let row = source_score::model::Row {
        source: "A1".into(), medium: 1, op: 2, adult: None, ok: 5, fail: 0, empty: 0, challenge: 0, p50: None, p90: None };
    let batch = source_score::model::Batch { day: today - 8, rid: marker, region: 1, withdraw: false, submitted: 1,
        rows: vec![row], dropped: Default::default(), body_hash: [1; 32] };
    source_score::db::ingest(&mut side, &batch, today - 7, Default::default()).unwrap();
    side.execute_batch("CREATE TRIGGER stuck BEFORE DELETE ON probe_raw BEGIN SELECT RAISE(ABORT, 'disk trouble'); END").unwrap();
    let count = |c: &rusqlite::Connection, sql: &str| c.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
    const EXPIRED: &str = "SELECT (SELECT count(*) FROM probe_raw) + (SELECT count(*) FROM report_day)";

    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    let health = |s: &Server| s.get("/healthz", &[]).text();
    assert!(health(&s).contains("purge_logical_pending"), "启动时就能看到有过期行待清理");
    wait_until("逻辑清理失败", 10, || s.logged("job purge: failed: disk trouble"));
    assert!(health(&s).contains(r#""status":"degraded""#) && health(&s).contains("purge_logical_pending"));
    assert_eq!(count(&side, EXPIRED), 2, "整个清理回滚");
    assert_eq!(count(&side, "SELECT count(*) FROM job_state WHERE name = 'purge_logical' AND last_error LIKE '%disk trouble%'"), 1);
    drop(s); // SIGKILL

    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    assert!(health(&s).contains("purge_logical_pending"), "重启后恢复未完成状态");
    wait_until("自动重试", 20, || s.logged("ALERT purge: expired rows not deleted, retrying full purge"));
    wait_until("重试仍失败", 10, || s.live.lock().unwrap().matches("job purge: failed: disk trouble").count() >= 2);
    assert!(health(&s).contains("purge_logical_pending"));

    side.execute_batch("DROP TRIGGER stuck").unwrap();
    wait_until("自动恢复", 60, || health(&s) == r#"{"status":"ok"}"#);
    assert_eq!(count(&side, EXPIRED), 0, "过期行已清空");
    assert_eq!(count(&side, "SELECT count(*) FROM job_state WHERE name LIKE 'purge%' AND last_error IS NOT NULL"), 0);
    drop(side);
    for f in ["score.db", "score.db-wal"] {
        assert!(!std::fs::read(d.0.join(f)).unwrap().windows(16).any(|w| w == marker), "{f} 仍残留过期 rid");
    }
    let (code, log) = s.stop();
    assert_eq!(code, Some(0), "{log}");
}

/// P0-3：旧版遗留的临时文件删不掉时必须告警，而不是静默忽略。
#[test]
fn undeletable_staging_raises_alert() {
    let d = Dir::new("staging");
    let dir = d.0.join("backups");
    std::fs::create_dir_all(dir.join("raw.staging")).unwrap(); // 目录无法用 remove_file 删除
    std::fs::write(dir.join("clean.staging-journal"), "x").unwrap();
    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    wait_until("告警", 10, || s.get("/healthz", &[]).text().contains("backup_staging_left"));
    let (code, log) = s.stop();
    assert_eq!(code, Some(0));
    assert!(log.contains("ALERT backup: cannot remove staging files"), "{log}");
    std::fs::remove_dir(dir.join("raw.staging")).unwrap();
    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    wait_until("清理", 10, || std::fs::read_dir(&dir).unwrap().next().is_none());
    assert_eq!(s.get("/healthz", &[]).text(), r#"{"status":"ok"}"#);
}

/// 造一个重算要跑好几秒（调试构建）的库。
fn seed_heavy(path: &Path) {
    let today = day_of(source_score::now());
    let c = source_score::db::open(path).unwrap();
    c.execute_batch(&format!(
        "BEGIN;
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
           INSERT INTO source (id, name, medium, first_day) SELECT i, 'SRC_' || i, 1, {today} - 5 FROM n;
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 5999)
           INSERT INTO report_day SELECT {today} - 1 - i % 3, unhex(format('%032x', 1000000 + i)), 20, 1, x'00' FROM n;
         WITH RECURSIVE k(j) AS (SELECT 0 UNION ALL SELECT j + 1 FROM k WHERE j < 19)
           INSERT OR IGNORE INTO probe_raw
           SELECT day, rid, 1 + (rowid_ * 7 + j * 13) % 1000, 1 + j % 4, 1 + rowid_ % 9, 9, 1, 0, 0, 900, NULL
           FROM (SELECT day, rid, row_number() OVER () AS rowid_ FROM report_day), k;
         INSERT INTO dirty_day (day) SELECT DISTINCT day FROM probe_raw;
         INSERT INTO job_state (name, last_ok_at) VALUES ('backup', {today} * 86400);
         COMMIT;"
    ))
    .unwrap();
}

/// P1-6：重算进行中、写入拥塞时收到 SIGTERM：及时退出、后台任务中止、所有 202 都已落盘。
#[test]
fn sigterm_during_recompute_under_load() {
    use std::sync::{atomic::{AtomicU32, Ordering::Relaxed}, Arc, Mutex};
    let d = Dir::new("sigterm");
    let path = d.0.join("score.db");
    seed_heavy(&path);
    let s = start(&d.0, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "1"]);
    let addr = s.addr;
    let next = Arc::new(AtomicU32::new(0));
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let writers: Vec<_> = (0..32).map(|_| {
        let (next, accepted) = (next.clone(), accepted.clone());
        std::thread::spawn(move || {
            let Ok(mut c) = Client::connect(addr) else { return };
            loop {
                let who = next.fetch_add(1, Relaxed);
                let raw = body(1, who, 5).to_string();
                let nonce = client::solve(&ago(1), &rid(who), raw.as_bytes(), 4).to_string();
                let ip = format!("10.{}.{}.1", who / 250, who % 250);
                match c.send("POST", "/v1/sources/probes", &[("X-Forwarded-For", &ip), ("X-Kss-Pow", &nonce)], raw.as_bytes()) {
                    Ok(r) if r.status == 202 => accepted.lock().unwrap().push(rid(who)),
                    Ok(r) => assert_eq!(code(&r), (503, "busy".into())),
                    Err(_) => return, // 服务已关闭连接
                }
            }
        })
    }).collect();
    wait_until("重算开始", 60, || s.logged("job recompute: start"));
    std::thread::sleep(std::time::Duration::from_millis(100));
    let t = std::time::Instant::now();
    let (code, log) = s.stop();
    let took = t.elapsed();
    writers.into_iter().for_each(|w| w.join().unwrap());
    assert_eq!(code, Some(0), "{log}");
    assert!(log.contains("shutdown: complete"), "{log}");
    assert!(log.contains("job recompute: failed: interrupted"), "前提：SIGTERM 落在重算中间\n{log}");
    assert!(took.as_secs() < 8, "{took:?}");
    let c = source_score::db::open(&path).unwrap();
    let accepted = accepted.lock().unwrap();
    assert!(!accepted.is_empty(), "重算期间写入能穿插进行");
    for r in accepted.iter() {
        let n: i64 = c.query_row("SELECT count(*) FROM probe_raw WHERE rid = unhex(?)", [r], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "202 的批次必须在库");
    }
    // 被中止的日期仍待重算
    assert!(c.query_row("SELECT count(*) FROM dirty_day", [], |r| r.get::<_, i64>(0)).unwrap() > 0);
}

/// 核对收到 202 的批次都已落盘。
fn assert_stored(path: &Path, accepted: &[String]) {
    let c = rusqlite::Connection::open(path).unwrap();
    for r in accepted {
        let n: i64 = c.query_row("SELECT count(*) FROM probe_raw WHERE rid = unhex(?)", [r], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "202 的批次必须在库");
    }
}

/// P1-6：备份导出中途收到 SIGTERM：及时退出，不留临时文件或残缺备份；下次启动自动补做。
#[test]
fn sigterm_during_backup() {
    let d = Dir::new("sigbackup");
    let path = d.0.join("score.db");
    let today = day_of(source_score::now());
    let c = source_score::db::open(&path).unwrap();
    // 60 天、约 48 万行日聚合，调试构建下要导出好几秒
    c.execute_batch(&format!(
        "BEGIN;
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
           INSERT INTO source (id, name, medium, first_day, qualified) SELECT i, 'SRC_' || i, 1, {today} - 60, 1 FROM n;
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 60),
                        g(r) AS (SELECT 1 UNION ALL SELECT r + 1 FROM g WHERE r < 8)
           INSERT INTO source_probe_daily SELECT {today} - i, r, id, 0, 3, 0, 0, 0, 0, NULL, 3 FROM n, g, source;
         COMMIT;"
    )).unwrap();
    drop(c);
    let s = start(&d.0, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "3600"]);
    wait_until("备份开始", 60, || s.logged("job backup: start"));
    let dir = d.0.join("backups");
    let files = || -> Vec<String> {
        let Ok(list) = std::fs::read_dir(&dir) else { return vec![] };
        list.map(|e| e.unwrap().file_name().into_string().unwrap()).collect()
    };
    wait_until("临时文件出现", 10, || files().iter().any(|f| f == "clean.staging"));
    // 备份期间写入照常被接受
    let who = 7;
    assert_eq!(s.post("198.51.100.1", &body(1, who, 5)).status, 202);
    let t = std::time::Instant::now();
    let (code, log) = s.stop();
    assert_eq!(code, Some(0), "{log}");
    assert!(t.elapsed().as_secs() < 8, "{:?}", t.elapsed());
    assert!(log.contains("job backup: failed: interrupted"), "前提：SIGTERM 落在备份中间\n{log}");
    assert!(log.contains("shutdown: complete"), "{log}");
    assert_eq!(files(), Vec::<String>::new(), "不留临时文件，也不发布残缺备份");
    assert_stored(&path, &[rid(who)]);

    let s = start(&d.0, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "3600"]);
    wait_until("补做备份", 90, || s.logged("job backup: ok"));
    assert_eq!(files(), [format!("score-{}.db", ago(0))]);
    assert_eq!(s.stop().0, Some(0));
}

/// P1-6：写线程被堵、队列已满、还有只发了半截正文的慢连接时收到 SIGTERM：
/// 慢连接拖不住退出，已接纳的写入全部落盘。
#[test]
fn sigterm_with_congested_queue_and_slow_clients() {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    let d = Dir::new("congested");
    let path = d.0.join("score.db");
    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    let addr = s.addr;
    wait_until("启动清理结束", 10, || s.logged("job purge: ok"));
    // 外部连接占住写锁，写线程卡在第一批上（最多等 5 秒）
    let lock = rusqlite::Connection::open(&path).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let send = move |who: u32| {
        let raw = body(1, who, 5).to_string();
        let nonce = client::solve(&ago(1), &rid(who), raw.as_bytes(), 4).to_string();
        let ip = format!("10.8.{}.1", who % 250);
        Client::connect(addr)?.send("POST", "/v1/sources/probes", &[("X-Forwarded-For", &ip), ("X-Kss-Pow", &nonce)], raw.as_bytes())
    };
    let writers: Vec<_> = (0..90u32).map(|who| {
        let accepted = accepted.clone();
        std::thread::spawn(move || match send(who) {
            Ok(r) if r.status == 202 => { accepted.lock().unwrap().push(rid(who)); 202 }
            Ok(r) => { assert_eq!(code(&r), (503, "busy".into())); 503 }
            Err(_) => 0,
        })
    }).collect();
    // 90 批里至多 65 批能进队列或写线程，其余立即 503
    wait_until("队列打满", 4, || writers.iter().filter(|w| w.is_finished()).count() >= 90 - 65);
    let slow: Vec<_> = (0..8).map(|k| {
        let mut c = std::net::TcpStream::connect(addr).unwrap();
        write!(c, "POST /v1/sources/probes HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 10.7.{k}.1\r\nContent-Length: 1000\r\n\r\n{{\"v\":1").unwrap();
        c
    }).collect();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let unlock = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(500));
        lock.execute_batch("COMMIT").unwrap();
    });
    let t = std::time::Instant::now();
    let (exit, log) = s.stop();
    let took = t.elapsed();
    unlock.join().unwrap();
    let codes: Vec<u16> = writers.into_iter().map(|w| w.join().unwrap()).collect();
    drop(slow);
    assert_eq!(exit, Some(0), "{log}");
    assert!(took.as_secs() < 10, "{took:?}");
    assert!(log.contains("some connections did not finish in time"), "前提：慢连接仍挂着\n{log}");
    assert!(log.contains("shutdown: complete"), "{log}");
    let accepted = accepted.lock().unwrap();
    assert!(codes.contains(&503) && accepted.len() >= 60, "{codes:?}");
    assert!(!codes.contains(&0), "已接纳的请求都得到答复：{codes:?}");
    assert_stored(&path, &accepted);
    let c = rusqlite::Connection::open(&path).unwrap();
    let n: i64 = c.query_row("SELECT count(*) FROM report_day", [], |r| r.get(0)).unwrap();
    assert_eq!(n, accepted.len() as i64, "没有得到 202 的批次一条也没写入");
}

/// 进程内服务：写线程由测试扮演，便于制造拥塞。
fn in_process(name: &str, edit: impl FnOnce(&mut source_score::http::App))
    -> (Dir, SocketAddr, std::sync::Arc<source_score::http::App>, tokio::sync::mpsc::Receiver<source_score::db::Cmd>) {
    use source_score::http::{router, App, Limited, MAX_CONNECTIONS};
    let d = Dir::new(name);
    let conn = source_score::db::open(&d.0.join("score.db")).unwrap();
    let live = source_score::db::load_snapshots(&conn, source_score::now()).unwrap().0;
    let (tx, rx) = tokio::sync::mpsc::channel(source_score::db::QUEUE);
    let limiter = source_score::limit::Limiter::new(source_score::now()).unwrap();
    let mut app = App::new(tx, std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(live)), limiter, 0);
    edit(&mut app);
    let app = std::sync::Arc::new(app);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    let served = router(app.clone());
    std::thread::spawn(move || rt.block_on(async { axum::serve(Limited::new(listener, MAX_CONNECTIONS), served).await }));
    (d, addr, app, rx)
}
fn upload(addr: SocketAddr, who: u32) -> Response {
    let ip = format!("10.9.{}.{}", who / 250, who % 250);
    Client::connect(addr).unwrap()
        .send("POST", "/v1/sources/probes", &[("X-Forwarded-For", &ip)], body(1, who, 5).to_string().as_bytes()).unwrap()
}

/// P1-6：写线程迟迟不答复时请求按时返回 503，且该批被标记为无人等待。
#[test]
fn reply_timeout_abandons_the_batch() {
    let (_d, addr, app, mut rx) = in_process("replytimeout", |a| a.reply_timeout = std::time::Duration::from_millis(300));
    let t = std::time::Instant::now();
    let r = upload(addr, 1);
    assert_eq!(code(&r), (503, "busy".into()));
    assert!(r.header("retry-after").is_some() && t.elapsed().as_secs() < 5);
    let Some(source_score::db::Cmd::Ingest { reply, .. }) = rx.blocking_recv() else { panic!() };
    assert!(reply.is_closed(), "写线程据此跳过，不会在返回 503 之后又写入");
    assert_eq!(app.stats.take().get("reply_timeout"), Some(&1));

    // 进入关闭流程后立即拒绝写入，读取不受影响
    app.signals.stopping.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(code(&upload(addr, 2)), (503, "busy".into()));
    assert!(rx.try_recv().is_err());
    assert_eq!(Client::connect(addr).unwrap().send("GET", "/v1/sources/scores", &[], b"").unwrap().status, 200);
    assert_eq!(Client::connect(addr).unwrap().send("GET", "/healthz", &[], b"").unwrap().status, 503);
}

/// P1-3：在途上传与连接数都有上限；上传占满时读取照常。
#[test]
fn inflight_and_connections_are_capped() {
    use source_score::http::{MAX_BODIES, MAX_CONNECTIONS, MAX_INFLIGHT};
    use std::io::Write;
    let (_d, addr, _app, _rx) = in_process("inflight", |_| {});
    // 只发请求头、不发正文，占住读正文的名额
    let slow = |who: usize| {
        let mut c = std::net::TcpStream::connect(addr).unwrap();
        write!(c, "POST /v1/sources/probes HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 10.1.0.{who}\r\nContent-Length: 100\r\n\r\n").unwrap();
        c
    };
    let held: Vec<_> = (0..MAX_BODIES).map(slow).collect();
    wait_until("正文名额占满", 5, || code(&upload(addr, 1)) == (503, "busy".into()));
    let get = || Client::connect(addr).unwrap().send("GET", "/v1/sources/scores", &[], b"").unwrap().status;
    assert_eq!(get(), 200);
    drop(held);
    // 名额释放后，合法上传排进队列等写线程，直到队列（64）也满
    let waiting: Vec<_> = (0..source_score::db::QUEUE as u32)
        .map(|who| std::thread::spawn(move || upload(addr, 100 + who).status)).collect();
    wait_until("队列占满", 5, || code(&upload(addr, 2)) == (503, "busy".into()));
    let held: Vec<_> = (0..MAX_BODIES).map(slow).collect();
    assert_eq!(MAX_INFLIGHT, MAX_BODIES + source_score::db::QUEUE);
    assert_eq!(get(), 200, "上传全部占满时读取仍可用");
    drop((held, _rx));
    waiting.into_iter().for_each(|t| assert_eq!(t.join().unwrap(), 503));

    // 连接数：占满后新连接在 backlog 里等，释放一条即可服务
    let mut idle: Vec<_> = (0..MAX_CONNECTIONS).map(|_| std::net::TcpStream::connect(addr).unwrap()).collect();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let late = std::thread::spawn(move || get_status(addr));
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!late.is_finished(), "超过上限的连接不会被处理");
    idle.pop();
    assert_eq!(late.join().unwrap(), 200);
}
fn get_status(addr: SocketAddr) -> u16 {
    Client::connect(addr).unwrap().send("GET", "/v1/sources/scores", &[], b"").unwrap().status
}

/// P1-3：畸形请求洪峰下，304 仍然及时，内存不随攻击增长。严格阈值见 `bench abuse`，这里按调试构建放宽。
#[test]
fn garbage_flood_does_not_starve_readers() {
    use std::sync::{atomic::{AtomicBool, Ordering::Relaxed}, Arc};
    let d = Dir::new("garbage");
    let s = start(&d.0, &["--recompute-delay-secs", "3600"]);
    let addr = s.addr;
    let stop = Arc::new(AtomicBool::new(false));
    let attackers: Vec<_> = (0..16u32).map(|k| {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let bodies = ["[".repeat(65_536), format!("{{\"probes\":[{}0]}}", "0,".repeat(32_000)),
                          format!("{{\"x\":{}", "{\"a\":".repeat(13_000)), "\u{1}".repeat(65_536)];
            let mut seen = std::collections::BTreeMap::<u16, u32>::new();
            let ip = format!("203.0.113.{k}");
            for i in 0.. {
                if stop.load(Relaxed) { break }
                let r = Client::connect(addr).and_then(|mut c| c.send("POST", "/v1/sources/probes", &[("X-Forwarded-For", &ip)], bodies[i % 4].as_bytes()));
                // 未读完正文就拒绝时，连接可能先被重置
                *seen.entry(r.map_or(0, |r| r.status)).or_default() += 1;
            }
            seen
        })
    }).collect();
    let etag = s.get("/v1/sources/scores", &[]).header("etag").unwrap().to_owned();
    let mut c = Client::connect(addr).unwrap();
    let mut ms: Vec<f64> = (0..1_000).map(|i| {
        let ip = format!("10.0.{}.{}", i / 250, i % 250);
        let t = std::time::Instant::now();
        let r = c.send("GET", "/v1/sources/scores", &[("X-Forwarded-For", &ip), ("If-None-Match", &etag)], b"").unwrap();
        assert_eq!(r.status, 304);
        std::thread::sleep(std::time::Duration::from_millis(1));
        t.elapsed().as_secs_f64() * 1e3 - 1.0
    }).collect();
    stop.store(true, Relaxed);
    let mut seen = std::collections::BTreeMap::<u16, u32>::new();
    for a in attackers {
        for (k, n) in a.join().unwrap() { *seen.entry(k).or_default() += n }
    }
    ms.sort_unstable_by(f64::total_cmp);
    let status = std::fs::read_to_string(format!("/proc/{}/status", s.child.id())).unwrap();
    let hwm: u64 = status.lines().find(|l| l.starts_with("VmHWM")).unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    println!("攻击响应 {seen:?}；304 p50={:.2} p99={:.2} ms；VmHWM={hwm} KiB", ms[500], ms[990]);
    assert!(seen.keys().all(|k| matches!(k, 0 | 400 | 429 | 503)), "{seen:?}");
    // 每个 IP 每分钟最多 60 次进入解析（测试可能跨一次分钟边界）
    assert!(seen.get(&400).copied().unwrap_or(0) <= 16 * 60 * 2, "{seen:?}");
    assert!(seen.get(&429).copied().unwrap_or(0) + seen.get(&0).copied().unwrap_or(0) > 0, "{seen:?}");
    assert!(ms[990] < 100.0, "304 p99 = {:.2} ms", ms[990]);
    assert!(hwm < 50 * 1024, "VmHWM = {hwm} KiB");
}
