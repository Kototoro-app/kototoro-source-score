//! M1 压测与合成数据工具。只写自己新建的 /tmp/kss-bench-* 目录，结束即删除。
//!
//! 用法：bench <read|write|flood|crash> [--server PATH] [--cpu N] [--secs N]
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use source_score::client::{self, Client};
use source_score::model::{day_of, format_day};
use source_score::{db, now, BoxError};
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

type Res<T> = Result<T, BoxError>;

const SOURCES: u64 = 1_200;
const DAYS: i64 = 7;
const RAW_ROWS: i64 = 320_000;
const OPS: [&str; 4] = ["search", "details", "chapters", "content"];

// ---------- 临时目录与服务进程 ----------

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Res<Self> {
        let p = PathBuf::from(format!("/tmp/kss-bench-{name}-{}", std::process::id()));
        std::fs::create_dir(&p)?; // 已存在则报错，绝不复用
        Ok(Dir(p))
    }
    fn db(&self) -> PathBuf {
        self.0.join("score.db")
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Server {
    child: Child,
    addr: SocketAddr,
    spawned: Instant,
    /// （任务名, 开始, 结束），由服务端日志的到达时刻得出
    jobs: Arc<Mutex<Vec<(String, Instant, Instant)>>>,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Opts {
    server: PathBuf,
    cpu: Option<String>,
    secs: Option<u64>,
}

fn start(o: &Opts, dir: &Dir, extra: &[&str]) -> Res<Server> {
    let mut cmd = match &o.cpu {
        Some(c) => {
            let mut t = Command::new("taskset");
            t.args(["-c", c]).arg(&o.server);
            t
        }
        None => Command::new(&o.server),
    };
    let spawned = Instant::now();
    let mut child = cmd
        .args(["--listen", "127.0.0.1:0", "--db"])
        .arg(dir.db())
        .args(extra)
        .stderr(Stdio::piped())
        .spawn()?;
    let mut lines = BufReader::new(child.stderr.take().ok_or("stderr")?).lines();
    let addr = loop {
        let line = lines.next().ok_or("server exited early")??;
        if let Some(a) = line.strip_prefix("listening on ") {
            break a.parse()?;
        }
    };
    let jobs = Arc::new(Mutex::new(Vec::new()));
    let sink = jobs.clone();
    thread::spawn(move || {
        let mut begun = HashMap::new();
        for line in lines.map_while(Result::ok) {
            let t = Instant::now();
            let Some((name, what)) = line.strip_prefix("job ").and_then(|l| l.split_once(": ")) else {
                println!("  [server] {line}");
                continue;
            };
            if what == "start" {
                begun.insert(name.to_owned(), t);
            } else if let Some(b) = begun.remove(name) {
                if !what.starts_with("ok") {
                    println!("  [server] {line}");
                }
                sink.lock().unwrap().push((name.to_owned(), b, t));
            }
        }
    });
    Ok(Server { child, addr, spawned, jobs })
}

impl Server {
    fn status_kib(&self, key: &str) -> u64 {
        std::fs::read_to_string(format!("/proc/{}/status", self.child.id()))
            .ok()
            .and_then(|s| s.lines().find(|l| l.starts_with(key))?.split_whitespace().nth(1)?.parse().ok())
            .unwrap_or(0)
    }
    fn stop(mut self) -> Res<()> {
        Command::new("kill").arg(self.child.id().to_string()).status()?;
        let s = self.child.wait()?;
        if !s.success() {
            return Err(format!("graceful stop failed: {s}").into());
        }
        Ok(())
    }
    fn job_ms(&self, name: &str) -> Vec<f64> {
        self.jobs.lock().unwrap().iter().filter(|j| j.0 == name).map(|j| (j.2 - j.1).as_secs_f64() * 1e3).collect()
    }
    /// 每 20 ms 采样一次 VmRSS（KiB），直到 stop 置位。
    fn sample_rss(&self, stop: Arc<AtomicBool>) -> thread::JoinHandle<Vec<u64>> {
        let path = format!("/proc/{}/status", self.child.id());
        thread::spawn(move || {
            let mut out = Vec::new();
            while !stop.load(Relaxed) {
                let kib: Option<u64> = std::fs::read_to_string(&path).ok().and_then(|s| {
                    s.lines().find(|l| l.starts_with("VmRSS"))?.split_whitespace().nth(1)?.parse().ok()
                });
                out.extend(kib);
                thread::sleep(Duration::from_millis(20));
            }
            out
        })
    }
}

fn mib(kib: u64) -> f64 {
    kib as f64 / 1024.0
}

fn rss_report(label: &str, s: &[u64], hwm: u64) {
    let quarter = |i: usize| {
        let part = &s[s.len() * i / 4..s.len() * (i + 1) / 4];
        mib(part.iter().copied().max().unwrap_or(0))
    };
    println!(
        "{label}: samples={} peak VmRSS={:.1} MiB, VmHWM={:.1} MiB, per-quarter max={:.1}/{:.1}/{:.1}/{:.1} MiB",
        s.len(), mib(s.iter().copied().max().unwrap_or(0)), mib(hwm), quarter(0), quarter(1), quarter(2), quarter(3)
    );
}

fn percentiles(label: &str, v: &mut [f64]) -> f64 {
    if v.is_empty() {
        println!("{label}: no samples");
        return f64::NAN;
    }
    v.sort_unstable_by(f64::total_cmp);
    let p = |q: f64| v[((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1];
    println!(
        "{label}: n={} p50={:.3} p95={:.3} p99={:.3} max={:.3} ms",
        v.len(), p(0.50), p(0.95), p(0.99), v[v.len() - 1]
    );
    p(0.99)
}

// ---------- 合成数据 ----------

/// splitmix64，固定种子可复现。
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// 偏向小编号，近似真实热度分布。
    fn source(&mut self) -> u64 {
        (self.unit().powi(2) * SOURCES as f64) as u64
    }
}

fn source_name(i: u64) -> (String, usize) {
    match i % 6 {
        0 | 1 => (format!("PARSER_{i:04}"), 0),
        2 => (format!("MIHON_{}", 2_499_283_573_021_220_255u64 + i), 0),
        3 => (format!("IREADER_{}", 1000 + i), 1),
        4 => (format!("ANIYOMI_{}", 6_967_000_000_000_000_000u64 + i), 2),
        _ => (format!("CLOUDSTREAM_com.example.provider{i}"), 2),
    }
}

/// 填充 32 万条原始行（7 天）、30 天日聚合与初始快照，然后关库。
fn seed(dir: &Dir) -> Res<()> {
    let t = Instant::now();
    let mut conn = db::open(&dir.db())?;
    let today = day_of(now());
    let mut rng = Rng(42);
    let tx = conn.transaction()?;
    let mut n = 0i64;
    {
        let mut src = tx.prepare("INSERT INTO source (id, name, medium, adult, first_day) VALUES (?,?,?,?,?)")?;
        for i in 0..SOURCES {
            let (name, m) = source_name(i);
            src.execute(params![i as i64 + 1, name, m as i64 + 1, i % 9 == 0, today - 30])?;
        }
        let mut raw = tx.prepare("INSERT OR IGNORE INTO probe_raw VALUES (?,?,?,?,?,?,?,?,?,?,?)")?;
        let mut rep = tx.prepare("INSERT INTO report_day VALUES (?,?,?,1,?)")?;
        let mut device = 0u64;
        while n < RAW_ROWS {
            let day = today - 1 - (device % DAYS as u64) as i64;
            let mut rid = [0u8; 16];
            rid[..8].copy_from_slice(&rng.next().to_be_bytes());
            rid[8..].copy_from_slice(&device.to_be_bytes());
            let region = 1 + rng.below(9) as i64;
            let before = n;
            for _ in 0..3 + rng.below(8) {
                let s = rng.source();
                let quality = 0.3 + 0.7 * (s * 7919 % 100) as f64 / 100.0;
                for op in 1..=4i64 {
                    let total = 1 + rng.below(30) as i64;
                    let ok = (0..total).filter(|_| rng.unit() < quality).count() as i64;
                    let ch = if rng.below(20) == 0 { rng.below(5) as i64 } else { 0 };
                    let p50 = (ok > 0).then(|| 200 + rng.below(4_000) as i64);
                    let added = raw.execute(params![
                        day, rid, s as i64 + 1, op, region, ok, total - ok, ok / 20, ch, p50, p50.map(|p| p * 2)
                    ])?;
                    n += added as i64;
                    if n >= RAW_ROWS {
                        break;
                    }
                }
                if n >= RAW_ROWS {
                    break;
                }
            }
            rep.execute(params![day, rid, n - before, [0u8; 32]])?;
            device += 1;
        }
    }
    // 令首次聚合覆盖全部 7 天
    tx.execute("INSERT INTO job_state (name, last_ok_at) VALUES ('rollup_dirty_from', ?)", [today - 7])?;
    tx.commit()?;
    let t7 = Instant::now();
    db::rollup(&mut conn, now())?;
    let rollup7 = t7.elapsed();
    // 用这 7 天的聚合平移出其余 23 天，让评分读满 30 天窗口
    for k in 1..=4 {
        conn.execute(
            "INSERT INTO source_probe_daily SELECT day - 7 * ?1, region, source_id, op, reporters, ok_w, fail_w,
             empty_w, challenge_w, p50_ms FROM source_probe_daily
             WHERE day BETWEEN ?2 - 7 AND ?2 - 1 AND day - 7 * ?1 >= ?2 - 30",
            params![k, today],
        )?;
    }
    let empty = db::load_snapshots(&conn, now())?;
    let snaps = db::recompute(&mut conn, now(), Some(&empty))?;
    let one = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, i64>(0));
    println!(
        "seed: raw={} reports={} daily={} sources={} rollup(7d, in-process)={:.0} ms",
        one("SELECT count(*) FROM probe_raw")?, one("SELECT count(*) FROM report_day")?,
        one("SELECT count(*) FROM source_probe_daily")?, one("SELECT count(*) FROM source")?,
        rollup7.as_secs_f64() * 1e3
    );
    let g = &snaps.by_region[0];
    println!(
        "seed: published={} plain={} gzip={} br={} bytes (GLOBAL)",
        g.source_count, g.plain.len(), g.gzip.len(), g.br.len()
    );
    db::checkpoint(&conn)?;
    drop(conn);
    println!("seed: db={:.1} MiB, took {:.1} s", std::fs::metadata(dir.db())?.len() as f64 / 1048576.0, t.elapsed().as_secs_f64());
    Ok(())
}

struct Upload {
    rid: String,
    ip: String,
    nonce: String,
    body: Vec<u8>,
    rows: u32,
}

/// 预先生成不同伪名、不同 IP 的批次；PoW 用多线程按真实难度求解。
fn uploads(count: usize, rows: usize, bits: u32, salt: u64) -> Vec<Upload> {
    let day = format_day(day_of(now()) - 1);
    let next = AtomicUsize::new(0);
    let out = Mutex::new(Vec::with_capacity(count));
    thread::scope(|s| {
        for _ in 0..6 {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Relaxed);
                if i >= count {
                    break;
                }
                let mut rng = Rng(salt << 32 | i as u64);
                let rid = format!("{:016x}{:016x}", rng.next(), rng.next());
                let probes: Vec<Value> = (0..rows)
                    .map(|k| {
                        // 每批来源互不相同，行键因此不重复
                        let (name, m) = source_name((i as u64 * 31 + k as u64 / 4 * 17) % SOURCES);
                        let ok = 1 + rng.below(20);
                        json!({"source": name, "medium": source_score::model::MEDIA[m], "op": OPS[k % 4],
                               "ok": ok, "fail": rng.below(5), "empty": 0, "challenge": 0,
                               "p50_ms": 300 + rng.below(3000), "p90_ms": 5000})
                    })
                    .collect();
                let body = json!({"v":1,"day":day,"rid":rid,"region":source_score::model::REGIONS[1 + i % 9],"probes":probes})
                    .to_string().into_bytes();
                let nonce = client::solve(&day, &rid, &body, bits).to_string();
                let ip = format!("100.{}.{}.{}", 64 + i / 65_536, i / 256 % 256, i % 256);
                out.lock().unwrap().push(Upload { rid, ip, nonce, body, rows: rows as u32 });
            });
        }
    });
    out.into_inner().unwrap()
}

fn post(c: &mut Client, u: &Upload) -> std::io::Result<u16> {
    let h = [("X-Forwarded-For", u.ip.as_str()), ("X-Kss-Pow", u.nonce.as_str()), ("Content-Type", "application/json")];
    Ok(c.send("POST", "/v1/sources/probes", &h, &u.body)?.status)
}

/// 核对已收到 202 的批次是否全部在库且行数一致。返回缺失数。
fn missing(conn: &Connection, accepted: &[&Upload]) -> Res<usize> {
    let mut q = conn.prepare(
        "SELECT (SELECT count(*) FROM probe_raw p WHERE p.day = ?1 AND p.rid = unhex(?2)),
                (SELECT count(*) FROM report_day r WHERE r.day = ?1 AND r.rid = unhex(?2))",
    )?;
    let day = day_of(now()) - 1;
    let mut lost = 0;
    for u in accepted {
        let (rows, rep): (u32, u32) = q.query_row(params![day, u.rid], |r| Ok((r.get(0)?, r.get(1)?)))?;
        lost += usize::from(rows != u.rows || rep != 1);
    }
    Ok(lost)
}

fn integrity(conn: &Connection) -> Res<String> {
    Ok(conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?)
}

// ---------- 场景 ----------

/// 读延迟与内存：先测无重算的基线，再在连续重算 + 写入期间测同样的读负载。
fn read(o: &Opts) -> Res<()> {
    let dir = Dir::new("read")?;
    seed(&dir)?;
    let phase = o.secs.unwrap_or(20);
    let writes = uploads((phase * 4) as usize, 40, 18, 1);
    let delay = (phase + 2).to_string();
    let s = start(o, &dir, &["--recompute-delay-secs", &delay, "--recompute-interval-secs", "1"])?;
    println!("server: cpu={} idle VmRSS={:.1} MiB", o.cpu.as_deref().unwrap_or("any"), mib(s.status_kib("VmRSS")));
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let ip = Arc::new(AtomicU32::new(0));
    thread::sleep(Duration::from_secs(1)); // 等启动时的清理结束

    // kind：true 为条件请求（304），false 为 br 正文（200）
    type Sample = (Instant, Instant, bool);
    let load = |until: Instant| -> Res<Vec<Sample>> {
        let addr = s.addr;
        let handles: Vec<_> = (0..8u64)
            .map(|k| {
                let ip = ip.clone();
                thread::spawn(move || -> std::io::Result<Vec<Sample>> {
                    let mut c = Client::connect(addr)?;
                    let mut etag = String::new();
                    let mut out = Vec::new();
                    let mut due = Instant::now() + Duration::from_micros(k * 500);
                    while due < until {
                        thread::sleep(due.saturating_duration_since(Instant::now()));
                        due += Duration::from_millis(4); // 8 连接 × 250/s = 2,000 请求/秒
                        let i = ip.fetch_add(1, Relaxed);
                        let xff = format!("10.{}.{}.{}", i >> 16 & 255, i >> 8 & 255, i & 255);
                        let want_body = out.len() % 4 == 3;
                        let mut h = vec![("X-Forwarded-For", xff.as_str()), ("Accept-Encoding", "gzip, br")];
                        if !want_body {
                            h.push(("If-None-Match", &etag));
                        }
                        let t = Instant::now();
                        let r = c.send("GET", "/v1/sources/scores?region=CN", &h, b"")?;
                        let end = Instant::now();
                        assert!(matches!(r.status, 200 | 304), "status {}", r.status);
                        let fresh = r.header("etag").unwrap_or("").to_owned();
                        out.push((t, end, r.status == 304));
                        etag = fresh;
                    }
                    Ok(out)
                })
            })
            .collect();
        let mut all = Vec::new();
        for h in handles {
            all.extend(h.join().map_err(|_| "load thread panicked")??);
        }
        Ok(all)
    };
    let ms = |v: &[Sample], hit: bool| -> Vec<f64> {
        v.iter().filter(|x| x.2 == hit).map(|x| (x.1 - x.0).as_secs_f64() * 1e3).collect()
    };

    let base = load(Instant::now() + Duration::from_secs(phase))?;
    if !s.job_ms("recompute").is_empty() {
        return Err("recompute ran during the baseline phase".into());
    }
    println!("-- 基线（无重算）");
    let p99 = percentiles("304", &mut ms(&base, true));
    percentiles("200 br", &mut ms(&base, false));

    while s.job_ms("recompute").is_empty() {
        thread::sleep(Duration::from_millis(20));
    }
    let addr = s.addr;
    let until = Instant::now() + Duration::from_secs(phase);
    let writer = thread::spawn(move || -> std::io::Result<usize> {
        let mut c = Client::connect(addr)?;
        let mut ok = 0;
        for u in writes.iter().take_while(|_| Instant::now() < until) {
            let t = Instant::now();
            ok += usize::from(post(&mut c, u)? == 202);
            thread::sleep(Duration::from_millis(230).saturating_sub(t.elapsed()));
        }
        Ok(ok)
    });
    let busy = load(until)?;
    let written = writer.join().map_err(|_| "writer panicked")??;
    let windows: Vec<_> = s.jobs.lock().unwrap().iter().filter(|j| j.0 == "recompute").map(|j| (j.1, j.2)).collect();
    // 只取与某次重算有重叠的请求
    let during: Vec<Sample> = busy.iter().copied().filter(|x| windows.iter().any(|w| x.0 < w.1 && x.1 > w.0)).collect();
    println!("-- 重算进行中（每次内容均有变化，10 份快照全部重新压缩；同时写入 {written} 批）");
    let p99_busy = percentiles("304", &mut ms(&during, true));
    percentiles("200 br", &mut ms(&during, false));
    println!("304 p99 ratio: {:.2}x", p99_busy / p99);
    percentiles("recompute job", &mut s.job_ms("recompute"));
    stop.store(true, Relaxed);
    rss_report("memory", &rss.join().map_err(|_| "sampler")?, s.status_kib("VmHWM"));
    println!("reads: {}", base.len() + busy.len());
    s.stop()
}

/// 固定速率写入，期间照常重算。
fn write(o: &Opts) -> Res<()> {
    const RATE: u64 = 30;
    let dir = Dir::new("write")?;
    seed(&dir)?;
    let secs = o.secs.unwrap_or(60);
    let t = Instant::now();
    let ups = uploads((RATE * secs) as usize, 40, 18, 2);
    println!("pow: {} batches at 18 bits solved in {:.1} s", ups.len(), t.elapsed().as_secs_f64());
    let s = start(o, &dir, &["--recompute-delay-secs", "5", "--recompute-interval-secs", "10"])?;
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let next = AtomicUsize::new(0);
    let done = Mutex::new(Vec::new());
    let begin = Instant::now();
    thread::scope(|sc| {
        for _ in 0..8 {
            sc.spawn(|| {
                let mut c = Client::connect(s.addr).unwrap();
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    let Some(u) = ups.get(i) else { break };
                    let due = begin + Duration::from_micros(i as u64 * 1_000_000 / RATE);
                    thread::sleep(due.saturating_duration_since(Instant::now()));
                    let status = post(&mut c, u).unwrap();
                    // 自计划时刻算起，避免漏记排队
                    done.lock().unwrap().push((i, status, due.elapsed().as_secs_f64() * 1e3));
                }
            });
        }
    });
    let took = begin.elapsed().as_secs_f64();
    let done = done.into_inner().unwrap();
    let ok: Vec<&Upload> = done.iter().filter(|d| d.1 == 202).map(|d| &ups[d.0]).collect();
    println!("sustained: sent={} accepted={} in {:.1} s = {:.1} batches/s, {:.0} rows/s", done.len(), ok.len(), took, ok.len() as f64 / took, ok.len() as f64 * 40.0 / took);
    percentiles("write latency", &mut done.iter().map(|d| d.2).collect::<Vec<_>>());
    percentiles("recompute job", &mut s.job_ms("recompute"));
    stop.store(true, Relaxed);
    rss_report("memory", &rss.join().map_err(|_| "sampler")?, s.status_kib("VmHWM"));
    s.stop()?;
    let conn = db::open(&dir.db())?;
    println!("lost accepted batches: {}; integrity_check: {}", missing(&conn, &ok)?, integrity(&conn)?);
    Ok(())
}

/// 128 连接不间断提交，打满队列；同一批被 503 后重试，直到时间用完。
fn flood(o: &Opts) -> Res<()> {
    let dir = Dir::new("flood")?;
    seed(&dir)?;
    let secs = o.secs.unwrap_or(30);
    let ups = uploads(12_000, 40, 8, 3); // 48 万行，低于全站每日 50 万行
    let s = start(o, &dir, &["--pow-bits", "8", "--recompute-delay-secs", "3", "--recompute-interval-secs", "5"])?;
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let next = AtomicUsize::new(0);
    let accepted = Mutex::new(Vec::new());
    let codes = Mutex::new(HashMap::<u16, usize>::new());
    let begin = Instant::now();
    let until = begin + Duration::from_secs(secs);
    let last_accept = Mutex::new(begin);
    thread::scope(|sc| {
        for _ in 0..128 {
            sc.spawn(|| {
                let mut c = Client::connect(s.addr).unwrap();
                while let Some((i, u)) = Some(next.fetch_add(1, Relaxed)).and_then(|i| Some((i, ups.get(i)?))) {
                    loop {
                        if Instant::now() >= until {
                            return;
                        }
                        let status = post(&mut c, u).unwrap();
                        *codes.lock().unwrap().entry(status).or_default() += 1;
                        if status == 202 {
                            accepted.lock().unwrap().push(i);
                            *last_accept.lock().unwrap() = Instant::now();
                            break;
                        }
                        thread::sleep(Duration::from_millis(2));
                    }
                }
            });
        }
    });
    let took = (*last_accept.lock().unwrap() - begin).as_secs_f64();
    let ok: Vec<&Upload> = accepted.into_inner().unwrap().into_iter().map(|i| &ups[i]).collect();
    println!("flood: accepted={} of {} in {:.1} s = {:.0} batches/s; status counts={:?}", ok.len(), ups.len(), took, ok.len() as f64 / took, codes.into_inner().unwrap());
    percentiles("recompute job", &mut s.job_ms("recompute"));
    stop.store(true, Relaxed);
    rss_report("memory", &rss.join().map_err(|_| "sampler")?, s.status_kib("VmHWM"));
    s.stop()?;
    let conn = db::open(&dir.db())?;
    println!("lost accepted batches: {}; integrity_check: {}", missing(&conn, &ok)?, integrity(&conn)?);
    Ok(())
}

fn copy_db(from: &Dir, to: &Path) -> Res<()> {
    std::fs::create_dir(to)?;
    for f in ["score.db", "score.db-wal"] {
        if from.0.join(f).exists() {
            std::fs::copy(from.0.join(f), to.join(f))?;
        }
    }
    Ok(())
}

/// 写入与重算过程中 kill -9，反复 5 轮。
fn crash(o: &Opts) -> Res<()> {
    let dir = Dir::new("crash")?;
    seed(&dir)?;
    let ups = uploads(2_500, 40, 18, 4);
    let next = AtomicUsize::new(0);
    let accepted = Mutex::new(Vec::new());
    for round in 1..=5u64 {
        let mut s = start(o, &dir, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "1"])?;
        let before = accepted.lock().unwrap().len();
        thread::scope(|sc| {
            for _ in 0..8 {
                sc.spawn(|| {
                    let mut c = Client::connect(s.addr).unwrap();
                    while let Some((i, u)) = Some(next.fetch_add(1, Relaxed)).and_then(|i| Some((i, ups.get(i)?))) {
                        match post(&mut c, u) {
                            Ok(202) => accepted.lock().unwrap().push(i),
                            Ok(503) => {}
                            Ok(x) => panic!("status {x}"),
                            Err(_) => return, // 进程已被杀
                        }
                        thread::sleep(Duration::from_millis(40));
                    }
                });
            }
            thread::sleep(Duration::from_millis(1_800 + round * 137));
            let _ = Command::new("kill").args(["-9", &s.child.id().to_string()]).status();
        });
        let status = s.child.wait()?;
        // 在副本上检查，不影响真实恢复路径
        let copy = dir.0.join(format!("copy{round}"));
        copy_db(&dir, &copy)?;
        let wal = std::fs::metadata(dir.0.join("score.db-wal")).map_or(0, |m| m.len());
        let check = integrity(&Connection::open(copy.join("score.db"))?)?;
        std::fs::remove_dir_all(&copy)?;

        // 重启，长延迟确保读到的是恢复的快照而不是新重算的
        let s = start(o, &dir, &["--recompute-delay-secs", "3600"])?;
        let ready = s.spawned.elapsed();
        let r = Client::connect(s.addr)?.send("GET", "/v1/sources/scores", &[], b"")?;
        let first = s.spawned.elapsed();
        let v: Value = serde_json::from_slice(&r.body)?;
        let n = v["sources"].as_array().map_or(0, Vec::len);
        s.stop()?;
        let conn = db::open(&dir.db())?;
        let acc = accepted.lock().unwrap();
        let all: Vec<&Upload> = acc.iter().map(|i| &ups[*i]).collect();
        println!(
            "round {round}: {status}, wal={:.1} MiB, accepted this round={}, integrity(copy)={check}, listening after {:.0} ms, first 200 after {:.0} ms with {n} sources, integrity(after restart)={}, lost={}/{}",
            wal as f64 / 1048576.0, acc.len() - before, ready.as_secs_f64() * 1e3, first.as_secs_f64() * 1e3,
            integrity(&conn)?, missing(&conn, &all)?, all.len()
        );
        if n == 0 || r.status != 200 {
            return Err("snapshot not restored".into());
        }
    }
    Ok(())
}

fn main() -> Res<()> {
    let mut args = std::env::args().skip(1);
    let scenario = args.next().unwrap_or_default();
    let server = std::env::current_exe()?.with_file_name("source-score");
    let mut o = Opts { server, cpu: None, secs: None };
    while let Some(a) = args.next() {
        let v = args.next().ok_or("missing value")?;
        match a.as_str() {
            "--server" => o.server = v.into(),
            "--cpu" => o.cpu = Some(v),
            "--secs" => o.secs = Some(v.parse()?),
            _ => return Err(format!("unknown argument {a}").into()),
        }
    }
    println!("== {scenario} ==");
    match scenario.as_str() {
        "read" => read(&o),
        "write" => write(&o),
        "flood" => flood(&o),
        "crash" => crash(&o),
        _ => Err("usage: bench <read|write|flood|crash> [--server PATH] [--cpu N] [--secs N]".into()),
    }
}
