//! M1 压测与合成数据工具。只写自己新建的 /tmp/kss-bench-* 目录，结束即删除。
//!
//! 用法：bench <read|write|flood|crash|capacity|abuse> [--server PATH] [--cpu N] [--secs N] [--rate N] [--cgroup]
//! 任何丢批、完整性失败或指标超标都会以非零状态退出。
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use source_score::client::{self, Client};
use source_score::model::{day_of, format_day};
use source_score::{db, now, BoxError};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type Res<T> = Result<T, BoxError>;

const SOURCES: u64 = 1_200;
const DAYS: i64 = 7;
const RAW_ROWS: i64 = 320_000;
const OPS: [&str; 4] = ["search", "details", "chapters", "content"];

// 验收线
const MAX_RSS_MIB: f64 = 50.0;
const MAX_304_P99_MS: f64 = 5.0;
const MAX_P99_RATIO: f64 = 2.0;

/// 逐项验收；`finish` 在有任何一项不合格时返回错误，进程因此以非零状态退出。
#[derive(Default)]
struct Gate(Vec<String>);
impl Gate {
    fn check(&mut self, what: impl Into<String>, ok: bool) {
        let what = what.into();
        println!("[{}] {what}", if ok { "PASS" } else { "FAIL" });
        if !ok {
            self.0.push(what);
        }
    }
    fn p99(&mut self, what: &str, ms: f64) {
        self.check(format!("{what} p99 {ms:.3} ms < {MAX_304_P99_MS} ms"), ms < MAX_304_P99_MS);
    }
    fn finish(self) -> Res<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        Err(format!("{} check(s) failed: {}", self.0.len(), self.0.join("; ")).into())
    }
}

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
    /// 失败的任务日志
    failed: Arc<Mutex<Vec<String>>>,
    /// 各次任务的最长单步，即写线程连续被占用的时间
    steps: Arc<Mutex<Vec<String>>>,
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
    rate: Option<u64>,
    cgroup: bool,
}

fn start(o: &Opts, dir: &Dir, extra: &[&str]) -> Res<Server> {
    // systemd-run --scope 与 taskset 都会 exec 目标程序，因此子进程 PID 就是服务本身
    let mut argv: Vec<std::ffi::OsString> = Vec::new();
    if o.cgroup {
        let limits = ["-p", "MemoryHigh=48M", "-p", "MemoryMax=96M", "-p", "MemorySwapMax=0", "--"];
        argv.extend(["systemd-run", "--user", "--scope", "--quiet"].iter().chain(&limits).map(Into::into));
    }
    if let Some(c) = &o.cpu {
        argv.extend(["taskset", "-c", c].map(Into::into));
    }
    argv.push(o.server.clone().into());
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..]);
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
    let (sink, failed) = (jobs.clone(), Arc::new(Mutex::new(Vec::new())));
    let steps = Arc::new(Mutex::new(Vec::new()));
    let (bad, log) = (failed.clone(), steps.clone());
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
                    bad.lock().unwrap().push(line.clone());
                } else if let Some((_, step)) = what.split_once("longest ") {
                    log.lock().unwrap().push(format!("{name} {step}"));
                }
                sink.lock().unwrap().push((name.to_owned(), b, t));
            }
        }
    });
    Ok(Server { child, addr, spawned, jobs, failed, steps })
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
    fn print_steps(&self) {
        println!("longest uninterrupted steps: {}", self.steps.lock().unwrap().join("; "));
    }
    fn wait_job(&self, name: &str, count: usize) -> Res<()> {
        let end = Instant::now() + Duration::from_secs(120);
        while self.job_ms(name).len() < count {
            if Instant::now() > end {
                return Err(format!("timed out waiting for job {name}").into());
            }
            thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }
    /// 内存验收：RSS 峰值；在 cgroup 里运行时再报告内核记账与限流、OOM 次数。须在停服务前调用。
    fn memory(&self, o: &Opts, gate: &mut Gate, samples: &[u64]) -> Res<()> {
        let hwm = self.status_kib("VmHWM");
        rss_report("memory", samples, hwm);
        gate.check(format!("VmHWM {:.1} MiB < {MAX_RSS_MIB} MiB", mib(hwm)), hwm > 0 && mib(hwm) < MAX_RSS_MIB);
        if !o.cgroup {
            return Ok(());
        }
        let own = std::fs::read_to_string(format!("/proc/{}/cgroup", self.child.id()))?;
        let dir = format!("/sys/fs/cgroup{}", own.trim().strip_prefix("0::").ok_or("not cgroup v2")?);
        let read = |f: &str| std::fs::read_to_string(format!("{dir}/{f}"));
        let num = |f: &str| -> Res<f64> { Ok(read(f)?.trim().parse::<f64>()? / 1048576.0) };
        let stat = read("memory.stat")?;
        let part = |k: &str| {
            let line = stat.lines().find_map(|l| l.strip_prefix(k)?.trim().parse::<f64>().ok());
            line.unwrap_or(f64::NAN) / 1048576.0
        };
        let events = read("memory.events")?.trim().replace('\n', ", ");
        println!(
            "cgroup: high={:.0} MiB max={:.0} MiB swap.max={} peak={:.1} MiB current={:.1} MiB (anon={:.1} file={:.1} kernel={:.1}); events: {events}",
            num("memory.high")?, num("memory.max")?, read("memory.swap.max")?.trim(), num("memory.peak")?, num("memory.current")?,
            part("anon "), part("file "), part("kernel ")
        );
        gate.check("cgroup: no OOM", events.contains("oom 0") && events.contains("oom_kill 0"));
        Ok(())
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
    fn source(&mut self, sources: u64) -> u64 {
        // 高基数场景用均匀分布，让大多数来源都达到公开门槛
        let skew = if sources > SOURCES { 1 } else { 2 };
        (self.unit().powi(skew) * sources as f64) as u64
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
fn seed(dir: &Dir, sources: u64) -> Res<()> {
    let t = Instant::now();
    let mut conn = db::open(&dir.db())?;
    let today = day_of(now());
    let mut rng = Rng(42);
    let tx = conn.transaction()?;
    let mut n = 0i64;
    {
        let mut src = tx.prepare("INSERT INTO source (id, name, medium, adult, first_day) VALUES (?,?,?,?,?)")?;
        for i in 0..sources {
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
                let s = rng.source(sources);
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
    tx.execute("INSERT INTO dirty_day (day) SELECT DISTINCT day FROM probe_raw", [])?;
    // 默认不触发补做备份，需要的场景自己删掉这一行
    tx.execute("INSERT INTO job_state (name, last_ok_at) VALUES ('backup', ?)", [now()])?;
    tx.commit()?;
    let t7 = Instant::now();
    db::rollup(&mut conn, now())?;
    let rollup7 = t7.elapsed();
    // 用这 7 天的聚合平移出其余 23 天，让评分读满 30 天窗口
    for k in 1..=4 {
        conn.execute(
            "INSERT INTO source_probe_daily SELECT day - 7 * ?1, region, source_id, op, reporters, ok_w, fail_w,
             empty_w, challenge_w, p50_ms, devices FROM source_probe_daily
             WHERE day BETWEEN ?2 - 7 AND ?2 - 1 AND day - 7 * ?1 >= ?2 - 30",
            params![k, today],
        )?;
    }
    let (empty, _) = db::load_snapshots(&conn, now())?;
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
    /// 生成时确定的日期，核对时不再取“昨天”，跨午夜也不会误报
    day: i64,
    rid: String,
    ip: String,
    nonce: String,
    body: Vec<u8>,
    rows: u32,
    /// 其中使用全新来源名的行数，可能因字典预算被丢弃
    fresh: u32,
}

/// 预先生成不同伪名、不同 IP 的批次；PoW 用多线程按真实难度求解。
fn uploads(count: usize, rows: usize, fresh: usize, bits: u32, salt: u64) -> Vec<Upload> {
    let day_no = day_of(now()) - 1;
    let day = format_day(day_no);
    let next = AtomicUsize::new(0);
    let out = Mutex::new(Vec::with_capacity(count));
    thread::scope(|s| {
        for _ in 0..12 {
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
                        let (mut name, m) = source_name((i as u64 * 31 + k as u64 / 4 * 17) % SOURCES);
                        if k < fresh {
                            name = format!("FRESH_{salt}_{i}_{k}");
                        }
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
                out.lock().unwrap().push(Upload { day: day_no, rid, ip, nonce, body, rows: rows as u32, fresh: fresh as u32 });
            });
        }
    });
    out.into_inner().unwrap()
}

fn post(c: &mut Client, u: &Upload) -> std::io::Result<u16> {
    post_from(c, u, &u.ip)
}

fn post_from(c: &mut Client, u: &Upload, ip: &str) -> std::io::Result<u16> {
    let h = [("X-Forwarded-For", ip), ("X-Kss-Pow", u.nonce.as_str()), ("Content-Type", "application/json")];
    Ok(c.send("POST", "/v1/sources/probes", &h, &u.body)?.status)
}

/// 异步客户端：在一条连接上发一个上传请求，返回状态码。
async fn post_async(c: &mut TcpStream, u: &Upload) -> std::io::Result<u16> {
    let bad = || std::io::Error::from(std::io::ErrorKind::InvalidData);
    let mut req = format!(
        "POST /v1/sources/probes HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: {}\r\nX-Kss-Pow: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        u.ip, u.nonce, u.body.len()
    ).into_bytes();
    req.extend_from_slice(&u.body);
    c.write_all(&req).await?;
    let mut buf = Vec::with_capacity(512);
    loop {
        if c.read_buf(&mut buf).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
        let head = std::str::from_utf8(&buf[..end]).map_err(|_| bad())?.to_ascii_lowercase();
        let len: usize = head.lines().find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok()).ok_or_else(bad)?;
        while buf.len() < end + 4 + len {
            if c.read_buf(&mut buf).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
        }
        return head.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or_else(bad);
    }
}

struct Sent {
    index: usize,
    /// 状态码，或超时、连接错误的描述
    outcome: Result<u16, String>,
    /// 自计划发送时刻算起，含任何排队
    ms: f64,
    /// 实际发出比计划晚了多少，用来确认发压端没有掩盖服务端排队
    lag_ms: f64,
}

/// 发压端的边界。
#[derive(Clone, Copy)]
struct Limits {
    concurrent: usize,
    /// 单个请求的时限
    request: Duration,
    /// 最后一批的计划时刻之后，整个场景最多再等多久
    drain: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        // 并发低于服务端 256 条连接的上限，给读者留余量
        Limits { concurrent: 200, request: Duration::from_secs(20), drain: Duration::from_secs(30) }
    }
}

/// 开放到达：每批按计划时刻发出，不等前面的批次返回。在途数触顶时该批直接记为失败，
/// 绝不停下来等名额：在途请求只由本循环驱动，一等就谁也推进不了。每批必有一条记录。
fn open_loop(addr: SocketAddr, ups: &[Upload], rate: u64, limits: Limits) -> Res<(Vec<Sent>, usize, usize)> {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    rt.block_on(async {
        let permits = Arc::new(tokio::sync::Semaphore::new(limits.concurrent));
        let pool: Rc<RefCell<Vec<TcpStream>>> = Default::default();
        let out: Rc<RefCell<Vec<Sent>>> = Default::default();
        let (mut capped, mut peak) = (0, 0);
        let begin = Instant::now() + Duration::from_millis(50);
        let mut pending = Vec::new();
        for (index, u) in ups.iter().enumerate() {
            let due = begin + Duration::from_micros(index as u64 * 1_000_000 / rate);
            tokio::time::sleep_until(due.into()).await;
            let next = ups.get(index + 1).map(|_| begin + Duration::from_micros((index as u64 + 1) * 1_000_000 / rate));
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                capped += 1;
                let late = due.elapsed().as_secs_f64() * 1e3;
                out.borrow_mut().push(Sent { index, outcome: Err("client cap".into()), ms: late, lag_ms: late });
                if next.is_some() {
                    drive(&mut pending, next).await;
                }
                continue;
            };
            peak = peak.max(limits.concurrent - permits.available_permits());
            let (pool, out) = (pool.clone(), out.clone());
            pending.push(Box::pin(async move {
                let _permit = permit;
                let lag_ms = due.elapsed().as_secs_f64() * 1e3;
                let send = async {
                    let idle = pool.borrow_mut().pop();
                    let mut c = match idle {
                        Some(c) => c,
                        None => TcpStream::connect(addr).await?,
                    };
                    let status = post_async(&mut c, u).await?;
                    pool.borrow_mut().push(c);
                    std::io::Result::Ok(status)
                };
                let outcome = match tokio::time::timeout(limits.request, send).await {
                    Ok(r) => r.map_err(|e| e.kind().to_string()),
                    Err(_) => Err("timeout".into()),
                };
                out.borrow_mut().push(Sent { index, outcome, ms: due.elapsed().as_secs_f64() * 1e3, lag_ms });
            }));
            // 非 'static 借用不能 spawn，改为在主循环等待期间一并驱动
            if next.is_some() {
                drive(&mut pending, next).await;
            }
        }
        // 整个场景的截止时刻；到点仍未完成的批次记为失败
        let deadline = begin + Duration::from_micros(ups.len() as u64 * 1_000_000 / rate) + limits.drain;
        let _ = tokio::time::timeout_at(deadline.into(), drive(&mut pending, None)).await;
        drop(pending);
        let mut sent = std::mem::take(&mut *out.borrow_mut());
        let seen: std::collections::HashSet<usize> = sent.iter().map(|s| s.index).collect();
        let ms = begin.elapsed().as_secs_f64() * 1e3;
        sent.extend((0..ups.len()).filter(|i| !seen.contains(i)).map(|index| {
            Sent { index, outcome: Err("scenario deadline".into()), ms, lag_ms: 0.0 }
        }));
        Ok((sent, capped, peak))
    })
}

/// 同时推进所有在途请求，直到时刻 `until`；为 None 时直到全部完成。
async fn drive<F: std::future::Future<Output = ()> + Unpin>(pending: &mut Vec<F>, until: Option<Instant>) {
    let all = std::future::poll_fn(|cx| {
        pending.retain_mut(|f| std::pin::Pin::new(f).poll(cx).is_pending());
        // 有截止时刻时一直等到点，即使暂时没有在途请求
        if pending.is_empty() && until.is_none() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
    });
    match until {
        Some(t) => drop(tokio::time::timeout_at(t.into(), all).await),
        None => all.await,
    }
}

/// 状态码与错误的分布。
fn tally(sent: &[Sent]) -> BTreeMap<String, usize> {
    let mut m = BTreeMap::new();
    for s in sent {
        *m.entry(match &s.outcome { Ok(c) => c.to_string(), Err(e) => e.clone() }).or_default() += 1;
    }
    m
}

/// 以固定间隔发条件请求，直到 stop 置位；返回各次 304 的（开始时刻, 毫秒）。
fn watch_304(addr: SocketAddr, every: Duration, net: u8, stop: Arc<AtomicBool>) -> thread::JoinHandle<std::io::Result<Vec<(Instant, f64)>>> {
    thread::spawn(move || {
        let mut c = Client::connect(addr)?;
        let (mut etag, mut out, mut i) = (String::new(), Vec::new(), 0u32);
        let mut due = Instant::now();
        while !stop.load(Relaxed) {
            thread::sleep(due.saturating_duration_since(Instant::now()));
            let ip = format!("{net}.{}.{}.{}", i >> 16 & 255, i >> 8 & 255, i & 255);
            i += 1;
            let r = c.send("GET", "/v1/sources/scores?region=CN", &[("X-Forwarded-For", &ip), ("Accept-Encoding", "br"), ("If-None-Match", &etag)], b"")?;
            match r.status {
                304 => out.push((due, due.elapsed().as_secs_f64() * 1e3)),
                200 => etag = r.header("etag").unwrap_or("").to_owned(),
                s => return Err(std::io::Error::other(format!("GET status {s}"))),
            }
            due = (due + every).max(Instant::now() - every);
        }
        Ok(out)
    })
}

/// 核对已收到 202 的批次是否全部在库。`fresh` 行可能被字典预算丢弃，其余一行不能少。返回缺失批数。
fn missing(conn: &Connection, accepted: &[&Upload]) -> Res<usize> {
    let mut q = conn.prepare(
        "SELECT (SELECT count(*) FROM probe_raw p WHERE p.day = ?1 AND p.rid = unhex(?2)),
                (SELECT row_count FROM report_day r WHERE r.day = ?1 AND r.rid = unhex(?2) AND r.body_hash = ?3)",
    )?;
    let mut lost = 0;
    for u in accepted {
        let hash = source_score::pow::sha256(&u.body);
        let (rows, rep): (u32, Option<u32>) = q.query_row(params![u.day, u.rid, hash], |r| Ok((r.get(0)?, r.get(1)?)))?;
        lost += usize::from(rep != Some(rows) || !(u.rows - u.fresh..=u.rows).contains(&rows));
    }
    Ok(lost)
}

fn integrity(conn: &Connection) -> Res<String> {
    Ok(conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?)
}

/// 停服务后的落盘核对。
fn verify(gate: &mut Gate, dir: &Dir, accepted: &[&Upload]) -> Res<Connection> {
    let conn = db::open(&dir.db())?;
    let lost = missing(&conn, accepted)?;
    gate.check(format!("lost accepted batches: {lost} of {}", accepted.len()), lost == 0 && !accepted.is_empty());
    let check = integrity(&conn)?;
    gate.check(format!("integrity_check: {check}"), check == "ok");
    Ok(conn)
}

// ---------- 场景 ----------

/// 读延迟与内存：先测无重算的基线，再在连续重算 + 写入期间测同样的读负载。
fn read(o: &Opts) -> Res<()> {
    let dir = Dir::new("read")?;
    let mut gate = Gate::default();
    seed(&dir, SOURCES)?;
    let phase = o.secs.unwrap_or(20);
    let writes = uploads((phase * 4) as usize, 40, 0, 18, 1);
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
    gate.p99("304 baseline", p99);
    gate.p99("304 during recompute", p99_busy);
    gate.check(format!("304 p99 ratio {:.2}x <= {MAX_P99_RATIO}x", p99_busy / p99), p99_busy / p99 <= MAX_P99_RATIO);
    percentiles("recompute job", &mut s.job_ms("recompute"));
    stop.store(true, Relaxed);
    s.memory(o, &mut gate, &rss.join().map_err(|_| "sampler")?)?;
    println!("reads: {}", base.len() + busy.len());
    s.stop()?;
    gate.finish()
}

/// 开放到达写入，期间照常重算并有读者。默认 20 批/秒 × 60 秒；M1 验收用 --secs 600（12,000 批，480,000 行）。
fn write(o: &Opts) -> Res<()> {
    let dir = Dir::new("write")?;
    let mut gate = Gate::default();
    let (rate, secs) = (o.rate.unwrap_or(20), o.secs.unwrap_or(60));
    if rate == 0 || rate * secs * 40 > u64::from(source_score::limit::GLOBAL_ROWS) {
        return Err("rate x secs x 40 rows must be positive and within the 500,000 rows/day limit".into());
    }
    seed(&dir, SOURCES)?;
    let t = Instant::now();
    let ups = uploads((rate * secs) as usize, 40, 0, 18, 2);
    println!("pow: {} batches at 18 bits solved in {:.1} s", ups.len(), t.elapsed().as_secs_f64());
    let interval = (secs / 10).max(5).to_string();
    let s = start(o, &dir, &["--recompute-delay-secs", "5", "--recompute-interval-secs", &interval])?;
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let reader = watch_304(s.addr, Duration::from_millis(10), 10, stop.clone());
    let begin = Instant::now();
    let (sent, capped, peak) = open_loop(s.addr, &ups, rate, Limits::default())?;
    let took = begin.elapsed().as_secs_f64();
    stop.store(true, Relaxed);
    let reads = reader.join().map_err(|_| "reader")??;
    let ok: Vec<&Upload> = sent.iter().filter(|d| d.outcome == Ok(202)).map(|d| &ups[d.index]).collect();
    println!(
        "open loop: planned={} sent={} in {took:.1} s = {:.1} batches/s, {:.0} rows/s; outcomes={:?}; peak in flight={peak}, client cap hit={capped}",
        ups.len(), sent.len(), sent.len() as f64 / took, sent.len() as f64 * 40.0 / took, tally(&sent)
    );
    percentiles("send lag", &mut sent.iter().map(|d| d.lag_ms).collect::<Vec<_>>());
    percentiles("write latency (from schedule)", &mut sent.iter().map(|d| d.ms).collect::<Vec<_>>());
    let windows: Vec<_> = s.jobs.lock().unwrap().iter().filter(|j| j.0 == "recompute").map(|j| (j.1, j.2)).collect();
    percentiles("recompute job", &mut s.job_ms("recompute"));
    s.print_steps();
    let all = percentiles("304", &mut reads.iter().map(|r| r.1).collect::<Vec<_>>());
    let during = |t: Instant| windows.iter().any(|w| t >= w.0 && t <= w.1);
    let busy = percentiles("304 during recompute", &mut reads.iter().filter(|r| during(r.0)).map(|r| r.1).collect::<Vec<_>>());
    gate.check(format!("all {} planned batches accepted: {}", ups.len(), ok.len()), ok.len() == ups.len());
    gate.check(format!("client never throttled the arrival rate (cap hit {capped} times)"), capped == 0);
    gate.p99("304", all);
    gate.p99("304 during recompute", busy);
    s.memory(o, &mut gate, &rss.join().map_err(|_| "sampler")?)?;
    gate.check("no background job failed", s.failed.lock().unwrap().is_empty());
    s.stop()?;
    verify(&mut gate, &dir, &ok)?;
    gate.finish()
}

/// 128 连接不间断提交，打满队列；同一批被 503 后重试，直到时间用完。
fn flood(o: &Opts) -> Res<()> {
    let dir = Dir::new("flood")?;
    let mut gate = Gate::default();
    seed(&dir, SOURCES)?;
    let secs = o.secs.unwrap_or(30);
    let ups = uploads(12_000, 40, 0, 8, 3); // 48 万行，低于全站每日 50 万行
    let s = start(o, &dir, &["--pow-bits", "8", "--recompute-delay-secs", "3", "--recompute-interval-secs", "5"])?;
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let next = AtomicUsize::new(0);
    let accepted = Mutex::new(Vec::new());
    let codes = Mutex::new(HashMap::<u16, usize>::new());
    let begin = Instant::now();
    let until = begin + Duration::from_secs(secs);
    let last_accept = Mutex::new(begin);
    // 每个 IP 只用 30 次并各占一个 /24，避开按 IP 的限流，压力才能落到队列上
    let tries = AtomicU32::new(0);
    thread::scope(|sc| {
        for _ in 0..128 {
            sc.spawn(|| {
                let mut c = Client::connect(s.addr).unwrap();
                while let Some((i, u)) = Some(next.fetch_add(1, Relaxed)).and_then(|i| Some((i, ups.get(i)?))) {
                    loop {
                        if Instant::now() >= until {
                            return;
                        }
                        let n = tries.fetch_add(1, Relaxed) / 30;
                        let ip = format!("{}.{}.{}.1", 11 + (n >> 16), n >> 8 & 255, n & 255);
                        let status = post_from(&mut c, u, &ip).unwrap();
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
    let codes = codes.into_inner().unwrap();
    println!("flood: accepted={} of {} in {:.1} s = {:.0} batches/s; status counts={codes:?}", ok.len(), ups.len(), took, ok.len() as f64 / took);
    percentiles("recompute job", &mut s.job_ms("recompute"));
    stop.store(true, Relaxed);
    gate.check("queue overflow answered with 503 only", codes.contains_key(&503) && codes.keys().all(|c| matches!(c, 202 | 503)));
    s.memory(o, &mut gate, &rss.join().map_err(|_| "sampler")?)?;
    s.stop()?;
    verify(&mut gate, &dir, &ok)?;
    gate.finish()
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

/// 备份目录里的文件是否含有任一伪名的原始字节。同时返回是否见到临时文件。
fn backups_leak(dir: &Dir, ups: &[&Upload]) -> Res<(bool, bool)> {
    let path = dir.0.join("backups");
    let (mut leak, mut staging) = (false, false);
    if !path.exists() {
        return Ok((false, false));
    }
    let rids: std::collections::HashSet<Vec<u8>> = ups
        .iter()
        .map(|u| (0..32).step_by(2).map(|i| u8::from_str_radix(&u.rid[i..i + 2], 16).unwrap()).collect())
        .collect();
    for f in std::fs::read_dir(path)? {
        let f = f?;
        staging |= f.file_name().to_string_lossy().contains("staging");
        leak |= std::fs::read(f.path())?.windows(16).any(|w| rids.contains(w));
    }
    Ok((leak, staging))
}

/// 写入、重算与备份过程中 kill -9，反复 6 轮；奇数轮专门在备份导出中途杀。
fn crash(o: &Opts) -> Res<()> {
    let dir = Dir::new("crash")?;
    let mut gate = Gate::default();
    seed(&dir, SOURCES)?;
    let ups = uploads(3_000, 40, 0, 18, 4);
    let mut staging_seen = 0;
    let next = AtomicUsize::new(0);
    let accepted = Mutex::new(Vec::new());
    for round in 1..=6u64 {
        Connection::open(dir.db())?.execute("DELETE FROM job_state WHERE name = 'backup'", [])?;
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
            if round % 2 == 1 {
                let end = Instant::now() + Duration::from_secs(60);
                // 备份先补算待聚合的日子再导出，因此等临时文件出现，而不是任务开始
                while !dir.0.join("backups/clean.staging").exists() && Instant::now() < end {
                    thread::sleep(Duration::from_millis(1));
                }
                thread::sleep(Duration::from_millis(round * 60));
            } else {
                thread::sleep(Duration::from_millis(1_300 + round * 137));
            }
            let _ = Command::new("kill").args(["-9", &s.child.id().to_string()]).status();
        });
        let status = s.child.wait()?;
        // 在副本上检查，不影响真实恢复路径
        let copy = dir.0.join(format!("copy{round}"));
        copy_db(&dir, &copy)?;
        let wal = std::fs::metadata(dir.0.join("score.db-wal")).map_or(0, |m| m.len());
        let check = integrity(&Connection::open(copy.join("score.db"))?)?;
        std::fs::remove_dir_all(&copy)?;
        let everyone: Vec<&Upload> = ups.iter().collect();
        let (leak, staging) = backups_leak(&dir, &everyone)?;
        staging_seen += usize::from(staging);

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
        let (after, lost) = (integrity(&conn)?, missing(&conn, &all)?);
        println!(
            "round {round}: {status}, wal={:.1} MiB, accepted this round={}, backup staging left={staging}, integrity(copy)={check}, listening after {:.0} ms, first 200 after {:.0} ms with {n} sources, integrity(after restart)={after}, lost={lost}/{}",
            wal as f64 / 1048576.0, acc.len() - before, ready.as_secs_f64() * 1e3, first.as_secs_f64() * 1e3, all.len()
        );
        gate.check(format!("round {round}: database intact, nothing lost"), check == "ok" && after == "ok" && lost == 0 && !all.is_empty());
        gate.check(format!("round {round}: snapshot served right after restart"), n > 0 && r.status == 200);
        let (_, left) = backups_leak(&dir, &[])?;
        gate.check(format!("round {round}: no pseudonym in backup files, staging removed on restart"), !leak && !left);
    }
    gate.check(format!("killed mid-backup at least once ({staging_seen} rounds left staging files)"), staging_seen > 0);
    gate.finish()
}

/// 高基数来源 + 周备份 + 从备份恢复后重算。
fn capacity(o: &Opts) -> Res<()> {
    const FRESH: usize = 4;
    let dir = Dir::new("capacity")?;
    let mut gate = Gate::default();
    seed(&dir, 9_900)?;
    // 全部视为曾经达标，否则启动清理会先删掉一批，字典就不再接近满额
    Connection::open(dir.db())?
        .execute_batch("UPDATE source SET qualified = 1; DELETE FROM job_state WHERE name = 'backup';")?;
    let secs = o.secs.unwrap_or(40);
    let rate = o.rate.unwrap_or(20);
    // 每批 40 行，其中 4 行是从未见过的来源名
    let ups = uploads((rate * secs) as usize, 40, FRESH, 18, 5);
    let s = start(o, &dir, &["--recompute-delay-secs", "3", "--recompute-interval-secs", "10"])?;
    let stop = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(stop.clone());
    let reader = watch_304(s.addr, Duration::from_millis(10), 10, stop.clone());
    let (sent, capped, peak) = open_loop(s.addr, &ups, rate, Limits::default())?;
    s.wait_job("backup", 1)?;
    stop.store(true, Relaxed);
    let reads = reader.join().map_err(|_| "reader")??;
    let ok: Vec<&Upload> = sent.iter().filter(|d| d.outcome == Ok(202)).map(|d| &ups[d.index]).collect();
    println!("open loop: sent={} outcomes={:?}; peak in flight={peak}, client cap hit={capped}", sent.len(), tally(&sent));
    percentiles("write latency (from schedule)", &mut sent.iter().map(|d| d.ms).collect::<Vec<_>>());
    percentiles("recompute job", &mut s.job_ms("recompute"));
    percentiles("backup job", &mut s.job_ms("backup"));
    s.print_steps();
    gate.p99("304 with recompute and backup", percentiles("304", &mut reads.iter().map(|r| r.1).collect::<Vec<_>>()));
    gate.check(format!("all {} batches accepted: {}", ups.len(), ok.len()), ok.len() == ups.len());
    s.memory(o, &mut gate, &rss.join().map_err(|_| "sampler")?)?;
    gate.check("no background job failed", s.failed.lock().unwrap().is_empty());
    s.stop()?;

    let conn = verify(&mut gate, &dir, &ok)?;
    let one = |c: &Connection, sql: &str| c.query_row(sql, [], |r| r.get::<_, i64>(0));
    let sources = one(&conn, "SELECT count(*) FROM source")?;
    let created = one(&conn, "SELECT coalesce(sum(count), 0) FROM ingest_stat_daily WHERE reason = 'source_created'")?;
    let dropped = one(&conn, "SELECT coalesce(sum(count), 0) FROM ingest_stat_daily WHERE reason = 'dropped_budget'")?;
    let kept = one(&conn, "SELECT count(*) FROM source WHERE name LIKE 'FRESH~_%' ESCAPE '~'")?;
    let budget = db::Budget::default();
    println!("dictionary: sources={sources} created={created} fresh kept={kept} dropped={dropped} (offered {} fresh names)", ups.len() * FRESH);
    gate.check(
        format!("dictionary within {} total and {} new per day", budget.total, budget.per_day),
        sources <= budget.total && created <= budget.per_day && kept + dropped == (ok.len() * FRESH) as i64,
    );
    drop(conn);

    // 从备份恢复到全新目录，跑两次重算
    let (leak, staging) = backups_leak(&dir, &ok)?;
    let saved = std::fs::read_dir(dir.0.join("backups"))?.next().ok_or("no backup")??.path();
    let backup = Connection::open(&saved)?;
    let raw = one(&backup, "SELECT (SELECT count(*) FROM probe_raw) + (SELECT count(*) FROM report_day)")?;
    println!("backup: {:.1} MiB, raw rows={raw}", std::fs::metadata(&saved)?.len() as f64 / 1048576.0);
    gate.check("backup has no pseudonym and no staging leftovers", !leak && !staging && raw == 0);
    let restored = Dir::new("restored")?;
    std::fs::copy(&saved, restored.db())?;
    let s = start(o, &restored, &["--recompute-delay-secs", "1", "--recompute-interval-secs", "1"])?;
    let published = |s: &Server, ip: &str| -> Res<usize> {
        let r = Client::connect(s.addr)?.send("GET", "/v1/sources/scores", &[("X-Forwarded-For", ip)], b"")?;
        Ok(serde_json::from_slice::<Value>(&r.body)?["sources"].as_array().map_or(0, Vec::len))
    };
    let before = published(&s, "192.0.2.1")?;
    s.wait_job("recompute", 2)?;
    let after = published(&s, "192.0.2.2")?;
    s.stop()?;
    let conn = db::open(&restored.db())?;
    conn.execute("ATTACH ? AS saved", [saved.to_str().ok_or("path")?])?;
    let changed = one(&conn, "SELECT (SELECT count(*) FROM (SELECT * FROM saved.source_probe_daily EXCEPT SELECT * FROM main.source_probe_daily))
                                   + (SELECT count(*) FROM (SELECT * FROM main.source_probe_daily EXCEPT SELECT * FROM saved.source_probe_daily))")?;
    let rows = one(&conn, "SELECT count(*) FROM main.source_probe_daily")?;
    println!("restored: sources published before={before} after={after}, daily rows={rows}, changed rows={changed}");
    gate.check("restore then two recomputes keep every daily aggregate", changed == 0 && rows > 0);
    gate.check("restored snapshot still published", before > 0 && after == before);
    gate.finish()
}

/// 畸形上传洪峰下的 304 延迟与内存。
fn abuse(o: &Opts) -> Res<()> {
    let dir = Dir::new("abuse")?;
    let mut gate = Gate::default();
    seed(&dir, SOURCES)?;
    let secs = Duration::from_secs(o.secs.unwrap_or(15));
    let s = start(o, &dir, &["--recompute-delay-secs", "3600"])?;
    let addr = s.addr;
    let done = Arc::new(AtomicBool::new(false));
    let rss = s.sample_rss(done.clone());
    thread::sleep(Duration::from_secs(1));
    let measure = |label: &str, attack: Option<bool>| -> Res<(f64, BTreeMap<u16, u64>)> {
        let stop = Arc::new(AtomicBool::new(false));
        let ips = Arc::new(AtomicU32::new(0));
        let attackers: Vec<_> = attack.into_iter().flat_map(|rotate| (0..64u32).map(move |k| (k, rotate))).map(|(k, rotate)| {
            let (stop, ips) = (stop.clone(), ips.clone());
            thread::spawn(move || {
                let bodies = [
                    "[".repeat(65_536),
                    format!("{{\"probes\":[{}0]}}", "0,".repeat(32_000)),
                    format!("{{\"x\":{}", "{\"a\":".repeat(13_000)),
                    format!("{{\"v\":1,\"probes\":[{}{{}}]}}", "{},".repeat(21_000)),
                ];
                let mut seen = BTreeMap::<u16, u64>::new();
                let mut conn = None;
                for i in 0.. {
                    if stop.load(Relaxed) {
                        break;
                    }
                    let n = if rotate { ips.fetch_add(1, Relaxed) / 60 } else { k };
                    let ip = format!("{}.{}.{}.1", 60 + (n >> 16), n >> 8 & 255, n & 255);
                    let mut c = match conn.take() {
                        Some(c) => c,
                        None => match Client::connect(addr) { Ok(c) => c, Err(_) => continue },
                    };
                    // 服务端可能不读正文就回绝并断开，记为 0
                    let r = c.send("POST", "/v1/sources/probes", &[("X-Forwarded-For", &ip)], bodies[i % 4].as_bytes());
                    *seen.entry(r.as_ref().map_or(0, |r| r.status)).or_default() += 1;
                    if r.is_ok_and(|r| r.header("connection") != Some("close")) {
                        conn = Some(c);
                    }
                }
                seen
            })
        }).collect();
        let readers: Vec<_> = (0..4).map(|k| watch_304(addr, Duration::from_millis(4), 20 + k, stop.clone())).collect();
        thread::sleep(secs);
        stop.store(true, Relaxed);
        let mut ms = Vec::new();
        for r in readers {
            ms.extend(r.join().map_err(|_| "reader")??.into_iter().map(|r| r.1));
        }
        let mut seen = BTreeMap::new();
        for a in attackers {
            for (k, n) in a.join().map_err(|_| "attacker")? {
                *seen.entry(k).or_default() += n;
            }
        }
        println!("-- {label}: attack responses={seen:?}");
        Ok((percentiles("304", &mut ms), seen))
    };
    let (base, _) = measure("无攻击", None)?;
    let (few, seen) = measure("64 连接、64 个 IP 不间断发 64 KiB 畸形正文", Some(false))?;
    gate.p99("304 baseline", base);
    gate.p99("304 under garbage flood from 64 IPs", few);
    gate.check("garbage only got 400/422/429/503", seen.keys().all(|c| matches!(c, 0 | 400 | 422 | 429 | 503)));
    let (many, _) = measure("同上，但每 60 次换一个 IP（分布式）", Some(true))?;
    gate.p99("304 under distributed garbage flood", many);
    done.store(true, Relaxed);
    s.memory(o, &mut gate, &rss.join().map_err(|_| "sampler")?)?;
    s.stop()?;
    gate.finish()
}

fn main() -> Res<()> {
    const USAGE: &str =
        "usage: bench <read|write|flood|crash|capacity|abuse> [--server PATH] [--cpu N] [--secs N] [--rate N] [--cgroup]";
    let mut args = std::env::args().skip(1);
    let scenario = args.next().unwrap_or_default();
    let server = std::env::current_exe()?.with_file_name("source-score");
    let mut o = Opts { server, cpu: None, secs: None, rate: None, cgroup: false };
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or("missing value");
        match a.as_str() {
            "--server" => o.server = value()?.into(),
            "--cpu" => o.cpu = Some(value()?),
            "--secs" => o.secs = Some(value()?.parse()?),
            "--rate" => o.rate = Some(value()?.parse()?),
            "--cgroup" => o.cgroup = true,
            _ => return Err(format!("unknown argument {a}\n{USAGE}").into()),
        }
    }
    println!("== {scenario}{} ==", if o.cgroup { " (cgroup 48M/96M, no swap)" } else { "" });
    match scenario.as_str() {
        "read" => read(&o),
        "write" => write(&o),
        "flood" => flood(&o),
        "crash" => crash(&o),
        "capacity" => capacity(&o),
        "abuse" => abuse(&o),
        _ => Err(USAGE.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 服务端只收不答时，发压器并发必然触顶。它必须按时结束，并把每一批都记为失败，而不是永远等名额。
    #[test]
    fn open_loop_never_hangs_at_the_concurrency_cap() {
        let run = |limits: Limits| {
            let (tx, rx) = std::sync::mpsc::channel();
            thread::spawn(move || {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                thread::spawn(move || listener.incoming().collect::<Vec<_>>()); // 接下连接但从不答复
                let ups = uploads(60, 1, 0, 0, 1);
                let r = open_loop(addr, &ups, 200, limits).map_err(|e| e.to_string());
                let _ = tx.send(r);
            });
            rx.recv_timeout(Duration::from_secs(20)).expect("发压器挂死").unwrap()
        };
        // 名额在请求超时后释放，后面的批次还能发出
        let (sent, capped, peak) =
            run(Limits { concurrent: 4, request: Duration::from_millis(100), drain: Duration::from_secs(10) });
        let seen = tally(&sent);
        assert_eq!((sent.len(), peak), (60, 4), "{seen:?}");
        assert_eq!(seen["client cap"], capped);
        assert!(capped > 0 && seen["timeout"] > 4 && seen["timeout"] + capped == 60, "{seen:?}");
        // 请求迟迟不超时：由场景截止时刻收尾
        let (sent, capped, _) =
            run(Limits { concurrent: 4, request: Duration::from_secs(600), drain: Duration::from_millis(200) });
        let seen = tally(&sent);
        assert_eq!((capped, seen["client cap"], seen["scenario deadline"]), (56, 56, 4), "{seen:?}");
    }
}
