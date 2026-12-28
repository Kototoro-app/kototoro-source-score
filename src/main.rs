//! 配置、启动顺序、任务调度与优雅退出。
use arc_swap::ArcSwap;
use source_score::db::{self, Budget, Cmd, Worker};
use source_score::http::{router, App, Limited, MAX_CONNECTIONS};
use source_score::limit::Limiter;
use source_score::{now, pow, BoxError, Signals};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{mpsc, watch};
use tokio::time::{timeout_at, Instant};

const USAGE: &str = "usage: source-score --db PATH [--listen 127.0.0.1:8787] [--backup-dir DIR]
  [--pow-bits 18] [--recompute-delay-secs 30] [--recompute-interval-secs 3600]
  [--max-sources 10000] [--max-new-sources-per-day 500]";
const SHUTDOWN: Duration = Duration::from_secs(10);
/// 每日清理时刻：UTC 00:20
const PURGE_AT: i64 = 20 * 60;
/// 定时器的最长睡眠，决定时钟跳变与清理补偿的反应速度
const TICK: Duration = Duration::from_secs(5);
/// 清理（逻辑删除或 WAL 截断）失败后的重试间隔：从 5 秒起倍增，最长 5 分钟
const RETRY_MIN: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(300);

struct Config {
    listen: SocketAddr,
    db: PathBuf,
    backup_dir: PathBuf,
    pow_bits: u32,
    delay: Duration,
    interval: Duration,
    budget: Budget,
}

fn config() -> Result<Config, BoxError> {
    let (mut listen, mut db, mut backup) = ("127.0.0.1:8787".to_owned(), None, None);
    let (mut pow_bits, mut delay, mut interval) = (18, 30, 3600);
    let mut budget = Budget::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or(format!("{flag} needs a value\n{USAGE}"));
        match flag.as_str() {
            "--listen" => listen = value()?,
            "--db" => db = Some(PathBuf::from(value()?)),
            "--backup-dir" => backup = Some(PathBuf::from(value()?)),
            "--pow-bits" => pow_bits = value()?.parse()?,
            "--recompute-delay-secs" => delay = value()?.parse()?,
            "--recompute-interval-secs" => interval = value()?.parse()?,
            "--max-sources" => budget.total = value()?.parse()?,
            "--max-new-sources-per-day" => budget.per_day = value()?.parse()?,
            _ => return Err(format!("unknown argument {flag}\n{USAGE}").into()),
        }
    }
    let listen: SocketAddr = listen.parse()?;
    // 只信任回环来的 X-Forwarded-For，因此绝不允许监听其他地址
    if !listen.ip().is_loopback() {
        return Err("--listen must be a loopback address".into());
    }
    if pow_bits > pow::MAX_BITS {
        return Err(format!("--pow-bits must be 0..={}", pow::MAX_BITS).into());
    }
    if interval == 0 {
        return Err("--recompute-interval-secs must be positive".into());
    }
    if !(1..=Budget::MAX_TOTAL).contains(&budget.total) || budget.per_day < 0 {
        return Err(format!("--max-sources must be 1..={}, per-day budget must not be negative", Budget::MAX_TOTAL).into());
    }
    let db = db.ok_or(USAGE)?;
    let backup_dir = backup.unwrap_or_else(|| db.with_file_name("backups"));
    Ok(Config {
        listen,
        db,
        backup_dir,
        pow_bits,
        delay: Duration::from_secs(delay),
        interval: Duration::from_secs(interval),
        budget,
    })
}

/// 聚合按单调时钟，清理按 UTC 日历。每次最多睡 `TICK`，时钟跳变后能自行恢复。
async fn schedule(
    tx: mpsc::Sender<Cmd>,
    queued: Arc<AtomicBool>,
    signals: Arc<Signals>,
    delay: Duration,
    interval: Duration,
) -> Result<(), mpsc::error::SendError<Cmd>> {
    let next_purge_after = |t: i64| (t - PURGE_AT).div_euclid(86_400) * 86_400 + 86_400 + PURGE_AT;
    let mut recompute_at = Instant::now() + delay;
    let mut purge_at = next_purge_after(now());
    let mut first = true;
    let mut retry: Option<(Instant, Duration)> = None;
    tx.send(Cmd::Purge).await?;
    loop {
        let wait = recompute_at.saturating_duration_since(Instant::now());
        tokio::time::sleep(wait.min(TICK)).await;
        if Instant::now() >= recompute_at {
            recompute_at = Instant::now() + interval;
            if !queued.swap(true, Ordering::Relaxed) {
                tx.send(Cmd::Recompute).await?;
            }
            // 每周备份平时跟在清理之后；若停机错过了那个时刻，启动后补上（未满一周会自动跳过）
            if std::mem::take(&mut first) {
                tx.send(Cmd::Backup).await?;
            }
        }
        let t = now();
        if t >= purge_at {
            purge_at = next_purge_after(t);
            tx.send(Cmd::Purge).await?;
            tx.send(Cmd::Backup).await?;
        }
        // 行没删掉，或已删但 WAL 没截断：退避重试，直到磁盘上确实没有残留
        let logical = signals.purge_logical_pending.load(Ordering::Relaxed);
        if !logical && !signals.purge_physical_pending.load(Ordering::Relaxed) {
            retry = None;
        } else {
            let (at, gap) = *retry.get_or_insert((Instant::now() + RETRY_MIN, RETRY_MIN));
            if Instant::now() >= at {
                let gap = (gap * 2).min(RETRY_MAX);
                retry = Some((Instant::now() + gap, gap));
                match logical {
                    true => eprintln!("ALERT purge: expired rows not deleted, retrying full purge"),
                    false => eprintln!("ALERT purge: expired rows may remain in WAL, retrying truncation"),
                }
                tx.send(Cmd::PurgeRetry).await?;
            }
        }
    }
}

/// UTC 换日时主动换盐清表。独立于写队列，队列再拥塞也不会推迟。
async fn rotate_salt(app: Arc<App>) {
    loop {
        let left = 86_400 - now().rem_euclid(86_400);
        tokio::time::sleep(Duration::from_secs(left as u64).min(TICK)).await;
        app.roll_day(now());
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), BoxError> {
    let cfg = config()?;
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;

    let conn = db::open(&cfg.db)?;
    let (snapshots, broken) = db::load_snapshots(&conn, now())?;
    let live = Arc::new(ArcSwap::from_pointee(snapshots));
    let queued = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel(db::QUEUE);
    let limiter = Limiter::new(now()).ok_or("random source unavailable")?;
    let app = Arc::new(App::new(tx.clone(), live.clone(), limiter, cfg.pow_bits));
    let signals = app.signals.clone();
    // 上次没做完的清理从第一个 /healthz 起就可见，直到启动清理或其重试成功
    db::restore_purge_state(&conn, now(), &signals)?;
    let worker = Worker {
        conn,
        live,
        stats: app.stats.clone(),
        backup_dir: cfg.backup_dir,
        recompute_queued: queued.clone(),
        budget: cfg.budget,
        signals: signals.clone(),
    };
    // 写线程正常结束或 panic 时 db_alive 都会被丢弃，主循环据此感知
    let (db_alive, mut db_done) = watch::channel(());
    let db_thread = std::thread::Builder::new().name("db".into()).spawn(move || {
        let _alive = db_alive;
        worker.run(rx)
    })?;

    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    eprintln!("listening on {}", listener.local_addr()?);

    let (stop, mut stopped) = watch::channel(false);
    let mut server = tokio::spawn(
        axum::serve(Limited::new(listener, MAX_CONNECTIONS), router(app.clone()))
            .with_graceful_shutdown(async move {
                let _ = stopped.wait_for(|s| *s).await;
            })
            .into_future(),
    );
    // 有快照损坏时不等，立即重算
    let delay = if broken > 0 { Duration::ZERO } else { cfg.delay };
    let timer = tokio::spawn(schedule(tx.clone(), queued, signals.clone(), delay, cfg.interval));
    tokio::spawn(rotate_salt(app));

    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
        // 交给 systemd 重启；快照可立即恢复
        _ = db_done.changed() => return Err("database thread stopped".into()),
        _ = &mut server => return Err("http server stopped".into()),
    }

    eprintln!("shutdown: draining");
    let deadline = Instant::now() + SHUTDOWN;
    // 先关准入：此后新写入一律 503，正在跑的后台任务也会尽快中止，把写线程让给已接纳的写入
    signals.stopping.store(true, Ordering::Relaxed);
    timer.abort();
    let _ = stop.send(true);
    // 停止接受连接并等在途请求；为写线程留出一半时间
    if timeout_at(deadline - SHUTDOWN / 2, &mut server).await.is_err() {
        eprintln!("shutdown: some connections did not finish in time");
    }
    // 队列先进先出，Shutdown 之前入队的写入都会先提交
    timeout_at(deadline, tx.send(Cmd::Shutdown))
        .await
        .map_err(|_| "shutdown timed out: queue still full")?
        .map_err(|_| "database thread stopped before shutdown")?;
    // 发送端随写线程结束而丢弃，changed() 因此返回；此时 join 不会再阻塞
    timeout_at(deadline, db_done.changed()).await.map_err(|_| "shutdown timed out: database thread busy").map(drop)?;
    match db_thread.join() {
        Err(_) => return Err("database thread panicked".into()),
        // 数据已提交，只是 WAL 没截断；下次启动会再清理
        Ok(Err(e)) => eprintln!("ALERT shutdown: {e}"),
        Ok(Ok(())) => {}
    }
    eprintln!("shutdown: complete");
    Ok(())
}
