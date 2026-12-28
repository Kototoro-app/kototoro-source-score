//! 配置、启动顺序、任务调度与优雅退出。
use arc_swap::ArcSwap;
use source_score::db::{self, Cmd, Worker};
use source_score::http::{router, App, Stats, MAX_BODIES};
use source_score::limit::Limiter;
use source_score::{now, pow, BoxError};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::time::{timeout_at, Instant};

const USAGE: &str = "usage: source-score --db PATH [--listen 127.0.0.1:8787] [--backup-dir DIR]
  [--pow-bits 18] [--recompute-delay-secs 30] [--recompute-interval-secs 3600]";
const SHUTDOWN: Duration = Duration::from_secs(10);
/// 每日清理时刻：UTC 00:20
const PURGE_AT: i64 = 20 * 60;

struct Config {
    listen: SocketAddr,
    db: PathBuf,
    backup_dir: PathBuf,
    pow_bits: u32,
    delay: Duration,
    interval: Duration,
}

fn config() -> Result<Config, BoxError> {
    let (mut listen, mut db, mut backup) = ("127.0.0.1:8787".to_owned(), None, None);
    let (mut pow_bits, mut delay, mut interval) = (18, 30, 3600);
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
    let db = db.ok_or(USAGE)?;
    let backup_dir = backup.unwrap_or_else(|| db.with_file_name("backups"));
    Ok(Config {
        listen,
        db,
        backup_dir,
        pow_bits,
        delay: Duration::from_secs(delay),
        interval: Duration::from_secs(interval),
    })
}

/// 聚合按单调时钟，清理按 UTC 日历。每次最多睡 30 秒，时钟跳变后能自行恢复。
async fn schedule(tx: mpsc::Sender<Cmd>, queued: Arc<AtomicBool>, delay: Duration, interval: Duration) {
    let next_purge_after = |t: i64| (t - PURGE_AT).div_euclid(86_400) * 86_400 + 86_400 + PURGE_AT;
    let mut recompute_at = Instant::now() + delay;
    let mut purge_at = next_purge_after(now());
    if tx.send(Cmd::Purge).await.is_err() {
        return;
    }
    loop {
        let wait = recompute_at.saturating_duration_since(Instant::now());
        tokio::time::sleep(wait.min(Duration::from_secs(30))).await;
        if Instant::now() >= recompute_at {
            recompute_at = Instant::now() + interval;
            if !queued.swap(true, Ordering::Relaxed) && tx.send(Cmd::Recompute).await.is_err() {
                return;
            }
        }
        let t = now();
        if t >= purge_at {
            purge_at = next_purge_after(t);
            if tx.send(Cmd::Purge).await.is_err() || tx.send(Cmd::Backup).await.is_err() {
                return;
            }
        }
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
    let live = Arc::new(ArcSwap::from_pointee(db::load_snapshots(&conn, now())?));
    let stats = Arc::new(Stats::default());
    let queued = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel(db::QUEUE);
    let worker = Worker {
        conn,
        live: live.clone(),
        stats: stats.clone(),
        backup_dir: cfg.backup_dir,
        recompute_queued: queued.clone(),
    };
    // 写线程正常结束或 panic 时 db_alive 都会被丢弃，主循环据此感知
    let (db_alive, mut db_done) = watch::channel(());
    std::thread::Builder::new().name("db".into()).spawn(move || {
        let _alive = db_alive;
        worker.run(rx);
    })?;

    let app = Arc::new(App {
        tx: tx.clone(),
        live,
        limiter: Mutex::new(Limiter::new(now())?),
        stats,
        bodies: Semaphore::new(MAX_BODIES),
        pow_bits: cfg.pow_bits,
    });
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    eprintln!("listening on {}", listener.local_addr()?);

    let (stop, mut stopped) = watch::channel(false);
    let mut server = tokio::spawn(
        axum::serve(listener, router(app))
            .with_graceful_shutdown(async move {
                let _ = stopped.wait_for(|s| *s).await;
            })
            .into_future(),
    );
    let timer = tokio::spawn(schedule(tx.clone(), queued, cfg.delay, cfg.interval));

    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
        // 交给 systemd 重启；快照可立即恢复
        _ = db_done.changed() => return Err("database thread stopped".into()),
        _ = &mut server => return Err("http server stopped".into()),
    }

    eprintln!("shutdown: draining");
    let deadline = Instant::now() + SHUTDOWN;
    timer.abort();
    let _ = stop.send(true);
    // 停止接受连接并等在途请求；为写线程留出一半时间
    let _ = timeout_at(deadline - SHUTDOWN / 2, &mut server).await;
    let sent = timeout_at(deadline, tx.send(Cmd::Shutdown)).await;
    let done = timeout_at(deadline, db_done.changed()).await;
    if sent.is_err() || done.is_err() {
        return Err("shutdown timed out".into());
    }
    eprintln!("shutdown: complete");
    Ok(())
}
