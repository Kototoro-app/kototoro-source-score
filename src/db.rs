//! 唯一的 SQLite 连接与写线程、迁移、聚合、清理、备份（设计稿 3.1–3.3、3.5）。
//! 日志只含任务名、耗时与错误类别，绝不含 IP、rid 或请求内容。
use crate::http::Stats;
use crate::model::{day_of, format_day, Accepted, Batch, UPLOAD_DAYS, WITHDRAW_DAYS};
use crate::score::{passes_gate, Builder, DailyRow, SourceMeta, WINDOW_DAYS};
use crate::snapshot::{render, restore, Encoded, Snapshots};
use crate::BoxError;
use arc_swap::ArcSwap;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::{params, Batch as SqlBatch, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

pub const QUEUE: usize = 64;
pub const MAX_WRITES: i64 = 4;
pub const KEEP_BACKUPS: usize = 4;
/// 原始伪名行最多保留的完整日数，须与 sql/purge.sql 一致。
pub const RAW_DAYS: i64 = 7;
const SCHEMA_VERSION: i64 = 1;
const MIGRATION: &str = include_str!("../migrations/0001.sql");
const ROLLUP: &str = include_str!("../sql/rollup.sql");
const PURGE: &str = include_str!("../sql/purge.sql");

/// `job_state` 中的特殊行：`last_ok_at` 存「需要重算的最早纪元日」，不是时间戳。
const DIRTY: &str = "rollup_dirty_from";

pub enum Cmd {
    Ingest { batch: Batch, reply: oneshot::Sender<Result<Accepted, IngestError>> },
    Recompute,
    Purge,
    Backup,
    Shutdown,
}

#[derive(Debug)]
pub enum IngestError {
    /// 该 (day, rid) 的 4 次写入已用完
    Quota,
    Db(rusqlite::Error),
}

impl From<rusqlite::Error> for IngestError {
    fn from(e: rusqlite::Error) -> Self {
        IngestError::Db(e)
    }
}

pub fn open(path: &Path) -> Result<Connection, BoxError> {
    let conn = Connection::open(path)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    match version {
        0 => conn.execute_batch(MIGRATION)?,
        SCHEMA_VERSION => {}
        v => return Err(format!("unsupported database version {v}").into()),
    }
    // secure_delete 不在设计稿 3.2 内：删除时清零页内容，避免过期 rid 残留在空闲页里
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA mmap_size = 0;
         PRAGMA cache_size = -8192;
         PRAGMA temp_store = FILE;
         PRAGMA busy_timeout = 5000;
         PRAGMA wal_autocheckpoint = 1000;
         PRAGMA journal_size_limit = 16777216;
         PRAGMA secure_delete = ON;",
    )?;
    Ok(conn)
}

fn immediate(conn: &mut Connection) -> rusqlite::Result<Transaction<'_>> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
}

/// 逐条执行脚本，按名字绑定存在的参数。
fn run_script(conn: &Connection, sql: &str, args: &[(&str, i64)]) -> rusqlite::Result<()> {
    let mut batch = SqlBatch::new(conn, sql);
    while let Some(mut stmt) = batch.next()? {
        for (name, value) in args {
            if let Some(i) = stmt.parameter_index(name)? {
                stmt.raw_bind_parameter(i, value)?;
            }
        }
        stmt.raw_execute()?;
    }
    Ok(())
}

pub fn checkpoint(conn: &Connection) -> rusqlite::Result<()> {
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
}

// ---------- 接收 ----------

/// 整批替换 `(day, rid)`。同正文重试直接成功；撤回不占写入次数，也不受次数限制。
pub fn ingest(conn: &mut Connection, b: &Batch, today: i64) -> Result<Accepted, IngestError> {
    let done = Accepted { accepted: b.rows.len() as u32, dropped: b.dropped };
    let tx = immediate(conn)?;
    let prev: Option<(i64, [u8; 32])> = tx
        .prepare_cached("SELECT writes, body_hash FROM report_day WHERE day = ? AND rid = ?")?
        .query_row(params![b.day, b.rid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    match prev {
        Some((_, hash)) if hash == b.body_hash => return Ok(done),
        None if b.withdraw => return Ok(done),
        Some((writes, _)) if !b.withdraw && writes >= MAX_WRITES => return Err(IngestError::Quota),
        _ => {}
    }
    if prev.is_some() {
        tx.prepare_cached("DELETE FROM probe_raw WHERE day = ? AND rid = ?")?
            .execute(params![b.day, b.rid])?;
    }
    for r in &b.rows {
        let id = source_id(&tx, &r.source, r.medium, r.adult, b.day)?;
        tx.prepare_cached("INSERT INTO probe_raw VALUES (?,?,?,?,?,?,?,?,?,?,?)")?.execute(params![
            b.day, b.rid, id, r.op, b.region, r.ok, r.fail, r.empty, r.challenge, r.p50, r.p90
        ])?;
    }
    tx.prepare_cached(
        "INSERT INTO report_day (day, rid, row_count, writes, body_hash) VALUES (?1, ?2, ?3, 1, ?4)
         ON CONFLICT (day, rid) DO UPDATE SET
           row_count = ?3, body_hash = ?4, writes = writes + ?5",
    )?
    .execute(params![b.day, b.rid, b.rows.len() as i64, b.body_hash, i64::from(!b.withdraw)])?;
    // 常规聚合只覆盖前 3 天；撤回，或临近午夜写入最旧一天时，要另外记下
    if b.withdraw || b.day <= today - UPLOAD_DAYS {
        mark_dirty(&tx, b.day)?;
    }
    tx.commit()?;
    Ok(done)
}

fn source_id(tx: &Transaction, name: &str, medium: u8, adult: bool, day: i64) -> rusqlite::Result<i64> {
    let found: Option<(i64, bool)> = tx
        .prepare_cached("SELECT id, adult FROM source WHERE name = ? AND medium = ?")?
        .query_row(params![name, medium], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    match found {
        Some((id, was)) => {
            // 以最近一次上报为准，误标或恶意标记可以被后续上报纠正
            if was != adult {
                tx.prepare_cached("UPDATE source SET adult = ? WHERE id = ?")?.execute(params![adult, id])?;
            }
            Ok(id)
        }
        None => {
            tx.prepare_cached("INSERT INTO source (name, medium, adult, first_day) VALUES (?,?,?,?)")?
                .execute(params![name, medium, adult, day])?;
            Ok(tx.last_insert_rowid())
        }
    }
}

fn mark_dirty(conn: &Connection, day: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO job_state (name, last_ok_at) VALUES (?1, ?2)
         ON CONFLICT (name) DO UPDATE SET last_ok_at = min(last_ok_at, ?2)",
    )?
    .execute(params![DIRTY, day])?;
    Ok(())
}

// ---------- 聚合与评分 ----------

fn job_value(conn: &Connection, name: &str) -> rusqlite::Result<Option<i64>> {
    Ok(conn
        .query_row("SELECT last_ok_at FROM job_state WHERE name = ?", [name], |r| r.get(0))
        .optional()?
        .flatten())
}

fn job_ok(conn: &Connection, name: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO job_state (name, last_ok_at) VALUES (?1, ?2)
         ON CONFLICT (name) DO UPDATE SET last_ok_at = ?2, last_error = NULL",
        params![name, now],
    )?;
    Ok(())
}

/// 重算日聚合：前 3 天至前 1 天，若有更早的脏日则向前扩大。
/// 绝不越过已清理的日期，否则会用空的原始表覆盖掉有效聚合。
pub fn rollup(conn: &mut Connection, now: i64) -> rusqlite::Result<()> {
    let today = day_of(now);
    let dirty = job_value(conn, DIRTY)?;
    // 从未清理过说明原始行都还在，不设下限
    let intact_from = job_value(conn, "purge")?.map_or(0, |t| day_of(t) - RAW_DAYS);
    let from = dirty.unwrap_or(today).min(today - UPLOAD_DAYS).max(intact_from);
    let tx = immediate(conn)?;
    run_script(&tx, ROLLUP, &[(":from", from), (":to", today - 1)])?;
    tx.execute("DELETE FROM job_state WHERE name = ?", [DIRTY])?;
    tx.commit()
}

fn load_scores(conn: &Connection, today: i64) -> rusqlite::Result<crate::score::Scores> {
    // `+source_id` 避开二级索引，走日期范围扫描加落盘排序；逐来源流式处理，
    // 因此海量伪造来源名不会撑大内存。
    let mut stmt = conn.prepare(
        "SELECT source_id, day, region, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms
         FROM source_probe_daily WHERE day BETWEEN ? AND ?
         ORDER BY +source_id, day, region",
    )?;
    let mut meta = conn.prepare("SELECT name, medium, adult FROM source WHERE id = ?")?;
    let mut builder = Builder::default();
    let mut group: Vec<DailyRow> = Vec::new();
    let mut current = None;
    let mut flush = |id: i64, group: &mut Vec<DailyRow>| -> rusqlite::Result<()> {
        if passes_gate(group) {
            let m = meta.query_row([id], |r| {
                Ok(SourceMeta { name: r.get(0)?, medium: r.get(1)?, adult: r.get(2)? })
            })?;
            builder.add_source(m, group, today);
        }
        group.clear();
        Ok(())
    };
    let mut rows = stmt.query(params![today - WINDOW_DAYS, today - 1])?;
    while let Some(r) = rows.next()? {
        let id: i64 = r.get(0)?;
        if let Some(prev) = current.replace(id).filter(|p| *p != id) {
            flush(prev, &mut group)?;
        }
        group.push(DailyRow {
            day: r.get(1)?,
            region: r.get(2)?,
            op: r.get(3)?,
            reporters: r.get(4)?,
            ok: r.get(5)?,
            fail: r.get(6)?,
            empty: r.get(7)?,
            challenge: r.get(8)?,
            p50: r.get(9)?,
        });
    }
    if let Some(id) = current {
        flush(id, &mut group)?;
    }
    Ok(builder.finish())
}

fn save(conn: &Connection, region: usize, e: &Encoded) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO snapshot_meta
         (region, algo, generated_at, source_count, sha256, body_gzip) VALUES (?,?,?,?,?,?)",
        params![region as i64, crate::score::ALGO, e.generated_at, e.source_count as i64, e.hash, &e.gzip[..]],
    )?;
    Ok(())
}

/// 聚合 + 评分 + 生成并落盘 10 份快照。失败时调用方继续用旧快照。
pub fn recompute(conn: &mut Connection, now: i64, live: Option<&Snapshots>) -> Result<Snapshots, BoxError> {
    rollup(conn, now)?;
    let scores = load_scores(conn, day_of(now))?;
    let mut next = Vec::with_capacity(10);
    for g in 0..10 {
        next.push(render(&scores, g, now, live.map(|l| &l.by_region[g]))?);
    }
    let tx = immediate(conn)?;
    for (g, e) in next.iter().enumerate() {
        if live.is_none_or(|l| !Arc::ptr_eq(&l.by_region[g], e)) {
            save(&tx, g, e)?;
        }
    }
    job_ok(&tx, "recompute", now)?;
    tx.commit()?;
    let by_region = next.try_into().map_err(|_| "region count")?;
    Ok(Snapshots { by_region })
}

/// 启动时恢复上次发布的快照；缺失或损坏的地区用空快照（不塞任何种子）。
pub fn load_snapshots(conn: &Connection, now: i64) -> Result<Snapshots, BoxError> {
    let empty = Builder::default().finish();
    let mut out = Vec::with_capacity(10);
    for g in 0..10usize {
        let row = conn
            .query_row(
                "SELECT sha256, generated_at, source_count, body_gzip FROM snapshot_meta WHERE region = ?",
                [g as i64],
                |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? as usize, r.get::<_, Vec<u8>>(3)?)),
            )
            .optional()?;
        let restored = row.and_then(|(hash, at, count, gz)| restore(g, hash, at, count, &gz).ok());
        out.push(match restored {
            Some(e) => e,
            None => {
                let e = render(&empty, g, now, None)?;
                save(conn, g, &e)?;
                e
            }
        });
    }
    Ok(Snapshots { by_region: out.try_into().map_err(|_| "region count")? })
}

// ---------- 清理与备份 ----------

/// 硬清理。有待重算的撤回时先试着聚合一次，但无论成败都会清理。
pub fn purge(conn: &mut Connection, now: i64) -> rusqlite::Result<()> {
    if job_value(conn, DIRTY)?.is_some() {
        if let Err(e) = rollup(conn, now) {
            job_error(conn, "recompute", &e);
        }
    }
    // 外键子表没有 source_id 索引，逐行检查会对每个被删来源全表扫描；
    // 脚本条件已保证被删来源无引用，因此只在此事务内关闭检查。
    conn.execute_batch("PRAGMA foreign_keys = OFF")?;
    let result = (|| {
        let tx = immediate(conn)?;
        run_script(&tx, PURGE, &[(":today", day_of(now))])?;
        job_ok(&tx, "purge", now)?;
        tx.commit()
    })();
    conn.execute_batch("PRAGMA foreign_keys = ON")?;
    result?;
    {
        let mut stmt = conn.prepare("PRAGMA incremental_vacuum(2000)")?;
        let mut rows = stmt.query([])?;
        while rows.next()?.is_some() {}
    }
    // 旧 WAL 帧里还有刚删掉的伪名，截断掉
    checkpoint(conn)
}

fn sql_path(p: &Path) -> Result<&str, BoxError> {
    p.to_str().ok_or_else(|| "backup path is not UTF-8".into())
}

/// 去敏备份：导出到临时库 → 清空伪名表 → 重写到新文件（不留空闲页）→ 改名。
pub fn backup(conn: &Connection, dir: &Path, now: i64) -> Result<PathBuf, BoxError> {
    std::fs::create_dir_all(dir)?;
    clean_staging(dir)?;
    let raw = dir.join("raw.staging");
    let clean = dir.join("clean.staging");
    let result = (|| -> Result<PathBuf, BoxError> {
        conn.execute("VACUUM INTO ?", [sql_path(&raw)?])?;
        let tmp = Connection::open(&raw)?;
        tmp.execute_batch(
            "PRAGMA journal_mode = OFF; PRAGMA cache_size = -2048; PRAGMA temp_store = FILE;
             PRAGMA secure_delete = ON;
             DELETE FROM probe_raw; DELETE FROM report_day;",
        )?;
        tmp.execute("VACUUM INTO ?", [sql_path(&clean)?])?;
        drop(tmp);
        // 发布前再确认一次，绝不让带伪名的文件留成备份
        let check = Connection::open(&clean)?;
        let left: i64 = check.query_row(
            "SELECT (SELECT count(*) FROM probe_raw) + (SELECT count(*) FROM report_day)",
            [],
            |r| r.get(0),
        )?;
        drop(check);
        if left != 0 {
            return Err("backup still contains pseudonymous rows".into());
        }
        std::fs::File::open(&clean)?.sync_all()?;
        let target = dir.join(format!("score-{}.db", format_day(day_of(now))));
        std::fs::rename(&clean, &target)?;
        Ok(target)
    })();
    clean_staging(dir)?;
    let target = result?;
    // 只轮转自己命名的文件；文件名含 ISO 日期，字典序即时间序
    let mut old: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| Some(e.ok()?.path()))
        .filter(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name.strip_prefix("score-")
                .and_then(|n| n.strip_suffix(".db"))
                .is_some_and(|d| crate::model::parse_day(d).is_some())
        })
        .collect();
    old.sort();
    for p in old.iter().rev().skip(KEEP_BACKUPS) {
        std::fs::remove_file(p)?;
    }
    Ok(target)
}

fn clean_staging(dir: &Path) -> std::io::Result<()> {
    for name in ["raw.staging", "clean.staging"] {
        match std::fs::remove_file(dir.join(name)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

// ---------- 写线程 ----------

pub struct Worker {
    pub conn: Connection,
    pub live: Arc<ArcSwap<Snapshots>>,
    pub stats: Arc<Stats>,
    pub backup_dir: PathBuf,
    /// 队列里已有一个重算，避免慢机器上重算命令越积越多
    pub recompute_queued: Arc<AtomicBool>,
}

impl Worker {
    pub fn run(mut self, mut rx: mpsc::Receiver<Cmd>) {
        // 上次异常退出可能留下含伪名的临时导出
        let _ = clean_staging(&self.backup_dir);
        while let Some(cmd) = rx.blocking_recv() {
            let now = crate::now();
            match cmd {
                Cmd::Ingest { batch, reply } => {
                    let _ = reply.send(ingest(&mut self.conn, &batch, day_of(now)));
                }
                Cmd::Recompute => {
                    self.recompute_queued.store(false, Ordering::Relaxed);
                    self.job("recompute", |w| {
                        let live = w.live.load_full();
                        let next = recompute(&mut w.conn, now, Some(&live))?;
                        w.live.store(Arc::new(next));
                        Ok(())
                    });
                    self.flush_stats(now);
                }
                Cmd::Purge => self.job("purge", |w| Ok(purge(&mut w.conn, now)?)),
                Cmd::Backup => {
                    let last = job_value(&self.conn, "backup").ok().flatten().unwrap_or(0);
                    if now - last >= 7 * 86_400 - 3_600 {
                        self.job("backup", |w| {
                            backup(&w.conn, &w.backup_dir, now)?;
                            Ok(job_ok(&w.conn, "backup", now)?)
                        });
                    }
                }
                Cmd::Shutdown => break,
            }
        }
        self.flush_stats(crate::now());
        if checkpoint(&self.conn).is_err() {
            eprintln!("shutdown: checkpoint failed");
        }
    }

    fn job(&mut self, name: &str, f: impl FnOnce(&mut Self) -> Result<(), BoxError>) {
        eprintln!("job {name}: start");
        let t = Instant::now();
        match f(self) {
            Ok(()) => eprintln!("job {name}: ok in {} ms", t.elapsed().as_millis()),
            Err(e) => {
                eprintln!("job {name}: failed: {e}");
                job_error(&self.conn, name, &*e);
            }
        }
    }

    fn flush_stats(&mut self, now: i64) {
        let counts = self.stats.take();
        let write = (|| -> rusqlite::Result<()> {
            let tx = immediate(&mut self.conn)?;
            for (reason, n) in &counts {
                tx.prepare_cached(
                    "INSERT INTO ingest_stat_daily VALUES (?1, ?2, ?3)
                     ON CONFLICT (day, reason) DO UPDATE SET count = count + ?3",
                )?
                .execute(params![day_of(now), reason, *n as i64])?;
            }
            tx.commit()
        })();
        if write.is_err() {
            eprintln!("stats: write failed");
        }
    }
}

fn job_error(conn: &Connection, name: &str, e: &dyn std::error::Error) {
    let _ = conn.execute(
        "INSERT INTO job_state (name, last_error) VALUES (?1, ?2)
         ON CONFLICT (name) DO UPDATE SET last_error = ?2",
        params![name, e.to_string()],
    );
}

const _: () = assert!(WITHDRAW_DAYS <= RAW_DAYS);
