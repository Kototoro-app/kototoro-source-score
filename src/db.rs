//! 唯一的 SQLite 连接与写线程、迁移、聚合、清理、备份（设计稿 3.1–3.3、3.5）。
//! 日志只含任务名、耗时与错误类别，绝不含 IP、rid 或请求内容。
use crate::http::Stats;
use crate::model::{day_of, format_day, Accepted, Batch, Dropped, WITHDRAW_DAYS};
use crate::score::{passes_gate, Builder, DailyRow, SourceMeta, MAX_PRIOR_SAMPLES, WINDOW_DAYS};
use crate::snapshot::{render, restore, Encoded, Snapshots};
use crate::{BoxError, Signals};
use arc_swap::ArcSwap;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::{params, Batch as SqlBatch, Connection, ErrorCode, OptionalExtension, Transaction, TransactionBehavior};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

pub const QUEUE: usize = 64;
pub const MAX_WRITES: i64 = 4;
pub const KEEP_BACKUPS: usize = 4;
/// 原始伪名行最多保留的完整日数，须与 sql/purge.sql 一致。
pub const RAW_DAYS: i64 = 7;
/// 首见超过这么多天仍从未达到公开门槛的来源会被清理。
/// 默认每日新增 500 × 14 天 = 7,000 < 总量 10,000，单靠达不到门槛的假来源占不满字典。
pub const COLD_DAYS: i64 = 14;
const SCHEMA_VERSION: i64 = 2;
const MIGRATIONS: [&str; SCHEMA_VERSION as usize] =
    [include_str!("../migrations/0001.sql"), include_str!("../migrations/0002.sql")];
const ROLLUP: &str = include_str!("../sql/rollup.sql");
const PURGE: &str = include_str!("../sql/purge.sql");
const PURGE_COLD: &str = include_str!("../sql/purge_cold.sql");
const BUSY: Duration = Duration::from_secs(5);
/// 截断 WAL 时等待外部读者的上限。等不到就稍后重试，不长时间堵住写线程。
const CHECKPOINT_BUSY: Duration = Duration::from_millis(500);

/// `job_state` 特殊行：`last_ok_at` 存原始表完整的最早纪元日，不是时间戳。
/// 更早的日聚合已冻结，绝不能用残缺或空的原始表重算。
const COMPLETE_FROM: &str = "raw_complete_from";
const PURGE_LOGICAL: &str = "purge_logical";
const PURGE_PHYSICAL: &str = "purge_physical";
/// `ingest_stat_daily` 中记录当日新增来源数的行，用作每日预算的持久计数。
const CREATED: &str = "source_created";

pub enum Cmd {
    Ingest { batch: Batch, reply: oneshot::Sender<Result<Accepted, IngestError>> },
    Recompute,
    Purge,
    /// 补做没完成的清理：逻辑删除失败则整个重来，否则只重试 WAL 截断
    PurgeRetry,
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

/// 来源字典预算。只限制新来源，已有来源的写入与撤回不受影响。
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    pub total: i64,
    pub per_day: i64,
}

impl Budget {
    /// 评分先验数组按来源数增长，因此字典上限本身也有上限。
    pub const MAX_TOTAL: i64 = MAX_PRIOR_SAMPLES as i64;
}

impl Default for Budget {
    fn default() -> Self {
        Budget { total: 10_000, per_day: 500 }
    }
}

/// 长任务的分步控制：每完成一小步调用一次 `step`，让排队的写入插进来；退出时中止。
pub struct Ctl<'a> {
    pub signals: Arc<Signals>,
    pub step: &'a mut dyn FnMut(&mut Connection),
}

impl Ctl<'_> {
    /// 只能在没有打开事务时调用。
    fn pause(&mut self, conn: &mut Connection) -> Result<(), BoxError> {
        if self.signals.stopping() {
            return Err("interrupted by shutdown".into());
        }
        (self.step)(conn);
        Ok(())
    }
}

/// 不分步执行，供测试与压测播种使用。
fn whole<T>(f: impl FnOnce(&mut Ctl) -> T) -> T {
    f(&mut Ctl { signals: Default::default(), step: &mut |_| {} })
}

fn migrate(conn: &Connection) -> Result<(), BoxError> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if !(0..=SCHEMA_VERSION).contains(&version) {
        return Err(format!("unsupported database version {version}").into());
    }
    for script in &MIGRATIONS[version as usize..] {
        conn.execute_batch(script)?;
    }
    Ok(())
}

pub fn open(path: &Path) -> Result<Connection, BoxError> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(BUSY)?;
    migrate(&conn)?;
    // secure_delete 不在设计稿 3.2 内：删除时清零页内容，避免过期 rid 残留在空闲页里
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA mmap_size = 0;
         PRAGMA cache_size = -8192;
         PRAGMA temp_store = FILE;
         PRAGMA wal_autocheckpoint = 1000;
         PRAGMA journal_size_limit = 16777216;
         PRAGMA secure_delete = ON;
         -- 单日聚合的中间结果，整天算完才并入正式表。只存在于本连接的临时库，崩溃即消失
         CREATE TEMP TABLE daily_stage (
           day INTEGER NOT NULL, region INTEGER NOT NULL, source_id INTEGER NOT NULL, op INTEGER NOT NULL,
           reporters INTEGER NOT NULL, ok_w REAL NOT NULL, fail_w REAL NOT NULL, empty_w REAL NOT NULL,
           challenge_w REAL NOT NULL, p50_ms INTEGER, devices INTEGER NOT NULL,
           PRIMARY KEY (day, region, source_id, op)
         ) STRICT, WITHOUT ROWID;
         CREATE TEMP TABLE cold_source (id INTEGER PRIMARY KEY) STRICT;",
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

/// 截断 WAL。语句本身成功不代表截断成功：其他连接持有旧快照时只会在结果行里报 busy。
pub fn checkpoint(conn: &Connection) -> Result<(), BoxError> {
    conn.busy_timeout(CHECKPOINT_BUSY)?;
    let row = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
    });
    conn.busy_timeout(BUSY)?;
    let (busy, log, done) = row?;
    if busy != 0 || done < log {
        return Err(format!("wal checkpoint incomplete: busy={busy} log={log} checkpointed={done}").into());
    }
    Ok(())
}

// ---------- 接收 ----------

/// 整批替换 `(day, rid)`。同正文重试直接成功；撤回不占写入次数，也不受次数限制。
pub fn ingest(conn: &mut Connection, b: &Batch, today: i64, budget: Budget) -> Result<Accepted, IngestError> {
    let total = b.rows.len() as u32;
    let tx = immediate(conn)?;
    let prev: Option<(i64, [u8; 32], u32)> = tx
        .prepare_cached("SELECT writes, body_hash, row_count FROM report_day WHERE day = ? AND rid = ?")?
        .query_row(params![b.day, b.rid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    match prev {
        Some((_, hash, kept)) if hash == b.body_hash => {
            let dropped = Dropped { budget: total.saturating_sub(kept), ..b.dropped };
            return Ok(Accepted { accepted: kept, dropped });
        }
        None if b.withdraw => return Ok(Accepted { accepted: 0, dropped: b.dropped }),
        // 从去敏备份恢复后，此日的聚合已冻结，收下也并不进去，就不保存伪名
        None if b.day < complete_from(&tx, today)? => {
            return Ok(Accepted { accepted: 0, dropped: Dropped { frozen: total, ..b.dropped } });
        }
        Some((writes, ..)) if !b.withdraw && writes >= MAX_WRITES => return Err(IngestError::Quota),
        _ => {}
    }
    if prev.is_some() {
        tx.prepare_cached("DELETE FROM probe_raw WHERE day = ? AND rid = ?")?
            .execute(params![b.day, b.rid])?;
    }
    let mut dict = Dictionary { tx: &tx, today, budget, room: None, created: 0 };
    let mut kept = 0;
    for r in &b.rows {
        let Some(id) = dict.source_id(&r.source, r.medium, r.adult, b.day)? else { continue };
        tx.prepare_cached("INSERT INTO probe_raw VALUES (?,?,?,?,?,?,?,?,?,?,?)")?.execute(params![
            b.day, b.rid, id, r.op, b.region, r.ok, r.fail, r.empty, r.challenge, r.p50, r.p90
        ])?;
        kept += 1;
    }
    dict.record()?;
    tx.prepare_cached(
        "INSERT INTO report_day (day, rid, row_count, writes, body_hash) VALUES (?1, ?2, ?3, 1, ?4)
         ON CONFLICT (day, rid) DO UPDATE SET
           row_count = ?3, body_hash = ?4, writes = writes + ?5",
    )?
    .execute(params![b.day, b.rid, kept, b.body_hash, i64::from(!b.withdraw)])?;
    // 每次有效变更都登记，停机或重算连续失败多久都能补上
    tx.prepare_cached(
        "INSERT INTO dirty_day (day, withdrawn) VALUES (?1, ?2)
         ON CONFLICT (day) DO UPDATE SET withdrawn = max(withdrawn, ?2), changes = changes + 1",
    )?
    .execute(params![b.day, b.withdraw])?;
    tx.commit()?;
    Ok(Accepted { accepted: kept, dropped: Dropped { budget: total - kept, ..b.dropped } })
}

struct Dictionary<'a> {
    tx: &'a Transaction<'a>,
    today: i64,
    budget: Budget,
    /// 还能新增几个；遇到第一个新来源时才查询
    room: Option<i64>,
    created: i64,
}

impl Dictionary<'_> {
    /// 查找或新建来源；超出预算时返回 None。
    fn source_id(&mut self, name: &str, medium: u8, adult: Option<bool>, day: i64) -> rusqlite::Result<Option<i64>> {
        let tx = self.tx;
        let found: Option<(i64, bool)> = tx
            .prepare_cached("SELECT id, adult FROM source WHERE name = ? AND medium = ?")?
            .query_row(params![name, medium], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        if let Some((id, was)) = found {
            // 只有显式标记才更新，误标可由后续显式上报纠正；缺省绝不覆盖
            if let Some(a) = adult.filter(|a| *a != was) {
                tx.prepare_cached("UPDATE source SET adult = ? WHERE id = ?")?.execute(params![a, id])?;
            }
            return Ok(Some(id));
        }
        let room = match self.room {
            Some(n) => n,
            None => tx
                .prepare_cached(
                    "SELECT min(?1 - (SELECT count(*) FROM source),
                                ?2 - coalesce((SELECT count FROM ingest_stat_daily WHERE day = ?3 AND reason = ?4), 0))",
                )?
                .query_row(params![self.budget.total, self.budget.per_day, self.today, CREATED], |r| r.get(0))?,
        };
        self.room = Some(room);
        if room <= 0 {
            return Ok(None);
        }
        tx.prepare_cached("INSERT INTO source (name, medium, adult, first_day) VALUES (?,?,?,?)")?
            .execute(params![name, medium, adult.unwrap_or(false), day])?;
        self.room = Some(room - 1);
        self.created += 1;
        Ok(Some(tx.last_insert_rowid()))
    }

    /// 与来源行同事务记账，重启后预算不会清零。
    fn record(&self) -> rusqlite::Result<()> {
        if self.created > 0 {
            add_stat(self.tx, self.today, CREATED, self.created)?;
        }
        Ok(())
    }
}

fn add_stat(conn: &Connection, day: i64, reason: &str, n: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO ingest_stat_daily VALUES (?1, ?2, ?3)
         ON CONFLICT (day, reason) DO UPDATE SET count = count + ?3",
    )?
    .execute(params![day, reason, n])?;
    Ok(())
}

// ---------- 任务状态 ----------

fn job_value(conn: &Connection, name: &str) -> rusqlite::Result<Option<i64>> {
    Ok(conn
        .prepare_cached("SELECT last_ok_at FROM job_state WHERE name = ?")?
        .query_row([name], |r| r.get(0))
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

fn job_error(conn: &Connection, name: &str, e: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO job_state (name, last_error) VALUES (?1, ?2)
         ON CONFLICT (name) DO UPDATE SET last_error = ?2",
        params![name, e],
    )?;
    Ok(())
}

/// 尽力记录失败；记不下来也不能盖过原来的错误。
fn note_error(conn: &Connection, name: &str, e: &str) {
    if job_error(conn, name, e).is_err() {
        eprintln!("job {name}: cannot record failure");
    }
}

fn interrupted(e: &BoxError) -> bool {
    e.downcast_ref::<rusqlite::Error>()
        .is_some_and(|e| e.sqlite_error_code() == Some(ErrorCode::OperationInterrupted))
}

// ---------- 聚合与评分 ----------

/// 原始表完整的最早日期。时钟曾跳到未来时收回到今天，避免从此不再聚合。
fn complete_from(conn: &Connection, today: i64) -> rusqlite::Result<i64> {
    let from = job_value(conn, COMPLETE_FROM)?.unwrap_or(0);
    if from <= today + 1 {
        return Ok(from);
    }
    job_ok(conn, COMPLETE_FROM, today)?;
    Ok(today)
}

/// 单步处理的行数目标，让每步在本机上远小于 1 秒。20 批/秒时队列能容纳约 3 秒的停顿，
/// 目标机更慢，因此要留足余量。
const ROLLUP_STEP: i64 = 25_000;
const SCORE_STEP: i64 = 200_000;
/// 分步聚合时期间有写入就得作废重来。不超过这个行数的日子，最后一次改为中途不让出，保证能完成；
/// 更大的日子不这样做，以免独占写线程过久、队列溢出，而是保留登记等下次任务。
const ROLLUP_WHOLE: i64 = 100_000;
const ROLLUP_TRIES: usize = 3;

/// 重算所有登记过变更的日期，成功才清除登记。
/// 绝不触碰 `raw_complete_from` 之前的日期，否则会用空的原始表覆盖掉有效聚合。
pub fn rollup(conn: &mut Connection, now: i64) -> Result<(), BoxError> {
    whole(|ctl| rollup_with(conn, now, ctl))
}

/// 逐日聚合。返回 Ok 不代表全部算完：期间不断有写入的大日子会保留旧聚合与登记，等下次任务。
/// 最后一天完成后不让出，因此调用方紧接着看到的就是刚发布的状态。
fn rollup_with(conn: &mut Connection, now: i64, ctl: &mut Ctl) -> Result<(), BoxError> {
    let today = day_of(now);
    let from = complete_from(conn, today)?;
    let days: Vec<i64> = conn
        .prepare("SELECT day FROM dirty_day WHERE day BETWEEN ? AND ? ORDER BY day")?
        .query_map([from, today - 1], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    for (i, day) in days.into_iter().enumerate() {
        if i > 0 {
            ctl.pause(conn)?;
        }
        if !rollup_day(conn, day, ctl)? {
            eprintln!("rollup: a day kept changing, previous aggregate stays until the next run");
        }
    }
    Ok(())
}

/// 某日登记的变更计数，每次有效写入加一。
fn day_changes(conn: &Connection, day: i64) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached("SELECT changes FROM dirty_day WHERE day = ?")?.query_row([day], |r| r.get(0)).optional()
}

/// 聚合一天并整天替换。数据多时按地区分步，步间让写入插队；同一设备可能借此换到已算过或
/// 还没算的地区，所以只要计数变了，已算的部分就全部作废。返回 false 表示几次都没算完。
fn rollup_day(conn: &mut Connection, day: i64, ctl: &mut Ctl) -> Result<bool, BoxError> {
    'again: for attempt in 1..=ROLLUP_TRIES {
        let Some(changes) = day_changes(conn, day)? else { return Ok(true) };
        let rows: i64 =
            conn.query_row("SELECT coalesce(sum(row_count), 0) FROM report_day WHERE day = ?", [day], |r| r.get(0))?;
        conn.execute("DELETE FROM temp.daily_stage", [])?;
        if rows <= ROLLUP_STEP || (rows <= ROLLUP_WHOLE && attempt == ROLLUP_TRIES) {
            run_script(conn, ROLLUP, &[(":day", day), (":g1", 1), (":g2", 9)])?;
        } else {
            for g in 1..=9 {
                if g > 1 {
                    ctl.pause(conn)?;
                    if day_changes(conn, day)? != Some(changes) {
                        continue 'again;
                    }
                }
                run_script(conn, ROLLUP, &[(":day", day), (":g1", g), (":g2", g)])?;
            }
        }
        if publish_day(conn, day, changes)? {
            conn.execute("DELETE FROM temp.daily_stage", [])?;
            return Ok(true);
        }
    }
    conn.execute("DELETE FROM temp.daily_stage", [])?;
    Ok(false)
}

/// 用临时表替换某日的正式聚合并清除登记。计数与开算时不符则什么都不改，返回 false。
fn publish_day(conn: &mut Connection, day: i64, changes: i64) -> rusqlite::Result<bool> {
    let tx = immediate(conn)?;
    if day_changes(&tx, day)? != Some(changes) {
        return Ok(false);
    }
    tx.execute("DELETE FROM main.source_probe_daily WHERE day = ?", [day])?;
    tx.execute(
        "INSERT INTO main.source_probe_daily
           (day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices)
         SELECT day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices
         FROM temp.daily_stage WHERE day = ? ORDER BY day, region, source_id, op",
        [day],
    )?;
    tx.execute("DELETE FROM dirty_day WHERE day = ?", [day])?;
    tx.commit()?;
    Ok(true)
}

/// 读窗口内的日聚合并评分，按来源分片，片间让写入插队。`source_probe_daily` 只有写线程自己的
/// 后台任务会改，因此各片读到的是同一份数据。
/// 返回评分，以及首次达到公开门槛的来源 ID（数量受来源字典上限约束）。
fn load_scores(conn: &mut Connection, today: i64, ctl: &mut Ctl) -> Result<(crate::score::Scores, Vec<i64>), BoxError> {
    let window = [today - WINDOW_DAYS, today - 1];
    let rows: i64 =
        conn.query_row("SELECT count(*) FROM source_probe_daily WHERE day BETWEEN ? AND ?", window, |r| r.get(0))?;
    let slices = rows / SCORE_STEP + 1;
    let mut builder = Builder::default();
    let mut newly = Vec::new();
    for slice in 0..slices {
        ctl.pause(conn)?;
        score_slice(conn, today, slices, slice, &mut builder, &mut newly)?;
    }
    Ok((builder.finish(), newly))
}

fn score_slice(
    conn: &Connection,
    today: i64,
    slices: i64,
    slice: i64,
    builder: &mut Builder,
    newly: &mut Vec<i64>,
) -> rusqlite::Result<()> {
    // 走日期范围扫描加落盘排序；逐来源流式处理，因此来源再多也不会撑大内存。
    let mut stmt = conn.prepare(
        "SELECT source_id, day, region, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices
         FROM source_probe_daily WHERE day BETWEEN ? AND ? AND source_id % ? = ?
         ORDER BY source_id, day, region",
    )?;
    let mut meta = conn.prepare("SELECT name, medium, adult, qualified FROM source WHERE id = ?")?;
    let mut group: Vec<DailyRow> = Vec::new();
    let mut current = None;
    let mut flush = |id: i64, group: &mut Vec<DailyRow>| -> rusqlite::Result<()> {
        if passes_gate(group) {
            let (m, qualified) = meta.query_row([id], |r| {
                Ok((SourceMeta { name: r.get(0)?, medium: r.get(1)?, adult: r.get(2)? }, r.get::<_, bool>(3)?))
            })?;
            if !qualified {
                newly.push(id);
            }
            builder.add_source(m, group, today);
        }
        group.clear();
        Ok(())
    };
    let mut rows = stmt.query(params![today - WINDOW_DAYS, today - 1, slices, slice])?;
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
            devices: r.get(10)?,
        });
    }
    if let Some(id) = current {
        flush(id, &mut group)?;
    }
    Ok(())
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
    whole(|ctl| recompute_with(conn, now, live, ctl))
}

pub fn recompute_with(
    conn: &mut Connection,
    now: i64,
    live: Option<&Snapshots>,
    ctl: &mut Ctl,
) -> Result<Snapshots, BoxError> {
    rollup_with(conn, now, ctl)?;
    let (scores, newly) = load_scores(conn, day_of(now), ctl)?;
    let mut next = Vec::with_capacity(10);
    for g in 0..10 {
        ctl.pause(conn)?;
        next.push(render(&scores, g, now, live.map(|l| &l.by_region[g]))?);
    }
    let tx = immediate(conn)?;
    for id in newly {
        tx.prepare_cached("UPDATE source SET qualified = 1 WHERE id = ?")?.execute([id])?;
    }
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
/// 同时返回损坏的份数，非零时调用方应立即重算。
pub fn load_snapshots(conn: &Connection, now: i64) -> Result<(Snapshots, usize), BoxError> {
    let empty = Builder::default().finish();
    let mut out = Vec::with_capacity(10);
    let mut broken = 0;
    for g in 0..10usize {
        let row = conn
            .query_row(
                "SELECT sha256, generated_at, source_count, body_gzip FROM snapshot_meta WHERE region = ?",
                [g as i64],
                |r| {
                    // 列类型或长度不对也算损坏，不能让服务起不来
                    Ok((|| Ok::<_, rusqlite::Error>((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? as usize, r.get::<_, Vec<u8>>(3)?)))())
                },
            )
            .optional()?;
        let restored = match row {
            None => None,
            Some(r) => match r.map_err(BoxError::from).and_then(|(hash, at, count, gz)| restore(g, hash, at, count, &gz)) {
                Ok(e) => Some(e),
                Err(e) => {
                    eprintln!("snapshot {g}: discarded: {e}");
                    broken += 1;
                    None
                }
            },
        };
        out.push(match restored {
            Some(e) => e,
            None => {
                let e = render(&empty, g, now, None)?;
                save(conn, g, &e)?;
                e
            }
        });
    }
    Ok((Snapshots { by_region: out.try_into().map_err(|_| "region count")? }, broken))
}

// ---------- 清理 ----------

/// 启动时恢复上次没做完的清理状态。除了记录下来的失败，也直接看有没有过期行：
/// 磁盘写不进去时，失败本身可能没能记下。
pub fn restore_purge_state(conn: &Connection, now: i64, signals: &Signals) -> rusqlite::Result<()> {
    let failed = |name: &str| {
        conn.prepare("SELECT 1 FROM job_state WHERE name = ? AND last_error IS NOT NULL")?.exists([name])
    };
    let expired: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM probe_raw WHERE day < ?1) OR EXISTS (SELECT 1 FROM report_day WHERE day < ?1)",
        [day_of(now) - RAW_DAYS],
        |r| r.get(0),
    )?;
    signals.purge_logical_pending.store(expired || failed(PURGE_LOGICAL)?, Relaxed);
    signals.purge_physical_pending.store(failed(PURGE_PHYSICAL)?, Relaxed);
    Ok(())
}

/// 硬清理：先逻辑删除，再截断 WAL。两步的结果与待办状态分开记录；
/// 返回错误且 `purge_physical` 留有 `last_error` 时，表示行已删除但磁盘上可能还有残留。
pub fn purge(conn: &mut Connection, now: i64) -> Result<(), BoxError> {
    whole(|ctl| purge_with(conn, now, ctl))
}

fn purge_with(conn: &mut Connection, now: i64, ctl: &mut Ctl) -> Result<(), BoxError> {
    let signals = ctl.signals.clone();
    if let Err(e) = rollup_then_purge(conn, now, ctl) {
        // 先置位再记库：库可能正因为写不进去才失败
        signals.purge_logical_pending.store(true, Relaxed);
        note_error(conn, PURGE_LOGICAL, &e.to_string());
        return Err(e);
    }
    signals.purge_physical_pending.store(true, Relaxed);
    signals.purge_logical_pending.store(false, Relaxed);
    purge_physical(conn, now)?;
    signals.purge_physical_pending.store(false, Relaxed);
    Ok(())
}

fn rollup_then_purge(conn: &mut Connection, now: i64, ctl: &mut Ctl) -> Result<(), BoxError> {
    // 原始行删掉前先把待重算的日子聚合掉。失败也照样清理，隐私承诺优先；
    // 但若只是因退出而中断，就留到下次启动再做，不白白丢数据。
    if let Err(e) = rollup_with(conn, now, ctl) {
        if ctl.signals.stopping() || interrupted(&e) {
            return Err(e);
        }
        eprintln!("job purge: rollup failed: {e}");
        note_error(conn, "recompute", &e.to_string());
    }
    purge_logical(conn, now)
}

fn purge_logical(conn: &mut Connection, now: i64) -> Result<(), BoxError> {
    let today = day_of(now);
    let from = complete_from(conn, today)?.max(today - RAW_DAYS);
    // 资格还会在 purge_cold.sql 里按最新聚合核对；但重算停摆时聚合本身也不可信，不判断冷门
    let fresh = job_value(conn, "recompute")?.is_some_and(|t| now - t < 2 * 86_400);
    let cold_before = if fresh { today - COLD_DAYS } else { 0 };
    // 外键子表没有 source_id 索引，逐行检查会对每个被删来源全表扫描；
    // 脚本条件已保证被删来源无引用，因此只在此事务内关闭检查。
    conn.execute_batch("PRAGMA foreign_keys = OFF")?;
    let result = (|| {
        let tx = immediate(conn)?;
        let args = [(":today", today), (":cold_before", cold_before), (":window", today - WINDOW_DAYS)];
        // 核对资格要多扫几遍表，没有候选就跳过
        if tx.prepare("SELECT 1 FROM source WHERE qualified = 0 AND first_day < ?")?.exists([cold_before])? {
            run_script(&tx, PURGE_COLD, &args)?;
        }
        run_script(&tx, PURGE, &args)?;
        job_ok(&tx, COMPLETE_FROM, from)?;
        job_ok(&tx, PURGE_LOGICAL, now)?;
        // 与删除同事务留下待办，此后任何时刻崩溃都看得出截断还没做
        job_error(&tx, PURGE_PHYSICAL, "pending")?;
        tx.commit()
    })();
    conn.execute_batch("PRAGMA foreign_keys = ON")?;
    Ok(result?)
}

/// 归还空闲页并截断 WAL（旧帧里还有刚删掉的伪名）。只有确认截断才记成功；可单独重试。
pub fn purge_physical(conn: &Connection, now: i64) -> Result<(), BoxError> {
    let result = (|| -> Result<(), BoxError> {
        let mut stmt = conn.prepare("PRAGMA incremental_vacuum(2000)")?;
        let mut rows = stmt.query([])?;
        while rows.next()?.is_some() {}
        drop(rows);
        checkpoint(conn)
    })();
    match &result {
        Ok(()) => job_ok(conn, PURGE_PHYSICAL, now)?,
        Err(e) => job_error(conn, PURGE_PHYSICAL, &e.to_string())?,
    }
    result
}

// ---------- 备份 ----------

const STAGING: &str = "clean.staging";

/// 去敏备份：新建空库，按白名单逐表导出 → 校验 → 改名。
/// `probe_raw`、`report_day` 从不读取，备份目录里任何时刻都没有伪名。
/// 恢复后历史即冻结，因此只导出没有待聚合变更的日子，已撤回的贡献不会被永久保留。
pub fn backup(conn: &mut Connection, dir: &Path, now: i64) -> Result<PathBuf, BoxError> {
    whole(|ctl| backup_with(conn, dir, now, ctl))
}

pub fn backup_with(conn: &mut Connection, dir: &Path, now: i64, ctl: &mut Ctl) -> Result<PathBuf, BoxError> {
    std::fs::create_dir_all(dir)?;
    clean_staging(dir)?;
    settle(conn, now, ctl)?;
    // 从这里到导出固定读快照为止没有让出，其他写入插不进来
    let result = export(conn, &dir.join(STAGING), now, ctl).and_then(|()| {
        let target = dir.join(format!("score-{}.db", format_day(day_of(now))));
        std::fs::rename(dir.join(STAGING), &target)?;
        std::fs::File::open(dir)?.sync_all()?;
        Ok(target)
    });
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

/// 备份前先补算所有登记过变更的日期。处理后面的日子时前面的可能又变了，因此多看几轮。
/// 仍算不完的日子由 `export` 剔除；聚合出错同样如此，不因此放弃其他日子的备份。
fn settle(conn: &mut Connection, now: i64, ctl: &mut Ctl) -> Result<(), BoxError> {
    for _ in 0..ROLLUP_TRIES {
        if !conn.prepare("SELECT 1 FROM dirty_day")?.exists([])? {
            break;
        }
        if let Err(e) = rollup_with(conn, now, ctl) {
            if ctl.signals.stopping() || interrupted(&e) {
                return Err(e);
            }
            eprintln!("job backup: rollup failed: {e}");
            break;
        }
    }
    Ok(())
}

fn export(conn: &mut Connection, staging: &Path, now: i64, ctl: &mut Ctl) -> Result<(), BoxError> {
    let source = conn.path().ok_or("database has no path")?.to_owned();
    let mut out = Connection::open(staging)?;
    let signals = ctl.signals.clone();
    out.progress_handler(10_000, Some(move || signals.stopping()))?;
    migrate(&out)?;
    out.execute_batch(
        "PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF; PRAGMA cache_size = -2048;
         PRAGMA temp_store = FILE; PRAGMA foreign_keys = OFF;",
    )?;
    out.execute("ATTACH ? AS live", [&source])?;
    // 整个导出处在同一读快照内，期间主连接仍可穿插写入
    out.execute_batch(
        "BEGIN;
         INSERT INTO main.source (id, name, medium, adult, first_day, qualified)
           SELECT id, name, medium, adult, first_day, qualified FROM live.source;
         INSERT INTO main.snapshot_meta (region, algo, generated_at, source_count, sha256, body_gzip)
           SELECT region, algo, generated_at, source_count, sha256, body_gzip FROM live.snapshot_meta;
         INSERT INTO main.ingest_stat_daily (day, reason, count)
           SELECT day, reason, count FROM live.ingest_stat_daily;
         INSERT OR REPLACE INTO main.job_state (name, last_ok_at)
           SELECT name, last_ok_at FROM live.job_state WHERE name IN ('recompute', 'backup');",
    )?;
    // 备份里没有原始行：今天之前的聚合全部冻结。今天的数据明天才开始上传，不受影响
    job_ok(&out, COMPLETE_FROM, day_of(now))?;
    // 与聚合在同一读快照里核对：有变更还没并入的日子整天剔除，宁缺也不冻结已撤回的贡献
    let skipped: i64 = out.query_row(
        "SELECT count(*) FROM live.dirty_day d WHERE EXISTS (SELECT 1 FROM live.source_probe_daily p WHERE p.day = d.day)",
        [],
        |r| r.get(0),
    )?;
    if skipped > 0 {
        eprintln!("ALERT backup: {skipped} day(s) with unaggregated changes left out");
    }
    let mut day = i64::MIN;
    loop {
        ctl.pause(conn)?;
        let next: Option<i64> =
            out.query_row(
                "SELECT min(day) FROM live.source_probe_daily WHERE day > ? AND day NOT IN (SELECT day FROM live.dirty_day)",
                [day],
                |r| r.get(0),
            )?;
        let Some(next) = next else { break };
        day = next;
        out.prepare_cached(
            "INSERT INTO main.source_probe_daily
               (day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices)
             SELECT day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices
             FROM live.source_probe_daily WHERE day = ?",
        )?
        .execute([day])?;
    }
    out.execute_batch("COMMIT")?;
    out.flush_prepared_statement_cache();
    out.execute_batch("DETACH live")?;
    out.close().map_err(|(_, e)| e)?;
    // 全库校验没法分步，放到辅助线程里读这个私有文件，写线程继续服务
    let signals = ctl.signals.clone();
    std::thread::scope(|s| {
        let check = std::thread::Builder::new().name("verify".into()).spawn_scoped(s, || verify_backup(staging, signals))?;
        while !check.is_finished() {
            ctl.pause(conn)?;
            std::thread::sleep(Duration::from_millis(5));
        }
        check.join().map_err(|_| "verification panicked")?
    })?;
    std::fs::File::open(staging)?.sync_all()?;
    ctl.pause(conn)
}

/// 发布前的最后一道检查。
fn verify_backup(path: &Path, signals: Arc<Signals>) -> Result<(), BoxError> {
    let mut conn = Connection::open(path)?;
    conn.progress_handler(10_000, Some(move || signals.stopping()))?;
    conn.execute_batch("PRAGMA query_only = ON; PRAGMA cache_size = -2048; PRAGMA temp_store = FILE;")?;
    let left: i64 = conn.query_row(
        "SELECT (SELECT count(*) FROM probe_raw) + (SELECT count(*) FROM report_day)",
        [],
        |r| r.get(0),
    )?;
    if left != 0 {
        return Err("backup contains pseudonymous rows".into());
    }
    let check: String = conn.query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))?;
    if check != "ok" {
        return Err("backup failed integrity_check".into());
    }
    if conn.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err("backup failed foreign_key_check".into());
    }
    Ok(())
}

/// 删除备份临时文件，含旧版可能遗留的 `raw.staging` 及 SQLite 附属文件。
fn clean_staging(dir: &Path) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        r => r?,
    };
    for e in entries {
        let e = e?;
        let name = e.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("raw.staging") || name.starts_with(STAGING) {
            std::fs::remove_file(e.path())?;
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
    pub budget: Budget,
    pub signals: Arc<Signals>,
}

/// 命令入口。长任务的间隙也从这里取写入，其他命令按原顺序留到任务之后。
struct Inbox {
    rx: mpsc::Receiver<Cmd>,
    deferred: VecDeque<Cmd>,
    stats: Arc<Stats>,
    budget: Budget,
}

impl Inbox {
    fn next(&mut self) -> Option<Cmd> {
        self.deferred.pop_front().or_else(|| self.rx.blocking_recv())
    }

    fn ingest(&self, conn: &mut Connection, batch: &Batch, reply: oneshot::Sender<Result<Accepted, IngestError>>) {
        // 请求方已超时或断开：没人会收到 202，不写；客户端重试是幂等的
        if reply.is_closed() {
            self.stats.add("abandoned", 1);
            return;
        }
        let _ = reply.send(ingest(conn, batch, day_of(crate::now()), self.budget));
    }

    /// 处理已在排队的写入，最多一整队，防止持续洪峰饿死当前任务。
    fn serve_waiting(&mut self, conn: &mut Connection) {
        for _ in 0..QUEUE {
            match self.rx.try_recv() {
                Ok(Cmd::Ingest { batch, reply }) => self.ingest(conn, &batch, reply),
                Ok(other) => self.deferred.push_back(other),
                Err(_) => break,
            }
        }
    }
}

impl Worker {
    /// 直到收到 Shutdown 或所有发送端关闭。返回错误表示最后的 WAL 截断没有完成。
    pub fn run(mut self, rx: mpsc::Receiver<Cmd>) -> Result<(), BoxError> {
        let signals = self.signals.clone();
        // 退出时打断正在执行的后台 SQL；写入与正常流程不受影响
        self.conn.progress_handler(
            10_000,
            Some(move || signals.stopping() && signals.maintenance.load(Relaxed)),
        )?;
        // 上次异常退出可能留下临时导出；旧版的临时文件含伪名，删不掉必须告警
        self.staging_result(clean_staging(&self.backup_dir));
        let mut inbox =
            Inbox { rx, deferred: VecDeque::new(), stats: self.stats.clone(), budget: self.budget };
        while let Some(cmd) = inbox.next() {
            let now = crate::now();
            match cmd {
                Cmd::Ingest { batch, reply } => inbox.ingest(&mut self.conn, &batch, reply),
                Cmd::Shutdown => break,
                // 退出途中只排空写入，后台任务留给下次启动
                _ if self.signals.stopping() => {}
                Cmd::Recompute => {
                    self.recompute_queued.store(false, Relaxed);
                    self.job("recompute", &mut inbox, |w, ctl| {
                        let live = w.live.load_full();
                        let next = recompute_with(&mut w.conn, now, Some(&live), ctl)?;
                        w.live.store(Arc::new(next));
                        Ok(())
                    });
                    self.flush_stats(now);
                }
                Cmd::Purge => self.job("purge", &mut inbox, |w, ctl| purge_with(&mut w.conn, now, ctl)),
                Cmd::PurgeRetry => {
                    if self.signals.purge_logical_pending.load(Relaxed) {
                        self.job("purge", &mut inbox, |w, ctl| purge_with(&mut w.conn, now, ctl));
                    } else if self.signals.purge_physical_pending.load(Relaxed) {
                        self.job(PURGE_PHYSICAL, &mut inbox, |w, _| {
                            purge_physical(&w.conn, now)?;
                            w.signals.purge_physical_pending.store(false, Relaxed);
                            Ok(())
                        });
                    }
                }
                Cmd::Backup => {
                    let last = job_value(&self.conn, "backup").ok().flatten().unwrap_or(0);
                    if now - last >= 7 * 86_400 - 3_600 {
                        self.job("backup", &mut inbox, |w, ctl| {
                            backup_with(&mut w.conn, &w.backup_dir, now, ctl)?;
                            Ok(job_ok(&w.conn, "backup", now)?)
                        });
                        self.staging_result(clean_staging(&self.backup_dir));
                    }
                }
            }
        }
        self.flush_stats(crate::now());
        checkpoint(&self.conn)
    }

    fn staging_result(&self, r: std::io::Result<()>) {
        self.signals.staging_dirty.store(r.is_err(), Relaxed);
        if let Err(e) = r {
            eprintln!("ALERT backup: cannot remove staging files: {}", e.kind());
            note_error(&self.conn, "backup", &format!("staging cleanup: {}", e.kind()));
        }
    }

    fn job(&mut self, name: &str, inbox: &mut Inbox, f: impl FnOnce(&mut Self, &mut Ctl) -> Result<(), BoxError>) {
        eprintln!("job {name}: start");
        let t = Instant::now();
        let signals = self.signals.clone();
        // 两次让出之间的最长时间，即排队写入因本任务多等的上限
        let (mut mark, mut longest, mut step, mut worst) = (t, Duration::ZERO, 0, 0);
        signals.maintenance.store(true, Relaxed);
        let result = f(
            self,
            &mut Ctl {
                signals: signals.clone(),
                step: &mut |conn| {
                    step += 1;
                    if mark.elapsed() > longest {
                        (longest, worst) = (mark.elapsed(), step);
                    }
                    signals.maintenance.store(false, Relaxed);
                    inbox.serve_waiting(conn);
                    signals.maintenance.store(true, Relaxed);
                    mark = Instant::now();
                },
            },
        );
        signals.maintenance.store(false, Relaxed);
        if mark.elapsed() > longest {
            (longest, worst) = (mark.elapsed(), step + 1);
        }
        match result {
            Ok(()) => eprintln!(
                "job {name}: ok in {} ms, longest step {} ms ({worst}/{})",
                t.elapsed().as_millis(),
                longest.as_millis(),
                step + 1
            ),
            Err(e) => {
                eprintln!("job {name}: failed: {e}");
                // 清理的两个阶段各自记录结果
                if !name.starts_with("purge") {
                    note_error(&self.conn, name, &e.to_string());
                }
            }
        }
    }

    fn flush_stats(&mut self, now: i64) {
        let counts = self.stats.take();
        let write = (|| -> rusqlite::Result<()> {
            let tx = immediate(&mut self.conn)?;
            for (reason, n) in &counts {
                add_stat(&tx, day_of(now), reason, *n as i64)?;
            }
            tx.commit()
        })();
        if write.is_err() {
            eprintln!("stats: write failed");
        }
    }
}

const _: () = assert!(WITHDRAW_DAYS <= RAW_DAYS);
