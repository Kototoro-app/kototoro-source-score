//! 数据库层：接收、幂等、配额、撤回、聚合、清理、备份、快照恢复。
use rusqlite::Connection;
use source_score::db::{self, Budget, IngestError};
use source_score::model::{Accepted, Batch, Dropped, Row};
use source_score::pow::sha256;
use std::path::{Path, PathBuf};

const TODAY: i64 = 20_815;
const NOW: i64 = TODAY * 86_400 + 7_200;

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("kss-test-{}-{name}", std::process::id()));
        std::fs::create_dir(&p).unwrap();
        Dir(p)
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

fn rid(i: u32) -> [u8; 16] {
    let mut r = *b"RIDMARKER-------";
    r[12..].copy_from_slice(&i.to_be_bytes());
    r
}
fn row(source: &str, op: u8, ok: i64, fail: i64) -> Row {
    Row { source: source.into(), medium: 1, op, adult: None, ok, fail, empty: 0, challenge: 0,
          p50: (ok > 0).then_some(1000), p90: None }
}
fn batch(day: i64, who: u32, rows: Vec<Row>) -> Batch {
    let body_hash = sha256(format!("{day}{who}{rows:?}").as_bytes());
    Batch { day, rid: rid(who), region: 2, withdraw: rows.is_empty(), submitted: rows.len() as u32,
            rows, dropped: Dropped::default(), body_hash }
}
fn put(c: &mut Connection, b: &Batch) -> Result<Accepted, IngestError> {
    db::ingest(c, b, TODAY, Budget::default())
}
fn one(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}
fn contains(path: &Path, needle: &[u8]) -> bool {
    std::fs::read(path).unwrap().windows(needle.len()).any(|w| w == needle)
}

#[test]
fn pragmas_and_schema() {
    let d = Dir::new("pragmas");
    let c = db::open(&d.db()).unwrap();
    for (k, v) in [("auto_vacuum", 2), ("synchronous", 1), ("foreign_keys", 1), ("cache_size", -8192),
                   ("temp_store", 1), ("busy_timeout", 5000), ("wal_autocheckpoint", 1000),
                   ("journal_size_limit", 16_777_216), ("user_version", 2), ("secure_delete", 1)] {
        assert_eq!(one(&c, &format!("PRAGMA {k}")), v, "{k}");
    }
    let mode: String = c.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    assert_eq!(mode, "wal");
    // mmap_size 为 0，或编译时已禁用而不返回行
    let mmap: Option<i64> = c.query_row("PRAGMA mmap_size", [], |r| r.get(0)).ok();
    assert_eq!(mmap.unwrap_or(0), 0);
    drop(c);
    drop(db::open(&d.db()).unwrap()); // 再次打开不重复迁移
    Connection::open(d.db()).unwrap().pragma_update(None, "user_version", 3).unwrap();
    assert!(db::open(&d.db()).is_err(), "拒绝更新版本的库");
}

#[test]
fn replace_idempotent_quota_and_withdraw() {
    let d = Dir::new("quota");
    let mut c = db::open(&d.db()).unwrap();
    let writes = |c: &Connection| one(c, "SELECT writes FROM report_day");
    let day = TODAY - 1;

    let first = batch(day, 1, vec![row("A1", 2, 5, 0), row("B1", 2, 5, 0)]);
    assert_eq!(put(&mut c, &first).unwrap().accepted, 2);
    for _ in 0..10 {
        assert_eq!(put(&mut c, &first).unwrap().accepted, 2);
    }
    assert_eq!(writes(&c), 1, "同正文重试不扣次数");

    for n in 2..=4 {
        put(&mut c, &batch(day, 1, vec![row("A1", 2, n, 0)])).unwrap();
        assert_eq!(writes(&c), n);
    }
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw"), 1, "整批替换");
    let fifth = batch(day, 1, vec![row("A1", 2, 9, 0)]);
    assert!(matches!(put(&mut c, &fifth), Err(IngestError::Quota)));
    assert_eq!(one(&c, "SELECT ok FROM probe_raw"), 4, "被拒不改数据");
    // 最后一批重试仍成功
    put(&mut c, &batch(day, 1, vec![row("A1", 2, 4, 0)])).unwrap();
    // 配额用完仍可撤回，但撤回不能刷新配额
    put(&mut c, &batch(day, 1, vec![])).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw"), 0);
    assert!(matches!(put(&mut c, &fifth), Err(IngestError::Quota)));
    // 撤回不存在的数据不留下伪名
    put(&mut c, &batch(day, 77, vec![])).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM report_day"), 1);
}

#[test]
fn withdraw_seven_days_back_is_deducted() {
    let d = Dir::new("withdraw");
    let mut c = db::open(&d.db()).unwrap();
    let old = TODAY - 7;
    for who in 1..=3 {
        // 在当时合法的日期写入并聚合
        db::ingest(&mut c, &batch(old, who, vec![row("A1", 2, 10, 0)]), old + 1, Budget::default()).unwrap();
    }
    db::rollup(&mut c, (old + 1) * 86_400).unwrap();
    let ok = format!("SELECT CAST(sum(ok_w) AS INTEGER) FROM source_probe_daily WHERE day = {old} AND op = 2");
    assert_eq!(one(&c, &ok), 30);

    put(&mut c, &batch(old, 2, vec![])).unwrap();
    db::rollup(&mut c, NOW).unwrap();
    assert_eq!(one(&c, &ok), 20);
    assert_eq!(one(&c, "SELECT reporters FROM source_probe_daily WHERE op = 0"), 2);
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);

    // 撤回后还没重算就跨日清理：清理会先聚合，不漏扣，也不会抹掉其他人的聚合
    put(&mut c, &batch(old, 3, vec![])).unwrap();
    db::purge(&mut c, NOW + 86_400).unwrap();
    assert_eq!(one(&c, &ok), 10);
    db::rollup(&mut c, NOW + 86_400).unwrap();
    assert_eq!(one(&c, &ok), 10, "清理后的日期不能再被空表覆盖");
}

#[test]
fn late_upload_across_midnight_is_counted() {
    let d = Dir::new("midnight");
    let mut c = db::open(&d.db()).unwrap();
    put(&mut c, &batch(TODAY - 3, 1, vec![row("A1", 2, 10, 0)])).unwrap();
    db::rollup(&mut c, NOW + 86_400).unwrap(); // 首次聚合已是次日，常规范围够不到
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE op = 2"), 1);
}

#[test]
fn rollup_caps_evidence_and_drops_sick_devices() {
    let d = Dir::new("rollup");
    let mut c = db::open(&d.db()).unwrap();
    let day = TODAY - 1;
    put(&mut c, &batch(day, 1, vec![row("A1", 2, 300, 100)])).unwrap(); // 封顶到 15 / 5
    put(&mut c, &batch(day, 2, vec![row("A1", 2, 2, 0), row("A1", 1, 3, 0)])).unwrap();
    // 本机断网的设备：3 个来源全部失败
    put(&mut c, &batch(day, 3, vec![row("A1", 2, 0, 9), row("B1", 2, 0, 9), row("C1", 2, 0, 9)])).unwrap();
    db::rollup(&mut c, NOW).unwrap();
    let dump = |c: &Connection| -> Vec<(i64, i64, f64, f64)> {
        c.prepare("SELECT op, reporters, ok_w, fail_w FROM source_probe_daily ORDER BY source_id, op").unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).unwrap()
            .collect::<Result<_, _>>().unwrap()
    };
    let once = dump(&c);
    assert_eq!(once, [(0, 2, 0., 0.), (1, 1, 3., 0.), (2, 2, 17., 5.)]);
    db::rollup(&mut c, NOW).unwrap();
    assert_eq!(dump(&c), once, "聚合可重复执行");
}

#[test]
fn purge_removes_old_pseudonyms_from_table_and_file() {
    let d = Dir::new("purge");
    let mut c = db::open(&d.db()).unwrap();
    for age in [1, 7, 8, 20] {
        let day = TODAY - age;
        db::ingest(&mut c, &batch(day, age as u32, vec![row("A1", 2, 5, 0)]), day + 1, Budget::default()).unwrap();
        db::rollup(&mut c, (day + 1) * 86_400).unwrap();
    }
    // 早已无引用的来源会被删掉，仍有聚合的保留
    c.execute("INSERT INTO source VALUES (99, 'GONE', 1, 0, 1, 0)", []).unwrap();
    db::purge(&mut c, NOW).unwrap();
    for (age, left) in [(1, 1), (7, 1), (8, 0), (20, 0)] {
        for t in ["probe_raw", "report_day"] {
            let n: i64 = c.query_row(&format!("SELECT count(*) FROM {t} WHERE rid = ?"), [rid(age)], |r| r.get(0)).unwrap();
            assert_eq!(n, left, "{t} 第 {age} 天");
        }
    }
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE op = 2"), 4, "聚合不受 7 天清理影响");
    assert_eq!(one(&c, "SELECT count(*) FROM source"), 1);
    assert_eq!(one(&c, "PRAGMA foreign_keys"), 1);
    assert!(contains(&d.db(), &rid(1)));
    for f in ["score.db", "score.db-wal"] {
        assert!(!contains(&d.0.join(f), &rid(8)), "{f} 仍残留过期 rid");
        assert!(!contains(&d.0.join(f), &rid(20)), "{f} 仍残留过期 rid");
    }
}

#[test]
fn backup_has_no_pseudonyms() {
    let d = Dir::new("backup");
    let mut c = db::open(&d.db()).unwrap();
    for who in 0..50 {
        put(&mut c, &batch(TODAY - 1, who, vec![row("A1", 2, 5, 0), row("B1", 4, 5, 0)])).unwrap();
    }
    let live = db::recompute(&mut c, NOW, None).unwrap();
    assert_eq!(live.by_region[0].source_count, 2);
    let dir = d.0.join("backups");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("raw.staging"), "上次崩溃的残留").unwrap();
    std::fs::write(dir.join("notes.db"), "别人的文件").unwrap();
    let mut last = PathBuf::new();
    for week in 0..6 {
        last = db::backup(&mut c, &dir, NOW + week * 7 * 86_400).unwrap();
    }
    let mut names: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    assert_eq!(names.len(), 5, "4 份备份，且不碰别的文件：{names:?}");
    assert_eq!(names[0], "notes.db");
    assert!(!contains(&last, b"RIDMARKER"));
    let b = Connection::open(&last).unwrap();
    assert_eq!(one(&b, "SELECT count(*) FROM probe_raw"), 0);
    assert_eq!(one(&b, "SELECT count(*) FROM report_day"), 0);
    assert!(one(&b, "SELECT count(*) FROM source_probe_daily") > 0);
    assert_eq!(one(&b, "SELECT count(*) FROM snapshot_meta"), 10);
    let ok: String = b.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    assert_eq!(one(&c, "SELECT count(*) FROM report_day"), 50, "主库不受影响");
    drop(b);
    drop(db::open(&last).unwrap()); // 备份可直接作为主库打开
}

#[test]
fn snapshots_persist_and_reuse_etag() {
    let d = Dir::new("snapshot");
    let mut c = db::open(&d.db()).unwrap();
    let empty = db::load_snapshots(&c, NOW).unwrap().0;
    assert!(String::from_utf8_lossy(&empty.by_region[0].plain).contains(r#""sources":[]"#), "空库不塞种子");
    for who in 0..3 {
        put(&mut c, &batch(TODAY - 1, who, vec![row("A1", 2, 5, 0)])).unwrap();
    }
    // 不够公开门槛
    put(&mut c, &batch(TODAY - 1, 9, vec![row("LONELY", 2, 5, 0)])).unwrap();
    let a = db::recompute(&mut c, NOW, Some(&empty)).unwrap();
    let text = String::from_utf8_lossy(&a.by_region[0].plain).into_owned();
    assert!(text.contains("A1") && !text.contains("LONELY"), "{text}");
    assert_ne!(a.by_region[0].etag, empty.by_region[0].etag);

    let b = db::recompute(&mut c, NOW + 60, Some(&a)).unwrap();
    assert_eq!(b.by_region[0].generated_at, NOW, "内容不变沿用旧 generated_at");
    drop(c);
    let c = db::open(&d.db()).unwrap();
    let r = db::load_snapshots(&c, NOW + 999).unwrap().0;
    for g in 0..10 {
        assert_eq!(r.by_region[g].etag, a.by_region[g].etag);
        assert_eq!(r.by_region[g].plain, a.by_region[g].plain);
        assert_eq!(r.by_region[g].source_count, 1);
    }
    c.execute("UPDATE snapshot_meta SET body_gzip = x'00' WHERE region = 0", []).unwrap();
    let (s, broken) = db::load_snapshots(&c, NOW).unwrap();
    assert_eq!((s.by_region[0].source_count, broken), (0, 1), "损坏时退回空快照，并要求重算");
}

// ---------- 审查整改回归 ----------

fn text(c: &Connection, sql: &str) -> Option<String> {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}
/// 日聚合全表，用于逐行比较。
fn daily(c: &Connection) -> Vec<String> {
    c.prepare("SELECT format('%d|%d|%d|%d|%d|%.6f|%.6f|%.6f|%.6f|%s|%d', day, region, source_id, op, reporters,
               ok_w, fail_w, empty_w, challenge_w, p50_ms, devices) FROM source_probe_daily ORDER BY 1").unwrap()
        .query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
}
fn at(day: i64) -> i64 {
    day * 86_400 + 7_200
}
fn published(s: &source_score::snapshot::Snapshots) -> String {
    String::from_utf8_lossy(&s.by_region[0].plain).into_owned()
}

/// P0-2：外部连接持有旧快照时，截断失败必须被识别、记录，并在释放后补偿成功。
#[test]
fn purge_detects_busy_wal_and_recovers() {
    let d = Dir::new("walbusy");
    let mut c = db::open(&d.db()).unwrap();
    db::ingest(&mut c, &batch(TODAY - 8, 8, vec![row("A1", 2, 5, 0)]), TODAY - 7, Budget::default()).unwrap();
    let wal = d.0.join("score.db-wal");
    assert!(contains(&wal, &rid(8)), "前提：伪名在 WAL 里");

    let reader = Connection::open_with_flags(d.db(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    assert_eq!(one(&reader, "SELECT count(*) FROM probe_raw"), 1);

    let e = db::purge(&mut c, NOW).unwrap_err().to_string();
    assert!(e.contains("busy=1"), "{e}");
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw"), 0, "逻辑删除已生效");
    assert_eq!(one(&c, "SELECT last_ok_at FROM job_state WHERE name = 'purge_logical'"), NOW);
    let physical = |c: &Connection, col: &str| -> Option<String> {
        text(c, &format!("SELECT CAST({col} AS TEXT) FROM job_state WHERE name = 'purge_physical'"))
    };
    assert_eq!(physical(&c, "last_ok_at"), None, "没截断就不能算成功");
    assert!(physical(&c, "last_error").unwrap().contains("busy=1"));
    assert!(contains(&wal, &rid(8)), "残留确实还在，错误不是误报");
    assert!(db::purge_physical(&c, NOW + 5).is_err(), "读者未释放，重试仍失败");

    reader.execute_batch("COMMIT").unwrap();
    db::purge_physical(&c, NOW + 10).unwrap();
    assert_eq!(physical(&c, "last_ok_at"), Some((NOW + 10).to_string()));
    assert_eq!(physical(&c, "last_error"), None);
    for f in ["score.db", "score.db-wal"] {
        assert!(!contains(&d.0.join(f), &rid(8)), "{f} 仍残留过期 rid");
    }
}

/// P0-3：导出的每一步，备份目录里都没有伪名；中途停止不留文件。
#[test]
fn backup_never_writes_pseudonyms_even_midway() {
    use std::sync::{atomic::Ordering, Arc};
    let d = Dir::new("midway");
    let mut c = db::open(&d.db()).unwrap();
    for age in 1..=5 {
        for who in 0..20 {
            let b = batch(TODAY - age, who, vec![row("A1", 2, 5, 0), row("B1", 4, 5, 0)]);
            db::ingest(&mut c, &b, TODAY - age + 1, Budget::default()).unwrap();
        }
    }
    db::recompute(&mut c, NOW, None).unwrap();
    let dir = d.0.join("backups");
    let files = || -> Vec<PathBuf> { std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).collect() };

    let mut steps = 0;
    let mut seen_staging = false;
    let mut step = |c: &mut Connection| {
        // 导出期间主库照常写入
        put(c, &batch(TODAY - 1, 1000 + steps, vec![row("A1", 2, 1, 0)])).unwrap();
        for f in files() {
            seen_staging |= f.to_string_lossy().contains("staging");
            assert!(!contains(&f, b"RIDMARKER"), "第 {steps} 步 {f:?} 含伪名");
        }
        steps += 1;
    };
    let mut ctl = db::Ctl { signals: Default::default(), step: &mut step };
    let out = db::backup_with(&mut c, &dir, NOW, &mut ctl).unwrap();
    assert!(steps >= 6 && seen_staging, "{steps}");
    assert_eq!(files(), std::slice::from_ref(&out));
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw WHERE day = 20814"), 40 + i64::from(steps));
    let b = Connection::open(&out).unwrap();
    assert_eq!(one(&b, "SELECT count(*) FROM dirty_day"), 0);
    assert_eq!(one(&b, "SELECT last_ok_at FROM job_state WHERE name = 'raw_complete_from'"), TODAY);
    assert_eq!(daily(&b), daily(&c));

    // 中途收到停止信号：报错、清干净，上一份备份不受影响
    let signals = Arc::new(source_score::Signals::default());
    let s2 = signals.clone();
    let mut n = 0;
    let mut step = |_: &mut Connection| {
        n += 1;
        s2.stopping.store(n == 3, Ordering::Relaxed);
    };
    let mut ctl = db::Ctl { signals, step: &mut step };
    assert!(db::backup_with(&mut c, &dir, NOW + 86_400, &mut ctl).is_err());
    assert_eq!(files(), [out]);
}

/// P0-4：从去敏备份恢复后反复重算，历史聚合与快照不变，新数据照常聚合。
#[test]
fn restore_from_backup_keeps_history() {
    let d = Dir::new("restore");
    let mut c = db::open(&d.db()).unwrap();
    for day in TODAY - 10..TODAY {
        for who in 0..3 {
            let b = batch(day, who, vec![row("A1", 2, 5, 0), row("B1", 4, 5, 1)]);
            db::ingest(&mut c, &b, day + 1, Budget::default()).unwrap();
        }
        db::purge(&mut c, at(day + 1)).unwrap();
    }
    db::recompute(&mut c, NOW, None).unwrap();
    // 备份时恰有待聚合的撤回：备份会先补算，绝不冻结撤回前的旧值
    put(&mut c, &batch(TODAY - 5, 1, vec![])).unwrap();
    let details = |c: &Connection, day: i64| -> (i64, i64) {
        c.query_row("SELECT reporters, CAST(ok_w AS INTEGER) FROM source_probe_daily WHERE day = ? AND op = 2", [day],
                    |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
    };
    assert_eq!(details(&c, TODAY - 5), (3, 15), "前提：主库的聚合还没扣除");
    let saved = db::backup(&mut c, &d.0.join("backups"), NOW).unwrap();
    let live = db::recompute(&mut c, NOW, None).unwrap();
    let want = daily(&c);
    assert_eq!(want.len(), 10 * 4);
    drop(c);
    let b = Connection::open(&saved).unwrap();
    assert_eq!(details(&b, TODAY - 5), (2, 10), "备份里撤回已扣除");
    assert_eq!(details(&b, TODAY - 6), (3, 15));
    assert_eq!(daily(&b), want);
    drop(b);

    let restored = d.0.join("restored.db");
    std::fs::copy(saved, &restored).unwrap();
    let mut c = db::open(&restored).unwrap();
    let (snap, broken) = db::load_snapshots(&c, NOW + 60).unwrap();
    assert_eq!((broken, snap.by_region[0].source_count), (0, 2));
    // 真实启动顺序：先清理，再重算
    db::purge(&mut c, NOW + 60).unwrap();
    for i in 1..=2 {
        let s = db::recompute(&mut c, NOW + i * 3_600, Some(&snap)).unwrap();
        assert_eq!(daily(&c), want, "第 {i} 次重算");
        assert_eq!(details(&c, TODAY - 5), (2, 10), "被撤回的贡献没有随恢复回来");
        assert_eq!(s.by_region[0].etag, live.by_region[0].etag, "快照与原库重算结果一致");
    }

    // 已冻结日期的补报：确认收到但不并入，也不留伪名；撤回同样是空操作
    let late = db::ingest(&mut c, &batch(TODAY - 1, 9, vec![row("A1", 2, 5, 0)]), TODAY, Budget::default()).unwrap();
    assert_eq!((late.accepted, late.dropped.frozen), (0, 1));
    db::ingest(&mut c, &batch(TODAY - 2, 1, vec![]), TODAY, Budget::default()).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM report_day"), 0);
    db::recompute(&mut c, NOW + 3 * 3_600, None).unwrap();
    assert_eq!(daily(&c), want);

    // 恢复当天的数据次日上传，正常聚合
    for who in 0..2 {
        let b = batch(TODAY, who, vec![row("A1", 2, 7, 0)]);
        assert_eq!(db::ingest(&mut c, &b, TODAY + 1, Budget::default()).unwrap().accepted, 1);
    }
    db::purge(&mut c, at(TODAY + 1)).unwrap();
    let s = db::recompute(&mut c, at(TODAY + 1), None).unwrap();
    assert_eq!(one(&c, &format!("SELECT CAST(ok_w AS INTEGER) FROM source_probe_daily WHERE day = {TODAY} AND op = 2")), 14);
    let old: Vec<_> = daily(&c).into_iter().filter(|l| !l.starts_with(&TODAY.to_string())).collect();
    assert_eq!(old, want);
    assert!(published(&s).contains("B1"));
}

/// P1-4：停机 2–6 天后，已接受但未聚合的数据仍能补上。
#[test]
fn accepted_data_survives_long_downtime() {
    for down in 2..=6 {
        let d = Dir::new(&format!("down{down}"));
        let mut c = db::open(&d.db()).unwrap();
        for age in 1..=3 {
            put(&mut c, &batch(TODAY - age, 1, vec![row("A1", 2, 10, 0)])).unwrap();
        }
        drop(c);
        let mut c = db::open(&d.db()).unwrap();
        db::purge(&mut c, at(TODAY + down)).unwrap(); // 启动清理，内部先聚合
        db::recompute(&mut c, at(TODAY + down), None).unwrap();
        assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE op = 2"), 3, "停机 {down} 天");
        assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);
    }
}

/// P1-4：重算连续失败多日后恢复，已接受数据与撤回都补算；脏标记只在成功后清除。
#[test]
fn failed_rollups_are_caught_up() {
    const BREAK: &str = "CREATE TRIGGER broken BEFORE INSERT ON source_probe_daily BEGIN SELECT RAISE(ABORT, 'broken'); END";
    let d = Dir::new("failing");
    let mut c = db::open(&d.db()).unwrap();
    for who in 1..=2 {
        put(&mut c, &batch(TODAY - 1, who, vec![row("A1", 2, 10, 0)])).unwrap();
    }
    db::rollup(&mut c, NOW).unwrap();
    let ok = format!("SELECT CAST(sum(ok_w) AS INTEGER) FROM source_probe_daily WHERE day = {} AND op = 2", TODAY - 1);
    assert_eq!(one(&c, &ok), 20);

    c.execute_batch(BREAK).unwrap();
    put(&mut c, &batch(TODAY - 1, 1, vec![])).unwrap();
    for i in 1..=5 {
        db::ingest(&mut c, &batch(TODAY - 1 + i, 5, vec![row("A1", 2, 3, 0)]), TODAY + i, Budget::default()).unwrap();
        assert!(db::recompute(&mut c, at(TODAY + i), None).is_err());
        db::purge(&mut c, at(TODAY + i)).unwrap(); // 聚合失败不妨碍清理
        assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 1 + i);
        assert_eq!(one(&c, &ok), 20, "失败的聚合整体回滚");
    }
    c.execute_batch("DROP TRIGGER broken").unwrap();
    db::rollup(&mut c, at(TODAY + 5)).unwrap();
    assert_eq!(one(&c, &ok), 10, "撤回已扣除");
    assert_eq!(one(&c, "SELECT count(DISTINCT day) FROM source_probe_daily"), 6);
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);

    // 撤回后一直聚合不了，直到原始行过期：宁可丢掉整天，也不继续发布含已撤回贡献的聚合
    c.execute_batch(BREAK).unwrap();
    put(&mut c, &batch(TODAY - 1, 2, vec![])).unwrap();
    db::purge(&mut c, at(TODAY + 7)).unwrap();
    let n = format!("SELECT count(*) FROM source_probe_daily WHERE day = {}", TODAY - 1);
    assert_eq!(one(&c, &n), 0);
    assert_eq!(one(&c, "SELECT count(DISTINCT day) FROM source_probe_daily"), 5, "其他日期不受影响");
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);
}

/// P0-B：聚合一直失败时，备份剔除待聚合的日子，其余照常；绝不带出撤回前的旧值。
#[test]
fn backup_leaves_out_days_it_cannot_settle() {
    let d = Dir::new("unsettled");
    let mut c = db::open(&d.db()).unwrap();
    for age in 1..=3 {
        for who in 0..3 {
            put(&mut c, &batch(TODAY - age, who, vec![row("A1", 2, 5, 0)])).unwrap();
        }
    }
    db::recompute(&mut c, NOW, None).unwrap();
    c.execute_batch("CREATE TRIGGER broken BEFORE INSERT ON source_probe_daily BEGIN SELECT RAISE(ABORT, 'broken'); END").unwrap();
    put(&mut c, &batch(TODAY - 2, 1, vec![])).unwrap();
    let saved = db::backup(&mut c, &d.0.join("backups"), NOW).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 1, "主库的登记不受影响");
    assert_eq!(one(&c, "SELECT count(DISTINCT day) FROM source_probe_daily"), 3);
    drop(c);
    let mut c = db::open(&saved).unwrap();
    db::purge(&mut c, NOW + 60).unwrap();
    db::recompute(&mut c, NOW + 60, None).unwrap();
    let days = "SELECT group_concat(day) FROM (SELECT DISTINCT day FROM source_probe_daily ORDER BY day)";
    assert_eq!(text(&c, days).unwrap(), format!("{},{}", TODAY - 3, TODAY - 1));
}

/// 登记一台无数据的设备，把某日的行数估计抬高，迫使聚合分步。
fn inflate(c: &Connection, day: i64, rows: i64) {
    c.execute("INSERT INTO report_day VALUES (?, ?, ?, 1, zeroblob(32))", rusqlite::params![day, rid(u32::MAX), rows]).unwrap();
}

/// P1-A：分步聚合期间同一设备整批换到另一地区，既不重复计数也不漏算，来源不会因此误达门槛。
#[test]
fn region_move_during_sliced_rollup_is_atomic() {
    for (from, to) in [(1, 9), (9, 1)] {
        let d = Dir::new(&format!("move{from}{to}"));
        let mut c = db::open(&d.db()).unwrap();
        // 同一台设备两天各报一次：单日 1 台、累计 2 设备日，差一次重复计数就会误达门槛
        for age in [1, 2] {
            let mut b = batch(TODAY - age, 1, vec![row("SOLO", 2, 5, 0)]);
            b.region = from;
            put(&mut c, &b).unwrap();
        }
        inflate(&c, TODAY - 1, 1_000_000);
        let mut moved = false;
        let mut step = |c: &mut Connection| {
            // 第一次让出时，昨天的地区 1 已算完、地区 9 还没算
            if !moved && one(c, &format!("SELECT count(*) FROM dirty_day WHERE day = {}", TODAY - 2)) == 0
                && one(c, "SELECT count(*) FROM temp.daily_stage") == i64::from(from == 1) * 2 {
                let mut b = batch(TODAY - 1, 1, vec![row("SOLO", 2, 6, 0)]);
                b.region = to;
                put(c, &b).unwrap();
                moved = true;
            }
            assert!(one(c, &format!("SELECT coalesce(sum(devices), 0) FROM source_probe_daily WHERE day = {}", TODAY - 1)) <= 1);
        };
        let mut ctl = db::Ctl { signals: Default::default(), step: &mut step };
        let s = db::recompute_with(&mut c, NOW, None, &mut ctl).unwrap();
        assert!(moved);
        let got = format!("SELECT group_concat(region || ':' || devices || ':' || reporters) FROM source_probe_daily WHERE day = {} AND op = 0", TODAY - 1);
        assert_eq!(text(&c, &got).unwrap(), format!("{to}:1:1"), "{from} -> {to}");
        assert_eq!(one(&c, "SELECT qualified FROM source"), 0);
        assert!(!published(&s).contains("SOLO"));
        assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0, "重来一次后算完");
    }
}

/// P1-A：写入一直插队时，大日子整天保持旧聚合与登记，不进备份；行数不多的日子最后不让出，保证算完。
#[test]
fn constantly_changing_day_is_never_half_published() {
    for (rows, finishes) in [(1_000_000, false), (50_000, true)] {
        let d = Dir::new(&format!("busy{rows}"));
        let mut c = db::open(&d.db()).unwrap();
        for age in [1, 2] {
            let mut b = batch(TODAY - age, 1, vec![row("SOLO", 2, 5, 0)]);
            b.region = 1;
            put(&mut c, &b).unwrap();
        }
        db::recompute(&mut c, NOW, None).unwrap();
        let before = daily(&c);
        inflate(&c, TODAY - 1, rows);
        let mut b = batch(TODAY - 1, 1, vec![row("SOLO", 2, 6, 0)]);
        b.region = 9;
        put(&mut c, &b).unwrap();
        let mut n = 100;
        let mut step = |c: &mut Connection| {
            n += 1;
            let mut b = batch(TODAY - 1, n, vec![row("OTHER", 2, 5, 0)]);
            b.region = 1 + (n % 9) as u8;
            put(c, &b).unwrap();
        };
        let mut ctl = db::Ctl { signals: Default::default(), step: &mut step };
        db::recompute_with(&mut c, NOW, None, &mut ctl).unwrap();
        assert_eq!(one(&c, "SELECT qualified FROM source WHERE name = 'SOLO'"), 0);
        let solo = "SELECT group_concat(region || ':' || devices) FROM source_probe_daily JOIN source ON id = source_id
                    WHERE name = 'SOLO' AND op = 0 AND day = 20814";
        assert_eq!(text(&c, solo).unwrap(), if finishes { "9:1" } else { "1:1" });
        assert_eq!(daily(&c) == before, !finishes);
        assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 1, "评分期间的写入，或没算完的变更，仍有登记");

        let mut ctl = db::Ctl { signals: Default::default(), step: &mut step };
        let saved = db::backup_with(&mut c, &d.0.join("backups"), NOW, &mut ctl).unwrap();
        let b = Connection::open(saved).unwrap();
        assert_eq!(one(&b, "SELECT count(DISTINCT day) FROM source_probe_daily"), if finishes { 2 } else { 1 });
        drop(b);
        // 安静下来后照常算完
        db::rollup(&mut c, NOW).unwrap();
        assert_eq!(text(&c, solo).unwrap(), "9:1");
        assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);
    }
}

/// P1-B：刚达门槛、尚未评分标记的来源不会被冷门清理误删；仍有待聚合变更的也先留着。
#[test]
fn cold_purge_rechecks_the_gate() {
    let d = Dir::new("coldgate");
    let mut c = db::open(&d.db()).unwrap();
    let first = TODAY - 20;
    db::ingest(&mut c, &batch(first, 1, ["WARM", "COLD", "PENDING"].map(|s| row(s, 2, 5, 0)).to_vec()), first + 1, Budget::default()).unwrap();
    db::purge(&mut c, at(first + 1)).unwrap();
    db::recompute(&mut c, NOW - 3_600, None).unwrap();
    // 上次评分之后才收到足够的健康设备
    for who in 1..=3 {
        put(&mut c, &batch(TODAY - 1, who, vec![row("WARM", 2, 5, 0)])).unwrap();
    }
    let mixed = batch(TODAY - 2, 5, vec![row("COLD", 2, 5, 0), row("WARM", 2, 5, 0)]);
    assert_eq!(put(&mut c, &mixed).unwrap().accepted, 2);
    assert_eq!(one(&c, "SELECT sum(qualified) FROM source"), 0, "前提：评分还没标记");
    // PENDING 的新数据所在日期聚合不了
    let day = TODAY - 3;
    put(&mut c, &batch(day, 6, vec![row("PENDING", 2, 5, 0)])).unwrap();
    c.execute_batch(&format!("CREATE TRIGGER broken BEFORE INSERT ON source_probe_daily WHEN NEW.day = {day}
                              BEGIN SELECT RAISE(ABORT, 'broken'); END")).unwrap();
    // 逐日顺序聚合，最早的失败会挡住后面的，因此先单独算完后两天
    c.execute(&format!("UPDATE dirty_day SET day = day + 1000 WHERE day = {day}"), []).unwrap();
    db::rollup(&mut c, NOW).unwrap();
    c.execute(&format!("UPDATE dirty_day SET day = day - 1000 WHERE day = {day} + 1000"), []).unwrap();
    db::purge(&mut c, NOW).unwrap();

    let left = "SELECT group_concat(name || qualified) FROM (SELECT * FROM source ORDER BY name)";
    assert_eq!(text(&c, left).unwrap(), "PENDING0,WARM1");
    // 被删行的幂等记录同步更新，日期登记重算
    let hanging = "SELECT count(*) FROM report_day r WHERE row_count <>
                   (SELECT count(*) FROM probe_raw p WHERE p.day = r.day AND p.rid = r.rid)";
    assert_eq!(one(&c, hanging), 0);
    let again = put(&mut c, &mixed).unwrap();
    assert_eq!((again.accepted, again.dropped.budget), (1, 1), "重试答复与库中实际行数一致");
    assert_eq!(one(&c, &format!("SELECT count(*) FROM dirty_day WHERE day = {}", TODAY - 2)), 1);
    assert!(!c.prepare("PRAGMA foreign_key_check").unwrap().exists([]).unwrap());

    c.execute_batch("DROP TRIGGER broken").unwrap();
    let s = db::recompute(&mut c, NOW, None).unwrap();
    assert!(published(&s).contains("WARM"));
    // PENDING 的数据算完后仍不达标，这次才清掉
    db::purge(&mut c, NOW).unwrap();
    assert_eq!(text(&c, left).unwrap(), "WARM1");
    assert_eq!(one(&c, hanging), 0);
}

/// 数据多的日子按地区分步聚合：结果与一次算完相同；期间插入的写入使该日重算，不会被漏掉。
#[test]
fn sliced_rollup_matches_and_keeps_concurrent_changes() {
    let d = Dir::new("sliced");
    let mut c = db::open(&d.db()).unwrap();
    for who in 0..60 {
        let mut b = batch(TODAY - 1, who, vec![row("A1", 2, 5, 1), row("B1", 4, 3, 0), row("C1", 1, i64::from(who % 2), 9)]);
        b.region = 1 + (who % 9) as u8;
        put(&mut c, &b).unwrap();
    }
    db::rollup(&mut c, NOW).unwrap();
    let whole = daily(&c);
    // 把登记的行数改大，迫使同样的数据走分步路径
    c.execute("UPDATE report_day SET row_count = 1000000", []).unwrap();
    c.execute(&format!("INSERT INTO dirty_day (day) VALUES ({})", TODAY - 1), []).unwrap();
    let mut steps = 0;
    let mut step = |c: &mut Connection| {
        steps += 1;
        if steps == 5 {
            let mut late = batch(TODAY - 1, 999, vec![row("A1", 2, 5, 0)]);
            late.region = 1; // 该地区已经算过
            put(c, &late).unwrap();
        }
    };
    let mut ctl = db::Ctl { signals: Default::default(), step: &mut step };
    db::recompute_with(&mut c, NOW, None, &mut ctl).unwrap();
    assert!(steps >= 9, "{steps}");
    let others = |v: Vec<String>| v.into_iter().filter(|l| !l.starts_with(&format!("{}|1|1|", TODAY - 1))).collect::<Vec<_>>();
    assert_eq!(others(daily(&c)), others(whole), "除后来的设备所在的地区 1、A1 外都不变");
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);
    let n = "SELECT reporters FROM source_probe_daily WHERE region = 1 AND op = 2";
    assert_eq!(one(&c, n), 8, "7 台加后来的 1 台");
}

/// P1-5：故障设备的零星成功既不进热度，也不能帮来源凑够公开门槛。
#[test]
fn sick_devices_cannot_open_the_gate() {
    let d = Dir::new("sickgate");
    let mut c = db::open(&d.db()).unwrap();
    // 每天 1 台健康设备 + 3 台故障设备；后者在 TARGET 上有成功，其余 4 个来源全挂
    for age in 1..=3 {
        put(&mut c, &batch(TODAY - age, 1, vec![row("TARGET", 2, 5, 0)])).unwrap();
        for who in 10..13 {
            let mut rows = vec![row("TARGET", 2, 5, 0), row("TARGET", 4, 5, 0)];
            rows.extend(["F1", "F2", "F3", "F4"].map(|s| row(s, 2, 0, 9)));
            put(&mut c, &batch(TODAY - age, who, rows)).unwrap();
        }
        // 两台健康设备只贡献了不同的 op，并集是 2 人
        put(&mut c, &batch(TODAY - age, 20, vec![row("UNION", 1, 5, 0)])).unwrap();
        put(&mut c, &batch(TODAY - age, 21, vec![row("UNION", 3, 5, 0)])).unwrap();
    }
    let s = db::recompute(&mut c, NOW, None).unwrap();
    let seen = |name: &str| -> Vec<(i64, i64)> {
        c.prepare("SELECT reporters, devices FROM source_probe_daily JOIN source ON id = source_id WHERE name = ? AND op = 0").unwrap()
            .query_map([name], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap()
    };
    assert_eq!(seen("TARGET"), [(1, 1); 3]);
    assert_eq!(seen("UNION"), [(0, 2); 3], "搜索与章节不算热度，但算独立设备");
    assert!(seen("F1").is_empty());
    let text = published(&s);
    assert!(!text.contains("TARGET") && text.contains("UNION"), "{text}");
}

/// P1-1：每日与总量预算只挡新来源；预算计数跨重启保留。
#[test]
fn source_budget_blocks_only_new_sources() {
    let d = Dir::new("budget");
    let mut c = db::open(&d.db()).unwrap();
    let budget = Budget { total: 5, per_day: 3 };
    let names = |v: &[&str]| v.iter().map(|s| row(s, 2, 5, 0)).collect::<Vec<_>>();
    let first = batch(TODAY - 1, 1, names(&["S1", "S2", "S3", "S4"]));
    let a = db::ingest(&mut c, &first, TODAY, budget).unwrap();
    assert_eq!((a.accepted, a.dropped.budget), (3, 1));
    assert_eq!(db::ingest(&mut c, &first, TODAY, budget).unwrap(), a, "重试得到同样的答复");
    drop(c);
    let mut c = db::open(&d.db()).unwrap();
    // 当日预算已尽：旧来源照写，新来源丢弃，撤回照常
    let a = db::ingest(&mut c, &batch(TODAY - 1, 2, names(&["S1", "S9"])), TODAY, budget).unwrap();
    assert_eq!((a.accepted, a.dropped.budget), (1, 1));
    db::ingest(&mut c, &batch(TODAY - 1, 1, vec![]), TODAY, budget).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw"), 1);
    // 次日恢复，但到总量 5 为止
    let a = db::ingest(&mut c, &batch(TODAY, 3, names(&["S5", "S6", "S7", "S2"])), TODAY + 1, budget).unwrap();
    assert_eq!((a.accepted, a.dropped.budget), (3, 1));
    assert_eq!(one(&c, "SELECT count(*) FROM source"), 5);
}

/// P1-1：高基数假来源长期涌入，字典、日聚合都停在上界内，过期后腾出位置，正常来源不受影响。
#[test]
fn high_cardinality_flood_stays_bounded() {
    let d = Dir::new("cardinality");
    let mut c = db::open(&d.db()).unwrap();
    let budget = Budget { total: 1_000, per_day: 50 };
    let mut peak = 0;
    let mut last = 0;
    for day in TODAY - 60..TODAY {
        for who in 0..3 {
            db::ingest(&mut c, &batch(day, who, vec![row("REAL", 2, 5, 0)]), day + 1, budget).unwrap();
        }
        // 每天 4 台设备各报 200 个从没见过的名字
        for who in 10..14 {
            let rows = (0..200).map(|i| row(&format!("FAKE_{day}_{who}_{i}"), 2, 5, 0)).collect();
            db::ingest(&mut c, &batch(day, who, rows), day + 1, budget).unwrap();
        }
        db::recompute(&mut c, at(day + 1), None).unwrap();
        db::purge(&mut c, at(day + 1)).unwrap();
        last = one(&c, "SELECT count(*) FROM source");
        peak = peak.max(last);
    }
    // 50/天 × (14 天冷却 + 首见日 + 界限日) 即为稳态上界，远低于总量 1,000
    assert!(peak <= 50 * (db::COLD_DAYS + 2) + 1, "{peak}");
    assert!(last >= 50 * db::COLD_DAYS, "仍在接纳新来源：{last}");
    assert!(one(&c, "SELECT count(*) FROM source_probe_daily") <= 2 * last + 60 * 2);
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily JOIN source ON id = source_id WHERE name = 'REAL' AND op = 2"), 60);
    assert!(!c.prepare("PRAGMA foreign_key_check").unwrap().exists([]).unwrap());

    // 重算停摆时无从判断冷门，不清理
    db::purge(&mut c, at(TODAY + 5)).unwrap();
    let kept = one(&c, "SELECT count(*) FROM source");
    assert_eq!(kept, last);
}

/// P2-6：缺省 adult 不改动已有标记，显式值才更新。
#[test]
fn missing_adult_flag_keeps_existing_mark() {
    let d = Dir::new("adult");
    let mut c = db::open(&d.db()).unwrap();
    let mut who = 0;
    let mut report = |c: &mut Connection, adult| {
        who += 1;
        put(c, &batch(TODAY - 1, who, vec![Row { adult, ..row("A1", 2, 5, 0) }])).unwrap();
        one(c, "SELECT adult FROM source")
    };
    let got = [None, Some(true), None, Some(false), None].map(|a| report(&mut c, a));
    assert_eq!(got, [0, 1, 1, 0, 0]);
}

/// P2-5：恢复快照时逐项校验，任何不符都丢弃并要求重算。
#[test]
fn tampered_snapshots_are_rejected() {
    use std::io::Write;
    let d = Dir::new("tamper");
    let mut c = db::open(&d.db()).unwrap();
    for who in 0..3 {
        put(&mut c, &batch(TODAY - 1, who, vec![row("A1", 2, 5, 0)])).unwrap();
    }
    let good = db::recompute(&mut c, NOW, None).unwrap();
    let gzip = |data: &[u8]| {
        let mut w = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        w.write_all(data).unwrap();
        w.finish().unwrap()
    };
    let e = &good.by_region[0];
    let text = published(&good);
    let restore = |region, hash, at, count, gz: &[u8]| source_score::snapshot::restore(region, hash, at, count, gz);
    assert_eq!(restore(0, e.hash, e.generated_at, 1, &e.gzip).unwrap().plain, e.plain);
    let edited = |from: &str, to: &str| {
        assert!(text.contains(from));
        gzip(text.replacen(from, to, 1).as_bytes())
    };
    let bad: [(&str, Result<_, _>); 9] = [
        ("解压炸弹", restore(0, e.hash, e.generated_at, 1, &gzip(&vec![b' '; 50 << 20]))),
        ("内容被改", restore(0, e.hash, e.generated_at, 1, &edited("A1", "A2"))),
        ("schema", restore(0, e.hash, e.generated_at, 1, &edited("\"schema\":1", "\"schema\":2"))),
        ("哈希", restore(0, [0; 32], e.generated_at, 1, &e.gzip)),
        ("地区", restore(1, e.hash, e.generated_at, 1, &e.gzip)),
        ("条数", restore(0, e.hash, e.generated_at, 2, &e.gzip)),
        ("时间", restore(0, e.hash, e.generated_at + 1, 1, &e.gzip)),
        ("截断", restore(0, e.hash, e.generated_at, 1, &e.gzip[..e.gzip.len() / 2])),
        ("非 JSON", restore(0, e.hash, e.generated_at, 1, &gzip(b"{"))),
    ];
    for (name, r) in bad {
        assert!(r.is_err(), "{name}");
    }
    c.execute("UPDATE snapshot_meta SET sha256 = x'00' WHERE region = 3", []).unwrap();
    let (s, broken) = db::load_snapshots(&c, NOW).unwrap();
    assert_eq!((broken, s.by_region[3].source_count, s.by_region[0].source_count), (1, 0, 1));
}

/// 旧版（schema 1）数据库与旧版去敏备份都能安全升级。
#[test]
fn migrates_version_1_databases() {
    let d = Dir::new("migrate");
    let v1 = |name: &str, sql: &str| {
        let p = d.0.join(name);
        let c = Connection::open(&p).unwrap();
        c.execute_batch(include_str!("../migrations/0001.sql")).unwrap();
        c.execute_batch(&format!(
            "INSERT INTO source VALUES (1, 'A1', 1, 0, {0} - 30), (2, 'B1', 1, 0, {0} - 30);
             INSERT INTO source_probe_daily VALUES
               ({0} - 1, 2, 1, 0, 9, 0, 0, 0, 0, NULL), ({0} - 1, 2, 1, 2, 3, 15, 0, 0, 0, 900),
               ({0} - 2, 2, 2, 0, 9, 0, 0, 0, 0, NULL), ({0} - 2, 2, 2, 1, 1, 15, 0, 0, 0, 900);
             INSERT INTO job_state VALUES ('purge', {1}, NULL), ('recompute', {1}, NULL), ('rollup_dirty_from', {0} - 3, NULL);
             {sql}", TODAY, NOW)).unwrap();
        drop(c);
        db::open(&p).unwrap()
    };
    // 旧备份：没有原始行，全部冻结
    let mut c = v1("backup.db", "");
    assert_eq!(one(&c, "SELECT last_ok_at FROM job_state WHERE name = 'raw_complete_from'"), TODAY);
    assert_eq!(one(&c, "SELECT group_concat(qualified, '') = '10' FROM source"), 1);
    let before = daily(&c);
    db::purge(&mut c, NOW).unwrap();
    db::recompute(&mut c, NOW, None).unwrap();
    assert!(daily(&c).iter().all(|l| before.contains(l)));
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE source_id = 1"), 2);

    // 在用的库：原始行所在日期全部重算
    let raw = format!("INSERT INTO probe_raw VALUES ({0} - 1, randomblob(16), 1, 2, 2, 7, 0, 0, 0, 900, NULL);
                       INSERT INTO report_day SELECT day, rid, 1, 1, x'00' FROM probe_raw;", TODAY);
    let mut c = v1("live.db", &raw);
    assert_eq!(one(&c, "SELECT last_ok_at FROM job_state WHERE name = 'raw_complete_from'"), TODAY - 7);
    db::rollup(&mut c, NOW).unwrap();
    assert_eq!(one(&c, &format!("SELECT devices FROM source_probe_daily WHERE day = {} - 1 AND op = 0", TODAY)), 1);

    // P1-C：升级前连续撤回多日，原始行全部清空，旧标记只记着最早一天
    let wiped = "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < 6)
                   INSERT INTO source_probe_daily SELECT {T} - i, 3, 1, k.op, 3, 15, 0, 0, 0, 900
                   FROM n, (SELECT 0 AS op UNION ALL SELECT 2) k;
                 INSERT INTO report_day SELECT DISTINCT day, randomblob(16), 0, 1, x'00' FROM source_probe_daily WHERE region = 3;
                 UPDATE job_state SET last_ok_at = {T} - 6 WHERE name = 'rollup_dirty_from';";
    let wiped = wiped.replace("{T}", &TODAY.to_string());
    let mut c = v1("withdrawn.db", &wiped);
    assert_eq!(one(&c, "SELECT count(*) FROM probe_raw"), 0);
    let marked = "SELECT group_concat(day - 20815) FROM (SELECT day FROM dirty_day WHERE withdrawn = 1 ORDER BY day)";
    // 昨天有聚合却没有任何 report_day，是备份带来的冻结历史，不登记
    assert_eq!(text(&c, marked).unwrap(), "-6,-5,-4,-3,-2");
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE region = 3"), 10);
    db::recompute(&mut c, NOW, None).unwrap();
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily WHERE region = 3"), 0, "每一天的旧贡献都已扣除");
    assert_eq!(one(&c, "SELECT count(*) FROM source_probe_daily"), 2, "冻结历史保留");
    assert_eq!(one(&c, "SELECT count(*) FROM dirty_day"), 0);
}
