//! 数据库层：接收、幂等、配额、撤回、聚合、清理、备份、快照恢复。
use rusqlite::Connection;
use source_score::db::{self, IngestError};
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
    Row { source: source.into(), medium: 1, op, adult: false, ok, fail, empty: 0, challenge: 0,
          p50: (ok > 0).then_some(1000), p90: None }
}
fn batch(day: i64, who: u32, rows: Vec<Row>) -> Batch {
    let body_hash = sha256(format!("{day}{who}{rows:?}").as_bytes());
    Batch { day, rid: rid(who), region: 2, withdraw: rows.is_empty(), submitted: rows.len() as u32,
            rows, dropped: Dropped::default(), body_hash }
}
fn put(c: &mut Connection, b: &Batch) -> Result<Accepted, IngestError> {
    db::ingest(c, b, TODAY)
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
                   ("journal_size_limit", 16_777_216), ("user_version", 1), ("secure_delete", 1)] {
        assert_eq!(one(&c, &format!("PRAGMA {k}")), v, "{k}");
    }
    let mode: String = c.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    assert_eq!(mode, "wal");
    // mmap_size 为 0，或编译时已禁用而不返回行
    let mmap: Option<i64> = c.query_row("PRAGMA mmap_size", [], |r| r.get(0)).ok();
    assert_eq!(mmap.unwrap_or(0), 0);
    drop(c);
    drop(db::open(&d.db()).unwrap()); // 再次打开不重复迁移
    Connection::open(d.db()).unwrap().pragma_update(None, "user_version", 2).unwrap();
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
        db::ingest(&mut c, &batch(old, who, vec![row("A1", 2, 10, 0)]), old + 1).unwrap();
    }
    db::rollup(&mut c, (old + 1) * 86_400).unwrap();
    let ok = format!("SELECT CAST(sum(ok_w) AS INTEGER) FROM source_probe_daily WHERE day = {old} AND op = 2");
    assert_eq!(one(&c, &ok), 30);

    put(&mut c, &batch(old, 2, vec![])).unwrap();
    db::rollup(&mut c, NOW).unwrap();
    assert_eq!(one(&c, &ok), 20);
    assert_eq!(one(&c, "SELECT reporters FROM source_probe_daily WHERE op = 0"), 2);
    assert_eq!(one(&c, "SELECT count(*) FROM job_state WHERE name = 'rollup_dirty_from'"), 0);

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
        db::ingest(&mut c, &batch(day, age as u32, vec![row("A1", 2, 5, 0)]), day + 1).unwrap();
        db::rollup(&mut c, (day + 1) * 86_400).unwrap();
    }
    // 早已无引用的来源会被删掉，仍有聚合的保留
    c.execute("INSERT INTO source VALUES (99, 'GONE', 1, 0, 1)", []).unwrap();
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
        last = db::backup(&c, &dir, NOW + week * 7 * 86_400).unwrap();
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
    let empty = db::load_snapshots(&c, NOW).unwrap();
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
    let r = db::load_snapshots(&c, NOW + 999).unwrap();
    for g in 0..10 {
        assert_eq!(r.by_region[g].etag, a.by_region[g].etag);
        assert_eq!(r.by_region[g].plain, a.by_region[g].plain);
        assert_eq!(r.by_region[g].source_count, 1);
    }
    c.execute("UPDATE snapshot_meta SET body_gzip = x'00' WHERE region = 0", []).unwrap();
    assert_eq!(db::load_snapshots(&c, NOW).unwrap().by_region[0].source_count, 0, "损坏时退回空快照");
}
