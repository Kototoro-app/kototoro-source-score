-- 设计稿 3.1，逐字落地。日期统一存为 Unix 纪元日。
PRAGMA auto_vacuum = INCREMENTAL;
PRAGMA journal_mode = WAL;
BEGIN;

-- 来源字典。原始与聚合表只存整数 ID
CREATE TABLE source (
  id     INTEGER PRIMARY KEY,
  name   TEXT    NOT NULL CHECK (length(name) BETWEEN 1 AND 96),
  medium INTEGER NOT NULL CHECK (medium BETWEEN 1 AND 3),
  adult  INTEGER NOT NULL DEFAULT 0 CHECK (adult IN (0, 1)),
  first_day INTEGER NOT NULL,
  UNIQUE (name, medium)
) STRICT;

-- 原始日探针，含按日伪名，7 天硬过期
CREATE TABLE probe_raw (
  day       INTEGER NOT NULL,
  rid       BLOB    NOT NULL CHECK (length(rid) = 16),
  source_id INTEGER NOT NULL REFERENCES source(id),
  op        INTEGER NOT NULL CHECK (op BETWEEN 1 AND 4),
  region    INTEGER NOT NULL CHECK (region BETWEEN 1 AND 9),
  ok        INTEGER NOT NULL CHECK (ok        BETWEEN 0 AND 500),
  fail      INTEGER NOT NULL CHECK (fail      BETWEEN 0 AND 500),
  empty     INTEGER NOT NULL CHECK (empty     BETWEEN 0 AND ok),
  challenge INTEGER NOT NULL CHECK (challenge BETWEEN 0 AND 500),
  p50_ms    INTEGER CHECK (p50_ms BETWEEN 1 AND 120000),
  p90_ms    INTEGER CHECK (p90_ms BETWEEN p50_ms AND 120000),
  PRIMARY KEY (day, rid, source_id, op)
) STRICT, WITHOUT ROWID;

-- 每个伪名每天的写入配额与幂等状态，7 天硬过期
CREATE TABLE report_day (
  day       INTEGER NOT NULL,
  rid       BLOB    NOT NULL CHECK (length(rid) = 16),
  row_count INTEGER NOT NULL,
  writes    INTEGER NOT NULL DEFAULT 1,
  body_hash BLOB    NOT NULL,
  PRIMARY KEY (day, rid)
) STRICT, WITHOUT ROWID;

-- 无伪名日聚合，保留 400 天
CREATE TABLE source_probe_daily (
  day         INTEGER NOT NULL,
  region      INTEGER NOT NULL,
  source_id   INTEGER NOT NULL REFERENCES source(id),
  op          INTEGER NOT NULL CHECK (op BETWEEN 0 AND 4),
  reporters   INTEGER NOT NULL,
  ok_w        REAL    NOT NULL,
  fail_w      REAL    NOT NULL,
  empty_w     REAL    NOT NULL,
  challenge_w REAL    NOT NULL,
  p50_ms      INTEGER,
  PRIMARY KEY (day, region, source_id, op)
) STRICT, WITHOUT ROWID;
CREATE INDEX source_probe_daily_source ON source_probe_daily(source_id, day);

-- 已发布快照，供重启后立即恢复
CREATE TABLE snapshot_meta (
  region       INTEGER PRIMARY KEY,
  algo         INTEGER NOT NULL,
  generated_at INTEGER NOT NULL,
  source_count INTEGER NOT NULL,
  sha256       BLOB    NOT NULL,
  body_gzip    BLOB    NOT NULL
) STRICT;

-- 接收情况计数，无任何标识
CREATE TABLE ingest_stat_daily (
  day    INTEGER NOT NULL,
  reason TEXT    NOT NULL,
  count  INTEGER NOT NULL,
  PRIMARY KEY (day, reason)
) STRICT, WITHOUT ROWID;

-- 后台任务状态
CREATE TABLE job_state (
  name TEXT PRIMARY KEY, last_ok_at INTEGER, last_error TEXT
) STRICT, WITHOUT ROWID;
PRAGMA user_version = 1;
COMMIT;
