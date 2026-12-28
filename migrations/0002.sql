-- 审查整改：健康设备去重人数、来源资格标记、逐日脏标记、原始数据完整起始日。
BEGIN IMMEDIATE;

-- 是否曾达到公开门槛。从未达到的冷门来源会被提前清理（见 purge.sql）
ALTER TABLE source ADD COLUMN qualified INTEGER NOT NULL DEFAULT 0 CHECK (qualified IN (0, 1));

-- 仅 op = 0 行有意义：当日有任何有效证据的健康设备去重人数，公开门槛只看它
ALTER TABLE source_probe_daily ADD COLUMN devices INTEGER NOT NULL DEFAULT 0;

-- 原始数据已变更、尚未成功聚合的日期。与写入同事务登记，聚合成功才删除。
-- changes 每次变更加一：聚合分步进行，期间又有写入时计数会变，标记因此保留到下次
CREATE TABLE dirty_day (
  day       INTEGER PRIMARY KEY,
  withdrawn INTEGER NOT NULL DEFAULT 0 CHECK (withdrawn IN (0, 1)),
  changes   INTEGER NOT NULL DEFAULT 1
) STRICT;

-- 只有每日清理用得到这个索引，而每次聚合都要为它随机改写上万个索引页：
-- 1 万来源、160 万行时单日聚合因此从约 0.3 秒变成约 2 秒，期间写入全部排队。清理改为扫描一遍即可
DROP INDEX source_probe_daily_source;

-- 以下只对已有数据的旧库起作用。
-- 旧聚合没有健康设备并集人数，取各 op 人数最大值（只会偏严）；旧热度可能混入故障设备，以此封顶
INSERT INTO source_probe_daily (day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices)
SELECT day, region, source_id, 0, 0, 0, 0, 0, 0, NULL, max(reporters)
FROM source_probe_daily WHERE op > 0 GROUP BY day, region, source_id
ON CONFLICT (day, region, source_id, op) DO UPDATE SET
  devices = excluded.devices, reporters = min(reporters, excluded.devices);
DELETE FROM source_probe_daily WHERE op = 0 AND devices = 0;

UPDATE source SET qualified = 1 WHERE id IN (
  SELECT source_id FROM (
    SELECT source_id, day, sum(devices) AS n FROM source_probe_daily WHERE op = 0 GROUP BY source_id, day
  ) GROUP BY source_id HAVING max(n) >= 2 AND sum(n) >= 3
);

-- job_state 特殊行：last_ok_at 存「原始表完整的最早纪元日」，不是时间戳。
-- 没有任何原始数据却有聚合，说明来自去敏备份，已有聚合全部冻结
INSERT INTO job_state (name, last_ok_at) SELECT 'raw_complete_from',
  CASE WHEN EXISTS (SELECT 1 FROM report_day) OR EXISTS (SELECT 1 FROM probe_raw)
       THEN (SELECT last_ok_at / 86400 - 7 FROM job_state WHERE name = 'purge')
       ELSE (SELECT max(day) + 1 FROM source_probe_daily) END;

-- 旧版没有完整登记脏日期，全部重算一遍。只看 probe_raw 不够：整天都被撤回时那里已没有行，
-- 但 report_day 仍留着撤回者的幂等记录（row_count = 0）
INSERT INTO dirty_day (day, withdrawn) SELECT day, min(row_count) = 0 FROM report_day GROUP BY day;
INSERT INTO dirty_day (day) SELECT DISTINCT day FROM probe_raw WHERE true ON CONFLICT (day) DO NOTHING;
-- 旧标记只记最早的脏日期，含义是「从这天起都要重算」，因此登记到最新有数据的日期为止。
-- 例外：原始范围内有聚合却没有任何 report_day 的日子，只可能是去敏备份带来的冻结历史，重算会把它清空。
-- 整库都来自去敏备份时没有 report_day，一天也不登记
WITH RECURSIVE bound(lo, hi) AS (
  SELECT max(d.last_ok_at, coalesce(c.last_ok_at, d.last_ok_at)),
         (SELECT max(day) FROM (SELECT max(day) AS day FROM report_day UNION ALL SELECT max(day) FROM probe_raw
                                UNION ALL SELECT max(day) FROM source_probe_daily))
  FROM job_state d JOIN job_state c ON c.name = 'raw_complete_from'
  WHERE d.name = 'rollup_dirty_from' AND d.last_ok_at IS NOT NULL AND EXISTS (SELECT 1 FROM report_day)
), span(day) AS (
  SELECT lo FROM bound WHERE lo <= hi
  UNION ALL SELECT day + 1 FROM span, bound WHERE day < hi
)
INSERT INTO dirty_day (day, withdrawn)
  SELECT day, 1 FROM span
  WHERE EXISTS (SELECT 1 FROM report_day r WHERE r.day = span.day)
     OR EXISTS (SELECT 1 FROM probe_raw p WHERE p.day = span.day)
     OR NOT EXISTS (SELECT 1 FROM source_probe_daily s WHERE s.day = span.day)
  ON CONFLICT (day) DO UPDATE SET withdrawn = 1;
-- 最早的脏日期若已早于原始完整范围，无从补算：照旧登记为撤回，由下次清理整天丢弃
INSERT INTO dirty_day (day, withdrawn)
  SELECT last_ok_at, 1 FROM job_state WHERE name = 'rollup_dirty_from'
    AND last_ok_at < (SELECT last_ok_at FROM job_state WHERE name = 'raw_complete_from')
    AND EXISTS (SELECT 1 FROM report_day)
  ON CONFLICT (day) DO UPDATE SET withdrawn = 1;
DELETE FROM job_state WHERE name IN ('rollup_dirty_from', 'purge');

PRAGMA user_version = 2;
COMMIT;
