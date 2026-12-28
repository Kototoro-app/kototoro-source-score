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

-- 旧版没有完整登记脏日期，全部重算一遍
INSERT INTO dirty_day (day) SELECT DISTINCT day FROM probe_raw;
INSERT INTO dirty_day (day, withdrawn)
  SELECT last_ok_at, 1 FROM job_state WHERE name = 'rollup_dirty_from' AND last_ok_at IS NOT NULL
    AND EXISTS (SELECT 1 FROM report_day) -- 去敏备份里的脏日期已无从补算
  ON CONFLICT (day) DO UPDATE SET withdrawn = 1;

-- job_state 特殊行：last_ok_at 存「原始表完整的最早纪元日」，不是时间戳。
-- 没有任何原始数据却有聚合，说明来自去敏备份，已有聚合全部冻结
INSERT INTO job_state (name, last_ok_at) SELECT 'raw_complete_from',
  CASE WHEN EXISTS (SELECT 1 FROM report_day) OR EXISTS (SELECT 1 FROM probe_raw)
       THEN (SELECT last_ok_at / 86400 - 7 FROM job_state WHERE name = 'purge')
       ELSE (SELECT max(day) + 1 FROM source_probe_daily) END;
DELETE FROM job_state WHERE name IN ('rollup_dirty_from', 'purge');

PRAGMA user_version = 2;
COMMIT;
