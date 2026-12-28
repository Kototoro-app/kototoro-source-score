-- 冷门来源清理：首见已久却从未达到公开门槛的来源连同全部数据删除，给字典腾位置。
-- 与 purge.sql 同一事务，先于它执行。
-- :cold_before 为首见日期界限；:window 与 :today 为评分窗口 [:window, :today)。
DELETE FROM temp.cold_source;
INSERT INTO temp.cold_source SELECT id FROM source WHERE qualified = 0 AND first_day < :cold_before;

-- qualified 平时由评分标记，可能落后于刚完成的聚合。先按 score::passes_gate 的同一规则核对一遍；
-- 有待聚合变更的日子不算数
UPDATE source SET qualified = 1 WHERE id IN (
  SELECT source_id FROM (
    SELECT source_id, day, sum(devices) AS n FROM source_probe_daily
    WHERE op = 0 AND day >= :window AND day < :today
      AND day NOT IN (SELECT day FROM dirty_day)
      AND source_id IN (SELECT id FROM temp.cold_source)
    GROUP BY source_id, day
  ) GROUP BY source_id HAVING max(n) >= 2 AND sum(n) >= 3
);
DELETE FROM temp.cold_source WHERE id IN (SELECT id FROM source WHERE qualified = 1);

-- 在待聚合日期有数据的来源还下不了结论，留到下次
DELETE FROM temp.cold_source WHERE id IN
  (SELECT source_id FROM probe_raw WHERE day IN (SELECT day FROM dirty_day));
DELETE FROM temp.cold_source WHERE id IN
  (SELECT source_id FROM source_probe_daily WHERE day IN (SELECT day FROM dirty_day));

-- 仍在保留期内的原始行也要删（否则持续上报的假来源永远清不掉），因此同步改掉幂等答复用的行数，
-- 并登记这些日期重算，保持「没有登记的日子，聚合必等于原始行的聚合」
UPDATE report_day SET row_count = (
  SELECT count(*) FROM probe_raw p WHERE p.day = report_day.day AND p.rid = report_day.rid
    AND p.source_id NOT IN (SELECT id FROM temp.cold_source)
) WHERE EXISTS (
  SELECT 1 FROM probe_raw p WHERE p.day = report_day.day AND p.rid = report_day.rid
    AND p.source_id IN (SELECT id FROM temp.cold_source)
);
INSERT INTO dirty_day (day)
  SELECT DISTINCT day FROM probe_raw WHERE source_id IN (SELECT id FROM temp.cold_source)
  ON CONFLICT (day) DO UPDATE SET changes = changes + 1;
DELETE FROM probe_raw WHERE source_id IN (SELECT id FROM temp.cold_source);
DELETE FROM source_probe_daily WHERE source_id IN (SELECT id FROM temp.cold_source);
DELETE FROM temp.cold_source;
