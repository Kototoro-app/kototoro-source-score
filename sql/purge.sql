-- 设计稿 3.3 清理。事务由 db.rs 以 BEGIN IMMEDIATE 包裹。
-- :today 为纪元日；:cold_before 为冷门来源的首见日期界限，0 表示本次不清冷门来源。

-- 有撤回但一直没能重算、原始行又即将过期的日子：聚合里仍含已撤回的贡献且再也算不准，宁可整天丢弃
DELETE FROM source_probe_daily WHERE day IN
  (SELECT day FROM dirty_day WHERE withdrawn = 1 AND day < :today - 7);
DELETE FROM dirty_day  WHERE day < :today - 7;
DELETE FROM probe_raw  WHERE day < :today - 7;
DELETE FROM report_day WHERE day < :today - 7;
DELETE FROM source_probe_daily WHERE day < :today - 400;

-- 首见已久却从未达到公开门槛的来源连同全部数据删除，给字典腾位置
DELETE FROM probe_raw WHERE source_id IN
  (SELECT id FROM source WHERE qualified = 0 AND first_day < :cold_before);
DELETE FROM source_probe_daily WHERE source_id IN
  (SELECT id FROM source WHERE qualified = 0 AND first_day < :cold_before);

-- 两张子表都没有 source_id 索引。用 NOT IN（各物化一次）代替设计稿的相关子查询，
-- 否则每个候选来源都要全表扫描一遍。source_id 为 NOT NULL，两者语义相同。
DELETE FROM source WHERE first_day < :today - 7
  AND id NOT IN (SELECT source_id FROM source_probe_daily)
  AND id NOT IN (SELECT source_id FROM probe_raw);
