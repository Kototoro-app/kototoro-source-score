-- 设计稿 3.3 清理。事务由 db.rs 以 BEGIN IMMEDIATE 包裹。
-- :today 为纪元日。冷门来源在同一事务里先由 purge_cold.sql 清理。

-- 有撤回但一直没能重算、原始行又即将过期的日子：聚合里仍含已撤回的贡献且再也算不准，宁可整天丢弃
DELETE FROM source_probe_daily WHERE day IN
  (SELECT day FROM dirty_day WHERE withdrawn = 1 AND day < :today - 7);
DELETE FROM dirty_day  WHERE day < :today - 7;
DELETE FROM probe_raw  WHERE day < :today - 7;
DELETE FROM report_day WHERE day < :today - 7;
DELETE FROM source_probe_daily WHERE day < :today - 400;

-- 两张子表都没有 source_id 索引。用 NOT IN（各物化一次）代替设计稿的相关子查询，
-- 否则每个候选来源都要全表扫描一遍。source_id 为 NOT NULL，两者语义相同。
DELETE FROM source WHERE first_day < :today - 7
  AND id NOT IN (SELECT source_id FROM source_probe_daily)
  AND id NOT IN (SELECT source_id FROM probe_raw);
