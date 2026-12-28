-- 设计稿 3.3 清理。参数 :today 为纪元日；事务由 db.rs 以 BEGIN IMMEDIATE 包裹。
DELETE FROM probe_raw  WHERE day < :today - 7;
DELETE FROM report_day WHERE day < :today - 7;
DELETE FROM source_probe_daily WHERE day < :today - 400;
-- probe_raw 没有 source_id 索引。用 NOT IN（只物化一次）代替设计稿的相关子查询，
-- 否则每个候选来源都要全表扫描一遍原始行。source_id 为 NOT NULL，两者语义相同。
DELETE FROM source WHERE first_day < :today - 7
  AND NOT EXISTS (SELECT 1 FROM source_probe_daily d WHERE d.source_id = source.id)
  AND id NOT IN (SELECT source_id FROM probe_raw);
