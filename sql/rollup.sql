-- 设计稿 3.3 聚合。参数 :from / :to 为纪元日；事务由 db.rs 以 BEGIN IMMEDIATE 包裹。
DELETE FROM source_probe_daily WHERE day BETWEEN :from AND :to;
WITH per_source AS (
  SELECT day, rid, source_id, sum(fail) > sum(ok) AS bad
  FROM probe_raw WHERE day BETWEEN :from AND :to GROUP BY day, rid, source_id
), sick AS (
  SELECT day, rid FROM per_source GROUP BY day, rid
  HAVING count(*) >= 3 AND sum(bad) >= 0.8 * count(*)
), w AS (
  SELECT p.*, min(1.0, 20.0 / (p.ok + p.fail + p.challenge)) AS k
  FROM probe_raw p LEFT JOIN sick s ON s.day = p.day AND s.rid = p.rid
  WHERE p.day BETWEEN :from AND :to AND s.rid IS NULL AND p.ok + p.fail + p.challenge > 0
)
INSERT INTO source_probe_daily
SELECT day, region, source_id, op, count(*),
       sum(ok * k), sum(fail * k), sum(empty * k), sum(challenge * k),
       CAST(sum(CASE WHEN p50_ms IS NOT NULL THEN min(p50_ms, 20000) * ok * k END)
            / nullif(sum(CASE WHEN p50_ms IS NOT NULL THEN ok * k END), 0) AS INTEGER)
FROM w GROUP BY day, region, source_id, op;
INSERT INTO source_probe_daily
SELECT day, region, source_id, 0, count(DISTINCT rid), 0, 0, 0, 0, NULL
FROM probe_raw WHERE day BETWEEN :from AND :to AND op IN (2, 4) AND ok > 0
GROUP BY day, region, source_id;
