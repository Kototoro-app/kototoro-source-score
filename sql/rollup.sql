-- 设计稿 3.3 聚合。参数 :day 为纪元日，:g1 / :g2 为地区编码范围。
-- 结果只写入临时表；整天都算完且期间没有新写入时，才由 db.rs 在一个事务里替换正式聚合。
-- 同一时刻一个伪名一天只属于一个地区，因此数据不变时按地区分批与整天一次的结果相同，
-- 故障设备判定也不受影响。分批期间若有写入，设备可能换了地区，结果必须作废。
-- 稳定性、热度、门槛人数都只取自 w，即同一份剔除故障设备后的集合。
WITH per_source AS (
  SELECT day, rid, source_id, sum(fail) > sum(ok) AS bad
  FROM probe_raw WHERE day = :day AND region BETWEEN :g1 AND :g2 GROUP BY day, rid, source_id
), sick AS MATERIALIZED (
  SELECT day, rid FROM per_source GROUP BY day, rid
  HAVING count(*) >= 3 AND sum(bad) >= 0.8 * count(*)
), w AS (
  SELECT p.*, min(1.0, 20.0 / (p.ok + p.fail + p.challenge)) AS k
  FROM probe_raw p LEFT JOIN sick s ON s.day = p.day AND s.rid = p.rid
  WHERE p.day = :day AND p.region BETWEEN :g1 AND :g2 AND s.rid IS NULL AND p.ok + p.fail + p.challenge > 0
)
INSERT INTO temp.daily_stage
  (day, region, source_id, op, reporters, ok_w, fail_w, empty_w, challenge_w, p50_ms, devices)
SELECT day, region, source_id, op, count(*),
       sum(ok * k), sum(fail * k), sum(empty * k), sum(challenge * k),
       CAST(sum(CASE WHEN p50_ms IS NOT NULL THEN min(p50_ms, 20000) * ok * k END)
            / nullif(sum(CASE WHEN p50_ms IS NOT NULL THEN ok * k END), 0) AS INTEGER),
       0
FROM w GROUP BY day, region, source_id, op
UNION ALL
-- op = 0：reporters 为热度人数（详情或正文有成功），devices 为有任何证据的设备数
SELECT day, region, source_id, 0,
       count(DISTINCT CASE WHEN op IN (2, 4) AND ok > 0 THEN rid END),
       0.0, 0.0, 0.0, 0.0, NULL, count(DISTINCT rid)
FROM w GROUP BY day, region, source_id;
