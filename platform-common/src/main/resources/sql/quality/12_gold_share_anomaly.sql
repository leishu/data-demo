-- 分布异常：单商户 gmv 占比相对前一日的最大倍数（WARN，不阻断作业）。
--
-- 两日窗口（lookbackDays=2）：范围谓词注入 dt BETWEEN D-1 AND D，模板里用 max(dt) 区分
-- 当日与前一日，所以它仍然是「按逻辑日 D 逐日」检查，能进趋势曲线。
-- 前一日该商户不存在或占比为 0 时用 nullif 防除零、不计入 max；
-- 窗口里只有一天数据时 paired 为空，observed = 0，自然通过。
WITH scoped AS (
  SELECT dt, merchant_id, CAST(gmv AS DOUBLE) AS gmv
  FROM ${gold_table}${quality_where}
),
latest AS (
  SELECT max(dt) AS max_dt FROM scoped
),
day_merchant AS (
  SELECT dt, merchant_id, sum(gmv) AS merchant_gmv
  FROM scoped GROUP BY dt, merchant_id
),
day_total AS (
  SELECT dt, sum(gmv) AS total_gmv
  FROM scoped GROUP BY dt
),
shares AS (
  SELECT m.dt, m.merchant_id,
         CASE WHEN t.total_gmv > 0 THEN m.merchant_gmv / t.total_gmv ELSE 0.0 END AS share
  FROM day_merchant m JOIN day_total t ON t.dt = m.dt
),
paired AS (
  SELECT cur.merchant_id, cur.share AS cur_share, prev.share AS prev_share,
         cur.share / nullif(prev.share, 0.0) AS ratio
  FROM shares cur
  JOIN latest l ON cur.dt = l.max_dt
  JOIN shares prev ON prev.merchant_id = cur.merchant_id AND prev.dt = date_sub(l.max_dt, 1)
  WHERE prev.share > 0.0
)
SELECT CAST(coalesce(max(ratio), 0.0) AS DOUBLE) AS observed,
       ${threshold} AS threshold,
       coalesce((
         SELECT concat_ws(', ', collect_set(
           concat(merchant_id, ':', CAST(round(cur_share, 4) AS STRING),
                  '->', CAST(round(prev_share, 4) AS STRING)))) FROM (
           SELECT merchant_id, cur_share, prev_share FROM paired ORDER BY ratio DESC LIMIT 5
         ) d
       ), '') AS detail
FROM paired
