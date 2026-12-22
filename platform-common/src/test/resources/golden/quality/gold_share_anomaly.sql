WITH scoped AS (
  SELECT dt, merchant_id, CAST(gmv AS DOUBLE) AS gmv
  FROM ${gold_table}
),
day_merchant AS (
  SELECT dt, merchant_id, sum(gmv) AS merchant_gmv
  FROM scoped GROUP BY dt, merchant_id
),
shares AS (
  SELECT dt, merchant_id,
         CASE WHEN sum(merchant_gmv) OVER (PARTITION BY dt) > 0
              THEN merchant_gmv / sum(merchant_gmv) OVER (PARTITION BY dt)
              ELSE 0.0 END AS share
  FROM day_merchant
),
compared AS (
  SELECT dt, merchant_id, share,
         max(dt) OVER (PARTITION BY merchant_id) AS max_dt,
         lag(dt) OVER (PARTITION BY merchant_id ORDER BY dt) AS prev_dt,
         lag(share) OVER (PARTITION BY merchant_id ORDER BY dt) AS prev_share
  FROM shares
),
paired AS (
  SELECT merchant_id, share AS cur_share, prev_share,
         share / nullif(prev_share, 0.0) AS ratio
  FROM compared
  WHERE dt = max_dt
    AND prev_dt = date_sub(max_dt, 1)
    AND prev_share > 0.0
)
SELECT CAST(coalesce(max(ratio), 0.0) AS DOUBLE) AS observed,
       3.0 AS threshold,
       coalesce((
         SELECT concat_ws(', ', collect_set(
           concat(merchant_id, ':', CAST(round(cur_share, 4) AS STRING),
                  '->', CAST(round(prev_share, 4) AS STRING)))) FROM (
           SELECT merchant_id, cur_share, prev_share FROM paired ORDER BY ratio DESC LIMIT 5
         ) d
       ), '') AS detail
FROM paired
