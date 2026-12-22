-- 分布异常：单商户 gmv 占比相对前一日的最大倍数（WARN，不阻断作业）。
--
-- 两日窗口（lookbackDays=2）：范围谓词注入 dt BETWEEN D-1 AND D，模板里用 max(dt) 区分
-- 当日与前一日，所以它仍然是「按逻辑日 D 逐日」检查，能进趋势曲线。
-- 前一日该商户不存在或占比为 0 时用 nullif 防除零、不计入 max；
-- 窗口里只有一天数据时 paired 为空，observed = 0，自然通过。
--
-- 全部用窗口函数在单次扫描上完成，不对分区键 dt 做自连接：自连接会让 Spark 4.1 生成
-- 动态分区裁剪的 runtime filter，退化后打 WARN "Can't translate true to source filter"。
WITH scoped AS (
  SELECT dt, merchant_id, CAST(gmv AS DOUBLE) AS gmv
  FROM ${gold_table}${quality_where}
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
       ${threshold} AS threshold,
       coalesce((
         SELECT concat_ws(', ', collect_set(
           concat(merchant_id, ':', CAST(round(cur_share, 4) AS STRING),
                  '->', CAST(round(prev_share, 4) AS STRING)))) FROM (
           SELECT merchant_id, cur_share, prev_share FROM paired ORDER BY ratio DESC LIMIT 5
         ) d
       ), '') AS detail
FROM paired
