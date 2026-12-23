-- 参数化模板：商户 GMV 排行（业务日区间 + 返回行数）
-- 指标口径与 sql/adhoc/02_top_merchants.sql 一致，时间范围由 ${from}/${to}、行数由 ${limit} 参数决定
SELECT merchant_id,
       SUM(gmv)           AS gmv,
       SUM(net_revenue)   AS net_revenue,
       SUM(order_cnt)     AS orders,
       ROUND(AVG(gmv), 2) AS avg_daily_gmv
FROM ${catalog}.${database}.gold_daily_revenue
WHERE dt >= ${from} AND dt <= ${to}
GROUP BY merchant_id
ORDER BY gmv DESC
LIMIT ${limit}
