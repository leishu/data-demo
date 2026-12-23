-- 参数化模板：每日大盘（业务日区间，按天聚合）
-- 指标口径与 sql/adhoc/01_daily_revenue.sql 一致，时间范围由 ${from}/${to} 参数决定；
-- buyer_cnt 跨分组求和为下单人次，不是去重人数
SELECT dt,
       SUM(order_cnt)                              AS orders,
       SUM(buyer_cnt)                              AS buyer_cnt_sum,
       SUM(gmv)                                    AS gmv,
       SUM(refund_amount)                          AS refund_amount,
       SUM(net_revenue)                            AS net_revenue,
       ROUND(SUM(refund_amount) / NULLIF(SUM(gmv), 0), 4) AS refund_rate
FROM ${catalog}.${database}.gold_daily_revenue
WHERE dt >= ${from} AND dt <= ${to}
GROUP BY dt
ORDER BY dt
