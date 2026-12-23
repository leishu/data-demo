-- 参数化模板：品类退款率（按事件时间区间）
-- 指标口径与 sql/adhoc/06_refund_by_category.sql 一致，时间范围由 ${from}/${to} 参数决定
SELECT category,
       COUNT(*)                                              AS orders,
       SUM(CASE WHEN is_refund THEN 1 ELSE 0 END)            AS refunds,
       ROUND(SUM(CASE WHEN is_refund THEN 1.0 ELSE 0 END)
             * 100 / COUNT(*), 2)                            AS refund_rate_pct,
       ROUND(SUM(amount), 2)                                 AS amount
FROM ${catalog}.${database}.silver_orders
WHERE event_time >= ${from} AND event_time < DATE_ADD('day', 1, ${to})
GROUP BY category
ORDER BY amount DESC
