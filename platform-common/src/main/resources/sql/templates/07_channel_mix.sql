-- 参数化模板：商户渠道结构（按事件时间区间 + 商户过滤）
-- 指标口径与 sql/adhoc/07_channel_mix.sql 一致，时间范围由 ${from}/${to} 参数决定，并额外按 ${merchant_id} 过滤
SELECT channel,
       COUNT(*)                AS orders,
       ROUND(SUM(amount), 2)   AS amount,
       COUNT(DISTINCT user_id) AS buyers
FROM ${catalog}.${database}.silver_orders
WHERE event_time >= ${from}
  AND event_time < DATE_ADD('day', 1, ${to})
  AND merchant_id = ${merchant_id}
GROUP BY channel
ORDER BY amount DESC
