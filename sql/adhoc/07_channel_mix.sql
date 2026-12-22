-- 渠道结构（近 7 天，明细口径；silver.channel 需要先跑过 evolve）
-- 前置条件：先执行过 schema 演进，即 mvn ... --job evolve（否则 channel 列不存在）
-- 注：gold_daily_revenue 自 2026-12-22 起自带 channel（按 user_id 哈希派生，与 V2b 同规则），
-- 语义层 `/api/semantics*` 可直接用维度 channel 做口径查询。
SELECT channel,
       COUNT(*)              AS orders,
       ROUND(SUM(amount), 2) AS amount,
       COUNT(DISTINCT user_id) AS buyers
FROM iceberg.lake.silver_orders
WHERE event_time >= DATE_ADD('day', -7, CURRENT_DATE)
GROUP BY channel
ORDER BY amount DESC;
