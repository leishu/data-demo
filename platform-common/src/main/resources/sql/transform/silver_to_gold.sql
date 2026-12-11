-- Spark SQL / Iceberg —— DWD -> ADS
-- 日常用动态分区覆盖（spark.sql.sources.partitionOverwriteMode=dynamic），只替换读到的分区。
-- 回填用静态分区覆盖 INSERT OVERWRITE ... PARTITION (dt = DATE 'D')：目标分区写在语句里，
-- 不依赖会话开关；event_time 半开区间让 silver 的 days(event_time) 分区裁剪生效。
-- 两种覆盖在结果 0 行时都不会删分区；空日由 delete_gold_day.sql 单独处理。
-- buyer_cnt 是 (dt, 商户, 品类) 粒度下的去重用户数，跨行相加得到的是“人次”，不是全站去重买家数。
-- 列必须显式列出：不写列列表时 INSERT OVERWRITE 靠位置匹配，gold 一旦加列（或列顺序调整）就会失败。
-- 未列出的新增列保持 NULL，由后续迁移/回填决定语义。
--
-- @lineage table: silver_orders -> gold_daily_revenue
-- @lineage column: silver_orders.dt -> gold_daily_revenue.dt
-- @lineage column: silver_orders.merchant_id -> gold_daily_revenue.merchant_id
-- @lineage column: silver_orders.category -> gold_daily_revenue.category
-- @lineage column: silver_orders.order_id -> gold_daily_revenue.order_cnt
-- @lineage column: silver_orders.status -> gold_daily_revenue.order_cnt
-- @lineage column: silver_orders.user_id -> gold_daily_revenue.buyer_cnt
-- @lineage column: silver_orders.amount -> gold_daily_revenue.gmv
-- @lineage column: silver_orders.amount -> gold_daily_revenue.refund_amount
-- @lineage column: silver_orders.is_refund -> gold_daily_revenue.refund_amount
-- @lineage column: silver_orders.amount -> gold_daily_revenue.net_revenue
-- @lineage column: silver_orders.is_refund -> gold_daily_revenue.net_revenue
INSERT OVERWRITE ${gold_table}${gold_partition} (
${gold_columns}
)
SELECT ${gold_select}
       COUNT(*) AS order_cnt,
       COUNT(DISTINCT user_id) AS buyer_cnt,
       CAST(SUM(amount) AS DECIMAL(18,2)) AS gmv,
       CAST(SUM(CAST(CASE WHEN is_refund THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END
  AS DECIMAL(18,2))) AS DECIMAL(18,2)) AS refund_amount,
       CAST(SUM(CASE WHEN is_refund THEN CAST(0 AS DECIMAL(12,2)) ELSE amount END)
  AS DECIMAL(18,2)) AS net_revenue,
       CURRENT_TIMESTAMP() AS updated_at
FROM ${silver_table}
WHERE ${gold_filter}
GROUP BY dt, merchant_id, category;
