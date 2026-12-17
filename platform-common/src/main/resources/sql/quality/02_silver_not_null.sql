-- 非空：主键、用户、金额、事件时间不能为空。
-- 业务谓词写在模板里（${range_prefix} 为空或 "<范围> AND "），新增检查项不必改 Java。
SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE ${range_prefix}(order_id IS NULL OR user_id IS NULL OR amount IS NULL OR event_time IS NULL)
) AS DOUBLE) AS observed,
${threshold} AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(coalesce(order_id, '<NULL>'))) FROM (
    SELECT order_id FROM ${silver_table}
    WHERE ${range_prefix}(order_id IS NULL OR user_id IS NULL OR amount IS NULL OR event_time IS NULL) LIMIT 5
  ) d
), '') AS detail
