-- 净收入一致性：gold 的 net_revenue 必须等于 gmv - refund_amount（偏差不超 ${threshold}）。
-- detail 的证据谓词与判定阈值同源（${threshold}）。
SELECT CAST(coalesce(max(abs(net_revenue - (gmv - refund_amount))), 0.0) AS DOUBLE) AS observed,
${threshold} AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(CAST(dt AS STRING), '/', merchant_id, '/', category, '/', channel))) FROM (
    SELECT dt, merchant_id, category, channel FROM ${gold_table}
    WHERE ${range_prefix}(abs(net_revenue - (gmv - refund_amount)) > ${threshold}) LIMIT 5
  ) d
), '') AS detail
FROM ${gold_table}${quality_where}
