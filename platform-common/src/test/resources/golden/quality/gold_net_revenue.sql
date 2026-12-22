SELECT CAST(coalesce(max(abs(net_revenue - (gmv - refund_amount))), 0.0) AS DOUBLE) AS observed,
0.01 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(CAST(dt AS STRING), '/', merchant_id, '/', category, '/', channel))) FROM (
    SELECT dt, merchant_id, category, channel FROM ${gold_table}
    WHERE (abs(net_revenue - (gmv - refund_amount)) > 0.01) LIMIT 5
  ) d
), '') AS detail
FROM ${gold_table}
