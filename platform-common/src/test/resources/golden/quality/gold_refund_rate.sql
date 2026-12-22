SELECT CAST(coalesce(max(CASE WHEN gmv > 0 THEN refund_amount / gmv ELSE 0.0 END), 0.0) AS DOUBLE) AS observed,
1.0 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(CAST(dt AS STRING), '/', merchant_id, '/', category, '/', channel))) FROM (
    SELECT dt, merchant_id, category, channel FROM ${gold_table}
    WHERE (gmv > 0 AND refund_amount / gmv > 1.0) LIMIT 5
  ) d
), '') AS detail
FROM ${gold_table}
