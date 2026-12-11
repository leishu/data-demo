SELECT CAST((
  SELECT count(*) FROM (
    SELECT order_id FROM ${silver_table} GROUP BY order_id HAVING count(*) > 1
  ) d
) AS DOUBLE) AS observed,
0.0 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(order_id)) FROM (
    SELECT order_id FROM ${silver_table} GROUP BY order_id HAVING count(*) > 1 LIMIT 5
  ) d
), '') AS detail
