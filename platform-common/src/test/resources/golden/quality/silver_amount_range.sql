SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE (amount < 0 OR amount > 1000000)
) AS DOUBLE) AS observed,
0.0 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(order_id, ':', CAST(amount AS STRING)))) FROM (
    SELECT order_id, amount FROM ${silver_table}
    WHERE (amount < 0 OR amount > 1000000) LIMIT 5
  ) d
), '') AS detail
