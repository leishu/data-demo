SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE (status IS NULL OR status NOT IN ('PAID', 'REFUNDED', 'CANCELLED'))
) AS DOUBLE) AS observed,
0.0 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(order_id, ':', coalesce(status, '<NULL>')))) FROM (
    SELECT order_id, status FROM ${silver_table}
    WHERE (status IS NULL OR status NOT IN ('PAID', 'REFUNDED', 'CANCELLED')) LIMIT 5
  ) d
), '') AS detail
