WITH stats AS (
  SELECT count(*) AS total_rows,
         count(DISTINCT order_id) AS distinct_orders
  FROM ${bronze_table}
)
SELECT CAST(
         CASE WHEN total_rows = 0 THEN 0.0
              ELSE (total_rows - distinct_orders) / CAST(total_rows AS DOUBLE)
         END AS DOUBLE) AS observed,
       0.2 AS threshold,
       concat('total=', total_rows,
              ', distinct=', distinct_orders,
              ', duplicate_rows=', total_rows - distinct_orders) AS detail
FROM stats
