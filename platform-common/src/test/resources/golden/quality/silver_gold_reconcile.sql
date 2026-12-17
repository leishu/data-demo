WITH s AS (
  SELECT coalesce(sum(amount), CAST(0 AS DECIMAL(18, 2))) AS amount_sum
  FROM ${silver_table}
  WHERE status <> 'CANCELLED'
),
g AS (
  SELECT coalesce(sum(gmv), CAST(0 AS DECIMAL(18, 2))) AS gmv_sum
  FROM ${gold_table}
)
SELECT CAST(
         CASE WHEN g.gmv_sum = 0 AND s.amount_sum = 0 THEN 0.0
              WHEN g.gmv_sum = 0 THEN 0.001 * 100
              ELSE abs(CAST(s.amount_sum AS DOUBLE) - CAST(g.gmv_sum AS DOUBLE))
                   / CAST(g.gmv_sum AS DOUBLE)
         END AS DOUBLE) AS observed,
       0.001 AS threshold,
       concat('dt=', 'all',
              ', silver_amount=', s.amount_sum,
              ', gold_gmv=', g.gmv_sum,
              CASE WHEN s.amount_sum = 0 AND g.gmv_sum = 0 THEN ''
                   WHEN s.amount_sum = 0 THEN ', empty_side=silver'
                   WHEN g.gmv_sum = 0 THEN ', empty_side=gold'
                   ELSE '' END) AS detail
FROM s CROSS JOIN g
