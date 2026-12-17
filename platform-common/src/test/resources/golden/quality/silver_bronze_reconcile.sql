WITH b AS (
  SELECT count(DISTINCT order_id) AS order_cnt
  FROM ${bronze_table}
),
s AS (
  SELECT count(*) AS order_cnt
  FROM ${silver_table}
),
b_keys AS (
  SELECT DISTINCT order_id FROM ${bronze_table}
),
s_keys AS (
  SELECT DISTINCT order_id FROM ${silver_table}
),
missing AS (
  SELECT
    (SELECT count(*) FROM b_keys k
     WHERE NOT EXISTS (SELECT 1 FROM s_keys x WHERE x.order_id = k.order_id)) AS bronze_only,
    (SELECT count(*) FROM s_keys k
     WHERE NOT EXISTS (SELECT 1 FROM b_keys x WHERE x.order_id = k.order_id)) AS silver_only,
    (SELECT coalesce(concat_ws(', ', collect_list(order_id)), '') FROM (
       SELECT k.order_id FROM b_keys k
       WHERE NOT EXISTS (SELECT 1 FROM s_keys x WHERE x.order_id = k.order_id)
       ORDER BY k.order_id LIMIT 5
     ) d) AS bronze_only_ids,
    (SELECT coalesce(concat_ws(', ', collect_list(order_id)), '') FROM (
       SELECT k.order_id FROM s_keys k
       WHERE NOT EXISTS (SELECT 1 FROM b_keys x WHERE x.order_id = k.order_id)
       ORDER BY k.order_id LIMIT 5
     ) d) AS silver_only_ids
)
SELECT CAST(least(greatest(
         CAST(b.order_cnt AS DOUBLE) / greatest(s.order_cnt, 1),
         CAST(s.order_cnt AS DOUBLE) / greatest(b.order_cnt, 1)), 1.2 * 100) AS DOUBLE) AS observed,
       1.2 AS threshold,
       concat('bronze_orders=', b.order_cnt,
              ', silver_rows=', s.order_cnt,
              ', bronze_only=', missing.bronze_only,
              ', bronze_only_ids=[', missing.bronze_only_ids, ']',
              ', silver_only=', missing.silver_only,
              ', silver_only_ids=[', missing.silver_only_ids, ']',
              CASE WHEN b.order_cnt = 0 AND s.order_cnt = 0 THEN ''
                   WHEN s.order_cnt = 0 THEN ', empty_side=silver'
                   WHEN b.order_cnt = 0 THEN ', empty_side=bronze'
                   ELSE '' END) AS detail
FROM b CROSS JOIN s CROSS JOIN missing
