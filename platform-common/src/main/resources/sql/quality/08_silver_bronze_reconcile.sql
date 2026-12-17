-- 跨层行数对账：bronze 的<b>去重订单数</b>应与 silver 行数一一对应；偏离即漏收敛或越权写入。
--
-- 为什么分子用 count(DISTINCT order_id) 而不是 count(*)：bronze 是 INSERT 纯追加，
-- 合法重投会把同日行数整倍叠加（见 07_bronze_duplicate_rate），用原始行数会把「上游重投」
-- 误报成「少数据」，而且只会越来越大、不会自愈。原始重复量由 07 单独观测。
--
-- observed 是对称单边比值（越大越差，也天然满足 observed > threshold 固定判定）：
--   least(max(b / max(s, 1), s / max(b, 1)), threshold * 100)
-- 两侧都用 max(..., 1) 托底：缺一侧时比值就是另一侧的规模（bronze 50 单 / silver 0 → 50），
-- 再用 threshold * 100 封顶（不用 999，量纲会洗掉趋势纵轴）；detail 标 empty_side。
-- 两侧都为 0（空日）时 observed = 0，不写假异常。
-- 缺失键用 DISTINCT 去重后再计数与取样例：silver 有重复 order_id 时不能把一个缺失键数多次。
WITH b AS (
  SELECT count(DISTINCT order_id) AS order_cnt
  FROM ${bronze_table}${range_where}
),
s AS (
  SELECT count(*) AS order_cnt
  FROM ${silver_table}${range_where}
),
b_keys AS (
  SELECT DISTINCT order_id FROM ${bronze_table}${range_where}
),
s_keys AS (
  SELECT DISTINCT order_id FROM ${silver_table}${range_where}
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
         CAST(s.order_cnt AS DOUBLE) / greatest(b.order_cnt, 1)), ${threshold} * 100) AS DOUBLE) AS observed,
       ${threshold} AS threshold,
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
