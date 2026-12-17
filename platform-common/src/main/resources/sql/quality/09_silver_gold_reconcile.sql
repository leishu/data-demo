-- 跨层金额对账：silver 的当日有效订单金额合计必须等于 gold.gmv（允许 0.1% 舍入容差）。
--
-- 两侧谓词必须逐字对齐 gold 的装载口径（silver_to_gold.sql）：
--   silver 侧：status <> 'CANCELLED' AND dt = D（dt = CAST(event_time AS DATE)，与 gold 的分组键一致）
--   gold 侧：  dt = D
-- 若 silver 侧不过滤 CANCELLED，demo 数据里的取消单会变成恒定非零差额，天天 ERROR。
-- 范围谓词由 QualitySql 按注册表（source=gold → dt）生成，${range_and} / ${range_where} 同源；
-- ${range_label} 把被检查的 dt 写进 detail，回填/历史排查时不用猜是哪一天。
-- observed = abs(silver − gold) / gold（设计公式）；两侧都有数据时**不封顶**（偏差 50% 就是 0.5）；
-- 只有 gold = 0 时除零不可用，才用 threshold * 100 作同量纲哨兵；两侧都为 0 时 observed = 0。
-- detail 里标 empty_side=gold / empty_side=silver。
WITH s AS (
  SELECT coalesce(sum(amount), CAST(0 AS DECIMAL(18, 2))) AS amount_sum
  FROM ${silver_table}
  WHERE status <> 'CANCELLED'${range_and}
),
g AS (
  SELECT coalesce(sum(gmv), CAST(0 AS DECIMAL(18, 2))) AS gmv_sum
  FROM ${gold_table}${range_where}
)
SELECT CAST(
         CASE WHEN g.gmv_sum = 0 AND s.amount_sum = 0 THEN 0.0
              WHEN g.gmv_sum = 0 THEN ${threshold} * 100
              ELSE abs(CAST(s.amount_sum AS DOUBLE) - CAST(g.gmv_sum AS DOUBLE))
                   / CAST(g.gmv_sum AS DOUBLE)
         END AS DOUBLE) AS observed,
       ${threshold} AS threshold,
       concat('dt=', ${range_label},
              ', silver_amount=', s.amount_sum,
              ', gold_gmv=', g.gmv_sum,
              CASE WHEN s.amount_sum = 0 AND g.gmv_sum = 0 THEN ''
                   WHEN s.amount_sum = 0 THEN ', empty_side=silver'
                   WHEN g.gmv_sum = 0 THEN ', empty_side=gold'
                   ELSE '' END) AS detail
FROM s CROSS JOIN g
