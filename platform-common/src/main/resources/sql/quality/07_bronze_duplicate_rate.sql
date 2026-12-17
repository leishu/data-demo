-- bronze 重复量：ODS 是 INSERT 纯追加，同一批重投会在 bronze 里叠重复行。
-- 这里只观测、不阻断（WARN）：observed = 本次检查范围内的多余副本占比
-- （日常是整个 bronze，回填时只算被回填的那个逻辑日），threshold 是占位值，
-- 等真实上游的投递规律确认后再收紧；3% 重复是夹具属性，不是表的保证。
WITH stats AS (
  SELECT count(*) AS total_rows,
         count(DISTINCT order_id) AS distinct_orders
  FROM ${bronze_table}${quality_where}
)
SELECT CAST(
         CASE WHEN total_rows = 0 THEN 0.0
              ELSE (total_rows - distinct_orders) / CAST(total_rows AS DOUBLE)
         END AS DOUBLE) AS observed,
       ${threshold} AS threshold,
       concat('total=', total_rows,
              ', distinct=', distinct_orders,
              ', duplicate_rows=', total_rows - distinct_orders) AS detail
FROM stats
