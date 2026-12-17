SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE (category IS NULL OR category NOT IN ('3C', 'FASHION', 'GROCERY', 'HOME', 'BEAUTY')
    OR currency IS NULL OR currency NOT IN ('CNY'))
) AS DOUBLE) AS observed,
0.0 AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(
    concat(order_id, ':', coalesce(category, '<NULL>'), '/', coalesce(currency, '<NULL>')))) FROM (
    SELECT order_id, category, currency FROM ${silver_table}
    WHERE (category IS NULL OR category NOT IN ('3C', 'FASHION', 'GROCERY', 'HOME', 'BEAUTY')
      OR currency IS NULL OR currency NOT IN ('CNY')) LIMIT 5
  ) d
), '') AS detail
