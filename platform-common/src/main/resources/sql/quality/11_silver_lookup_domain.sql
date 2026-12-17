-- 域完整性（category / currency）：值域外的行数（WARN，不阻断作业）。
-- 品类与币种会随业务合法增长，直接 ERROR 会把「新增一个品类」变成停整条链路；
-- 先观测 30 天，真源提供字典或维表后把这里换成 LEFT JOIN dim_* 守引用完整性。
-- 白名单来自 QualityDomainCatalog.CATEGORY_VALUES / CURRENCY_VALUES。
SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE ${range_prefix}(category IS NULL OR category NOT IN (${category_domain})
    OR currency IS NULL OR currency NOT IN (${currency_domain}))
) AS DOUBLE) AS observed,
${threshold} AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(
    concat(order_id, ':', coalesce(category, '<NULL>'), '/', coalesce(currency, '<NULL>')))) FROM (
    SELECT order_id, category, currency FROM ${silver_table}
    WHERE ${range_prefix}(category IS NULL OR category NOT IN (${category_domain})
      OR currency IS NULL OR currency NOT IN (${currency_domain})) LIMIT 5
  ) d
), '') AS detail
