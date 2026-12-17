-- 域完整性（status）：订单状态是封闭三态 PAID/REFUNDED/CANCELLED，值域外的行数必须为 0。
-- 白名单来自 QualityDomainCatalog.STATUS_VALUES（单一事实源，模板只拼谓词形状）。
SELECT CAST((
  SELECT count(*) FROM ${silver_table}
  WHERE ${range_prefix}(status IS NULL OR status NOT IN (${status_domain}))
) AS DOUBLE) AS observed,
${threshold} AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(order_id, ':', coalesce(status, '<NULL>')))) FROM (
    SELECT order_id, status FROM ${silver_table}
    WHERE ${range_prefix}(status IS NULL OR status NOT IN (${status_domain})) LIMIT 5
  ) d
), '') AS detail
