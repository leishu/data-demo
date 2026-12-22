-- 退款率：单组 (dt, 商户, 品类, 渠道) 的 refund_amount / gmv 必须在 0~threshold。
-- gmv = 0 的行跳过（视为 0），避免除零；observed 取最大值，超 ${threshold} 即失败。
-- detail 的证据谓词也用 ${threshold}（同一事实源），改阈值不会出现「判定用新值、证据用旧值」。
SELECT CAST(coalesce(max(CASE WHEN gmv > 0 THEN refund_amount / gmv ELSE 0.0 END), 0.0) AS DOUBLE) AS observed,
${threshold} AS threshold,
coalesce((
  SELECT concat_ws(', ', collect_set(concat(CAST(dt AS STRING), '/', merchant_id, '/', category, '/', channel))) FROM (
    SELECT dt, merchant_id, category, channel FROM ${gold_table}
    WHERE ${range_prefix}(gmv > 0 AND refund_amount / gmv > ${threshold}) LIMIT 5
  ) d
), '') AS detail
FROM ${gold_table}${quality_where}
