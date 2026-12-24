-- 告警历史按 source + 业务日窗口查询 / 自动消解；索引避免全表扫描。
CREATE INDEX IF NOT EXISTS idx_pipeline_alerts_source_logical_date
  ON lake_batch.pipeline_alerts(source, logical_date, status);
