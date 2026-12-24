-- 告警归并按 fingerprint 查 OPEN/ACKED；索引避免告警历史增长后 findOpen 全表扫描。
CREATE INDEX IF NOT EXISTS idx_pipeline_alerts_fingerprint_status
  ON lake_batch.pipeline_alerts(fingerprint, status);
