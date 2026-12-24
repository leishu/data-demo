-- 到达与处理监控的 SLA / 缺数 / 作业失败告警事件（P1）：按 fingerprint 归并，条件消失后自动 RESOLVED。
-- H2 / Postgres 双兼容；告警历史跨重启保留，因此不进 StateDbTables.EPHEMERAL。
CREATE TABLE IF NOT EXISTS lake_batch.pipeline_alerts (
  alert_id VARCHAR(64) PRIMARY KEY,
  fingerprint VARCHAR(255) NOT NULL,
  alert_type VARCHAR(32) NOT NULL,
  severity VARCHAR(16) NOT NULL,
  source VARCHAR(128) NOT NULL,
  logical_date DATE NOT NULL,
  layer VARCHAR(32),
  owner VARCHAR(128),
  status VARCHAR(16) NOT NULL,
  message VARCHAR(1000) NOT NULL,
  detail VARCHAR(2000),
  first_seen_ms BIGINT NOT NULL,
  last_seen_ms BIGINT NOT NULL,
  acked_by VARCHAR(128),
  acked_ms BIGINT,
  resolved_ms BIGINT,
  notified_ms BIGINT,
  notify_status VARCHAR(32),
  notify_error VARCHAR(1000)
);
