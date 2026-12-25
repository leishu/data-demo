-- 质量检查阈值覆盖（P1）：只存「改过的项」，没改的继续用 QualityChecks 注册表默认阈值。
-- 改阈值必须带理由并留审计事件 dq.threshold.update；H2 / Postgres 双兼容，重启后保留。
CREATE TABLE IF NOT EXISTS lake_batch.dq_thresholds (
  check_name VARCHAR(128) PRIMARY KEY,
  threshold DOUBLE PRECISION NOT NULL,
  reason VARCHAR(500),
  updated_by VARCHAR(200) NOT NULL,
  updated_ms BIGINT NOT NULL
);
