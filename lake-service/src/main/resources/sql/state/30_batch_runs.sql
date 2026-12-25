-- 批作业运行态（共享状态库，与 Iceberg 的 ops.batch_runs 归档表分工不同）。
-- owner / heartbeat_ms 用于失联对账；handle / queued_ms / recoverable 是后加的列，老库分别由
-- 32/36/37 号迁移片段补上；logical_date / run_kind / failure_class 是 G02 加的，老库由 38/39/41 补上；
-- run_seq 是「同一逻辑日第几次运行」，老库由 43 补上。
-- started_ms 在认领时改写为执行开始时刻，入队时刻留在 queued_ms。
CREATE TABLE IF NOT EXISTS lake_batch.batch_runs (
  run_id VARCHAR(80) PRIMARY KEY,
  job VARCHAR(64) NOT NULL,
  command VARCHAR(1000),
  status VARCHAR(16) NOT NULL,
  exit_code INTEGER,
  started_ms BIGINT NOT NULL,
  queued_ms BIGINT,
  finished_ms BIGINT,
  duration_ms BIGINT,
  log_file VARCHAR(1000),
  message VARCHAR(1000),
  owner VARCHAR(200) NOT NULL,
  heartbeat_ms BIGINT NOT NULL,
  updated_ms BIGINT NOT NULL,
  handle VARCHAR(255),
  recoverable VARCHAR(16),
  logical_date DATE,
  run_kind VARCHAR(16),
  failure_class VARCHAR(16),
  run_seq INTEGER NOT NULL DEFAULT 1
);
