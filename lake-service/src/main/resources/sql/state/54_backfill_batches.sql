-- 回填批次（P1）：一次按逻辑日区间提交多条 BACKFILL 运行，页面按批次聚合成功/失败/待跑进度。
-- 状态库表，不进 StateDbTables.EPHEMERAL；每日明细在 55_backfill_batch_runs.sql。
CREATE TABLE IF NOT EXISTS lake_batch.backfill_batches (
  batch_id VARCHAR(80) PRIMARY KEY,
  job VARCHAR(64) NOT NULL,
  from_date DATE NOT NULL,
  to_date DATE NOT NULL,
  batch_key VARCHAR(128) NOT NULL,
  created_by VARCHAR(200) NOT NULL,
  created_ms BIGINT NOT NULL,
  total_days INTEGER NOT NULL
);
