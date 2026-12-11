-- 批作业管道租约：一行一个管道，owner_run_id 指向持有它的 batch_runs.run_id。
-- 不存 expires_ms：有效性由 batch_runs.heartbeat_ms + staleAfterSeconds 推导，避免两个时钟。
-- 行由 JdbcPipelineLeaseStore.ensure() 按 LakeJobs.lockKeyOf 预置；owner_run_id 为 NULL 表示空闲。
CREATE TABLE IF NOT EXISTS lake_batch.batch_pipeline_locks (
  lock_key VARCHAR(64) PRIMARY KEY,
  owner_run_id VARCHAR(64),
  acquired_ms BIGINT,
  updated_ms BIGINT
);
