-- 同一 (job, logical_date, run_kind) 只允许一条运行记录；老记录 logical_date 为 NULL 不参与约束。
-- 单独成文件，便于老版本 H2 不支持 IF NOT EXISTS 时调用方单独吞异常。
CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_runs_logical ON lake_batch.batch_runs(job, logical_date, run_kind);
