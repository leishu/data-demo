-- 调度热点：COUNT(*) WHERE status=? 与认领候选 ORDER BY started_ms 都走这一列。
-- 单独成文件，便于老版本 H2 不支持 IF NOT EXISTS 时调用方单独吞异常。
CREATE INDEX IF NOT EXISTS idx_lake_batch_runs_status_started ON lake_batch.batch_runs(status, started_ms);
