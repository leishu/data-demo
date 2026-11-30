-- 配额表索引，只是优化：老版本 H2 不支持 IF NOT EXISTS 时，调用方单独吞掉异常即可。
-- at_ms 供全局清理过期事件用；(client, at_ms) 供单账号滑动窗口计数用，少扫一个 60 秒窗口。
CREATE INDEX IF NOT EXISTS idx_query_events_at ON lake_batch.query_events(at_ms);
CREATE INDEX IF NOT EXISTS idx_query_events_client_at ON lake_batch.query_events(client, at_ms);
CREATE INDEX IF NOT EXISTS idx_query_leases_expires ON lake_batch.query_leases(expires_ms);
-- 桶化限流：按时间清理旧桶时走这个索引，按 client 计数走主键。
CREATE INDEX IF NOT EXISTS idx_query_windows_bucket ON lake_batch.query_windows(bucket_ms);
