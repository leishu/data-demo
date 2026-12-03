-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 入队时刻；started_ms 在认领时改写为真正开始执行的时刻，排队耗时靠这一列保留。
queued_ms BIGINT
