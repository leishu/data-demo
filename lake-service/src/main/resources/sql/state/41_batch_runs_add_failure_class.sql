-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 失败分级：RETRYABLE / MANUAL / BLOCKING；成功记录为 NULL。
failure_class VARCHAR(16)
