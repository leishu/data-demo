-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 逻辑日（UTC），与 run_kind 一起做唯一约束；老记录为 NULL 不参与约束。
logical_date DATE
