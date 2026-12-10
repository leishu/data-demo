-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 运行类型：DAILY / BACKFILL；同一逻辑日的日常与回填可以并行且互不覆盖。
run_kind VARCHAR(16)
