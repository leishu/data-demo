-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 'Y' 表示当前终态来自实例失联/停机/取消，而不是作业进程自己报的终态；对账会尝试用湖表终态覆盖。
recoverable VARCHAR(16)
