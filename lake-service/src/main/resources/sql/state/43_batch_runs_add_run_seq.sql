-- 老库升级：列定义片段，由 JdbcRunStateStore.ensureColumn() 在确认缺列后拼进 ALTER TABLE。
-- 同一 (job, logical_date, run_kind) 下的第几次运行：业务写入作业恒为 1（一天一条），
-- 只读/审计作业由提交锁内分配 1..N（一天可以跑多次）。老记录默认 1，与当时的唯一性一致。
run_seq INTEGER NOT NULL DEFAULT 1
