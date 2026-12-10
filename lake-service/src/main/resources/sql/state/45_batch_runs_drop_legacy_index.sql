-- 老库升级：删掉三列版本的逻辑运行唯一索引。
-- 三列版本等价于「每类每天一条」，会让只读/审计作业的第二次运行直接撞唯一键；
-- 改成四列（含 run_seq）后由 42 号片段以 uq_batch_runs_logical_seq 重建。
-- 删除失败不影响启动：索引不存在（新装库）或权限不足时调用方只记一条提示。
DROP INDEX IF EXISTS lake_batch.uq_batch_runs_logical;
