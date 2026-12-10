-- 同一 (job, logical_date, run_kind, run_seq) 只允许一条运行记录。
--
-- run_seq 把「一天允许几条」表达成可约束的槽位，而不是靠作业名在服务层写 if：
--   * 业务写入作业（ingest/transform/...）恒为 run_seq=1 → 仍然是一天一条，DB 兜底不变；
--   * 只读/审计作业由提交锁内分配 1..N → 同一天可以跑多次，每次各自留痕。
--
-- 索引名带 _seq 后缀：老库里的 uq_batch_runs_logical 是三列版本，会挡住第二次只读运行，
-- 由 45 号片段先删掉。老记录 logical_date 为 NULL 不参与约束。
-- 单独成文件，便于老版本 H2 不支持 IF NOT EXISTS 时调用方单独吞异常。
CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_runs_logical_seq
  ON lake_batch.batch_runs(job, logical_date, run_kind, run_seq);
