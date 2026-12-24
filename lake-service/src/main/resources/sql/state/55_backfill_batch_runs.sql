-- 回填批次每日运行明细（P1）：一次回填按 DAG 展开成多个作业，每个 (逻辑日, 作业) 一行。
-- 关联状态库 batch_runs.run_id，读取时左连接现算运行状态；step 是 DAG 拓扑序序号。
CREATE TABLE IF NOT EXISTS lake_batch.backfill_batch_runs (
  batch_id VARCHAR(80) NOT NULL,
  logical_date DATE NOT NULL,
  step INTEGER NOT NULL DEFAULT 0,
  job VARCHAR(64) NOT NULL DEFAULT '',
  run_id VARCHAR(80),
  submit_status VARCHAR(16) NOT NULL,
  message VARCHAR(1000),
  PRIMARY KEY (batch_id, logical_date, step)
);
