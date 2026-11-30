-- 批作业全局并发计数：认领时条件加一，终态时减一；取代全局 batch-dispatch 行锁 + COUNT(*)。
CREATE TABLE IF NOT EXISTS lake_batch.batch_counters (
  name VARCHAR(32) PRIMARY KEY,
  used INTEGER NOT NULL
);
