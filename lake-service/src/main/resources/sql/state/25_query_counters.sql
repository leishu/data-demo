-- 分片并发计数器：每条 UPDATE 只锁一行，取代全局 query-quota 行锁 + COUNT(*)。
CREATE TABLE IF NOT EXISTS lake_batch.query_counters (
  shard INTEGER PRIMARY KEY,
  used INTEGER NOT NULL
);
