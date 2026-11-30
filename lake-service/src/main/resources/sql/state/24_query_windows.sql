-- 单账号限流：一秒一个桶，每桶一行计数；60 个桶覆盖滑动窗口，比「每次请求一行」少写很多。
CREATE TABLE IF NOT EXISTS lake_batch.query_windows (
  client VARCHAR(80) NOT NULL,
  bucket_ms BIGINT NOT NULL,
  used INTEGER NOT NULL,
  PRIMARY KEY (client, bucket_ms)
);
