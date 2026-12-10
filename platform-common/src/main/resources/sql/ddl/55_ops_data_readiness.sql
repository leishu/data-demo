-- Spark SQL / Iceberg —— ops：数据就绪信号。
-- 一行一次检查；最新一条生效。调度器通过 lake-service 的 /api/batch/readiness/{job} 查询。
-- 不分区：量级是「源数 × 逻辑日数」，很小。
CREATE TABLE IF NOT EXISTS ${catalog}.${ops_schema}.data_readiness (
  source            STRING    COMMENT '逻辑源，如 orders',
  logical_date      DATE      COMMENT '逻辑日（UTC）',
  ready             BOOLEAN   COMMENT '是否就绪',
  reason            STRING    COMMENT 'NOT_READY 的原因；READY 时为 null',
  file_count        BIGINT    COMMENT '窗口内 parquet 文件数',
  latest_event_time TIMESTAMP COMMENT '能读到的最新事件时间（无数据时为 null）',
  checked_ms        BIGINT    COMMENT '检查时刻 epoch 毫秒',
  run_id            STRING    COMMENT '产生该信号的 readiness run_id'
)
USING iceberg
TBLPROPERTIES (
${table_properties}
);
