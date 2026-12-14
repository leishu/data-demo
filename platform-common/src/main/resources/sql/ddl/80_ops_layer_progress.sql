-- Spark SQL / Iceberg —— ops：业务日 × 层的「首次完成」记账。
-- transform 每写完一层就把本轮确实写过的 (dt, layer) 尝试落一行，且**只插不改**：
-- 已有记账的日期原样保留，所以 first_done_ms 一旦写下就是该层首次跑完的时刻。
-- 为什么不能从 updated_at 反推：日常转换按窗口重写分区，max(updated_at) 永远是最近一次运行的时刻，
-- 对每个业务日都相同（PIPELINE_CALENDAR_DESIGN §4.1 / §7.2）。
-- 不分区：行数 = 业务日 × 层数，量级极小。
CREATE TABLE IF NOT EXISTS ${catalog}.${ops_schema}.layer_progress (
  logical_date  DATE    COMMENT '业务日 dt（UTC 日标签，与 silver.dt / gold.dt 同口径）',
  layer         STRING  COMMENT '层：DWD（silver）/ ADS（gold）',
  first_done_ms BIGINT  COMMENT '该业务日在该层首次写完成的时刻（epoch 毫秒，绝对时刻）',
  first_run_id  STRING  COMMENT '首次写完成它的运行 ID，与 ops.batch_runs.run_id 对齐',
  recorded_ms   BIGINT  COMMENT '记这一刻账的时间（不等于 first_done_ms：老日期是启用记账后才补上的）'
)
USING iceberg
TBLPROPERTIES (
${table_properties}
);
