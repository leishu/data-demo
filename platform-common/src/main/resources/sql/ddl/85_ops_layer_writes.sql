-- Spark SQL / Iceberg —— ops：DWD / ADS 写入账本（append-only，一次实际写入一行）。
-- transform 每写完一层就把本轮确实写过的业务日逐日追加一行，带上 run_id 与首次完成标记；
-- 这样页面上的「写入记录」能点回真实任务，而不是拿 min/max(updated_at) 反推一个没有 run 的时刻。
-- first_done 表示写入前该业务日在该层还没有数据（首次完成）；重写/重算/回填记 false。
-- 为什么不能只用 updated_at 反推：日常转换按窗口重写分区，同一次运行的 CURRENT_TIMESTAMP()
-- 在一次查询内是常量，且覆盖写会抹掉旧时刻（PIPELINE_CALENDAR_DESIGN §4.1 / §7.2）。
-- 老库的首次完成记录由 V13 从 ops.layer_progress 迁移进来（那只是一条 first_done=true 的事件）。
-- 不分区：行数 = 业务日 × 层数 × 运行次数，量级很小。
CREATE TABLE IF NOT EXISTS ${catalog}.${ops_schema}.layer_writes (
  logical_date  DATE    COMMENT '业务日 dt（UTC 日标签，与 silver.dt / gold.dt 同口径）',
  layer         STRING  COMMENT '层：DWD（silver）/ ADS（gold）',
  run_id        STRING  COMMENT '写这一层的 transform 运行 ID，与 ops.batch_runs.run_id 对齐',
  written_ms    BIGINT  COMMENT '该运行写完这一层这个业务日的时刻（epoch 毫秒，绝对时刻）',
  first_done    BOOLEAN COMMENT '是否该业务日该层的首次完成（写入前该日尚无数据）；重写为 false',
  recorded_ms   BIGINT  COMMENT '记这条账的落库时刻（旁路延迟时可能晚于 written_ms）'
)
USING iceberg
TBLPROPERTIES (
${table_properties}
);
