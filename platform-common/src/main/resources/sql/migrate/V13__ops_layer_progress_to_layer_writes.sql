-- 迁移 V13：把老表 ops.layer_progress 的首次完成记录搬进 append-only 的 ops.layer_writes。
-- 老表每天每层只有一行「首次完成」，正好对应新账本里一条 first_done=true 的事件；
-- 不补写历史重写事件（没有记录可搬，服务端对缺失的写入仍如实退回推断口径）。
-- 只搬 run_id 与时刻，保留原 recorded_ms；调用方在 layer_writes 为空时才执行，避免重复搬运。
INSERT INTO ${layer_writes_table} (logical_date, layer, run_id, written_ms, first_done, recorded_ms)
SELECT logical_date, layer, first_run_id, first_done_ms, true, recorded_ms
FROM ${layer_progress_table};
