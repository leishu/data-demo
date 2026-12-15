-- 恢复后的临时状态重置（G03.DESIGN §3.2.6 第 5 步）。
-- 由 bin/restore.sh 在 pg_restore 之后执行；${now_ms} 由调用方渲染成当前毫秒时间戳。
--
-- 语义约定（与 JdbcRunStateStore 的 recoverable 语义一致）：
--   * RUNNING → ABORTED + recoverable='Y'：灾难前可能已经写成功，等对账从 ops.batch_runs 采纳真相；
--     updated_ms 必须刷成 now，否则会滑出 recoverable 对账窗口；
--   * QUEUED  → ABORTED + recoverable=NULL：从未执行，与取消排队的 FINISH_RUN 路径一致；
--   * 锁 / 租约 / 限流窗口 / 计数是临时态，恢复后必须清零；batch_counters 与批作业管道租约是归零/释放；
--   * idempotency（幂等键）、batch_log_lines（排障日志）、query_text（审计原文）保持不动。

UPDATE lake_batch.batch_runs
SET status = 'ABORTED',
    exit_code = NULL,
    finished_ms = ${now_ms},
    duration_ms = ${now_ms} - started_ms,
    updated_ms = ${now_ms},
    heartbeat_ms = ${now_ms},
    handle = NULL,
    failure_class = 'MANUAL',
    message = 'restore: 未完成运行作废，待对账采纳湖表终态',
    recoverable = 'Y'
WHERE status = 'RUNNING';

UPDATE lake_batch.batch_runs
SET status = 'ABORTED',
    exit_code = NULL,
    finished_ms = ${now_ms},
    duration_ms = 0,
    updated_ms = ${now_ms},
    heartbeat_ms = ${now_ms},
    handle = NULL,
    failure_class = 'MANUAL',
    message = 'restore: 排队中取消（从未执行）',
    recoverable = NULL
WHERE status = 'QUEUED';

TRUNCATE TABLE lake_batch.server_locks;
TRUNCATE TABLE lake_batch.query_leases;
TRUNCATE TABLE lake_batch.query_windows;
TRUNCATE TABLE lake_batch.query_counters;
TRUNCATE TABLE lake_batch.query_events;

UPDATE lake_batch.batch_counters SET used = 0;

UPDATE lake_batch.batch_pipeline_locks
SET owner_run_id = NULL,
    acquired_ms = NULL,
    updated_ms = ${now_ms};
