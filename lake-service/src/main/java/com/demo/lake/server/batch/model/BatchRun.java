package com.demo.lake.server.batch.model;

import com.demo.lake.common.batch.BatchRunStatus;
import java.time.Instant;

/**
 * 一次批作业运行的快照。字段不可变，状态变化时整体替换，避免并发读写半更新对象。
 *
 * <p>同一类型既表示内存里的实时运行态（含 RUNNING），也表示从 {@code ops.batch_runs}
 * 读回来的历史终态：两边字段一一对应，列表里才能直接按 id 合并。</p>
 */
public record BatchRun(
        String id,
        String job,
        String command,
        BatchRunStatus status,
        Integer exitCode,
        Instant startedAt,
        Instant finishedAt,
        Long durationMs,
        String logFile,
        String message,
        Instant queuedAt) {

    /** 老记录/湖表历史没有排队时刻：入队即开始，兼容原来的 10 参构造。 */
    public BatchRun(
            String id,
            String job,
            String command,
            BatchRunStatus status,
            Integer exitCode,
            Instant startedAt,
            Instant finishedAt,
            Long durationMs,
            String logFile,
            String message) {
        this(id, job, command, status, exitCode, startedAt, finishedAt, durationMs, logFile, message, startedAt);
    }

    public BatchRun finished(
            BatchRunStatus finalStatus,
            Integer code,
            String msg,
            long elapsedMs) {
        return new BatchRun(id, job, command, finalStatus, code, startedAt, Instant.now(), elapsedMs, logFile, msg, queuedAt);
    }

    /** 用湖表终态覆盖服务侧终态时保留本实例的开始时刻与日志路径。 */
    public BatchRun adopted(BatchRun archived) {
        return new BatchRun(id, job, command, archived.status(), archived.exitCode(), startedAt,
                archived.finishedAt(), archived.durationMs(), logFile, archived.message(), queuedAt);
    }
}
