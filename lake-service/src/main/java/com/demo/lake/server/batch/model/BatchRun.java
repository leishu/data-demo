package com.demo.lake.server.batch.model;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.RunKind;

import java.time.Instant;
import java.time.LocalDate;

/**
 * 一次批作业运行的快照。字段不可变，状态变化时整体替换，避免并发读写半更新对象。
 *
 * <p>同一类型既表示内存里的实时运行态（含 RUNNING），也表示从 {@code ops.batch_runs}
 * 读回来的历史终态：两边字段一一对应，列表里才能直接按 id 合并。</p>
 *
 * <p>{@code runSeq} 是同一 {@code (job, 逻辑日, 运行类型)} 下的第几次运行：业务写入作业恒为 1，
 * 只读/审计作业是 1..N。它是「一天允许几条」这个约束在存储层的落点，不是展示字段。</p>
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
        Instant queuedAt,
        LocalDate logicalDate,
        RunKind runKind,
        FailureClass failureClass,
        Integer runSeq) {

    /** 老记录没有逻辑日/运行类型/失败分级：全部置 null，不参与唯一约束。 */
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
            String message,
            Instant queuedAt) {
        this(id, job, command, status, exitCode, startedAt, finishedAt, durationMs,
                logFile, message, queuedAt, null, null, null, null);
    }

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
        this(id, job, command, status, exitCode, startedAt, finishedAt, durationMs,
                logFile, message, startedAt, null, null, null, null);
    }

    public BatchRun finished(
            BatchRunStatus finalStatus,
            Integer code,
            String msg,
            long elapsedMs) {
        FailureClass failureClass = FailureClass.fromExitCode(code);
        if (failureClass == null && finalStatus != null && finalStatus != BatchRunStatus.SUCCEEDED) {
            // 没有退出码的失败（ABORTED/被取消/中断）重试无意义，默认转人工
            failureClass = FailureClass.MANUAL;
        }
        return new BatchRun(id, job, command, finalStatus, code, startedAt, Instant.now(), elapsedMs,
                logFile, msg, queuedAt, logicalDate, runKind, failureClass, runSeq);
    }

    /**
     * 用湖表终态覆盖服务侧终态时保留本实例的开始时刻与日志路径。
     *
     * <p>{@code runSeq} 优先取服务侧：归档表是「每次运行一行」的事件流，老记录可能没有这一列，
     * 而服务侧从提交那一刻就知道自己是第几次。</p>
     */
    public BatchRun adopted(BatchRun archived) {
        return new BatchRun(id, job, command, archived.status(), archived.exitCode(), startedAt,
                archived.finishedAt(), archived.durationMs(), logFile, archived.message(), queuedAt,
                logicalDate, runKind, archived.failureClass(),
                runSeq == null ? archived.runSeq() : runSeq);
    }
}
