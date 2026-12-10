package com.demo.lake.server.observability.service;

import com.demo.lake.common.batch.BatchRunStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 业务 SLI 指标（进程内 Micrometer，经 /actuator/metrics 暴露；接 Prometheus 时直接抓这个名字）。
 * 名字和 SLO 目标一一对应，见 docs/OBSERVABILITY.md。
 */
@Component
public class LakeMetrics {

    private final MeterRegistry registry;
    private final AtomicInteger queueDepth = new AtomicInteger();
    private final AtomicInteger runningStale = new AtomicInteger();

    public LakeMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.gauge("lake.batch.queue.depth", queueDepth);
        registry.gauge("lake.batch.running.stale", runningStale);
    }

    public void batchSubmitted(String job) {
        registry.counter("lake.batch.submitted", "job", job == null ? "unknown" : job).increment();
    }

    /** 队列深度打满而被拒的提交：配合 depth gauge 判断是不是有人在刷接口 */
    public void batchQueueRejected(String job) {
        registry.counter("lake.batch.queue.rejected", "job", job == null ? "unknown" : job).increment();
    }

    public void batchCompleted(BatchRunStatus status, long durationMs) {
        String label = status == null ? "unknown" : status.name();
        registry.counter("lake.batch.completed", "status", label).increment();
        registry.timer("lake.batch.duration", "status", label)
                .record(Duration.ofMillis(Math.max(0, durationMs)));
    }

    public void queueWait(String job, long waitMs) {
        registry.timer("lake.batch.queue.wait", "job", job == null ? "unknown" : job)
                .record(Duration.ofMillis(Math.max(0, waitMs)));
    }

    public void setQueueDepth(int depth) {
        queueDepth.set(depth);
    }

    /** 一次用户查询的结果（成功/失败）与耗时；行数单独累加，便于看返回体量 */
    public void queryExecuted(
            boolean success,
            long elapsedMs,
            int rows) {
        registry.counter("lake.query.executed", "outcome", success ? "success" : "error").increment();
        registry.timer("lake.query.duration").record(Duration.ofMillis(Math.max(0, elapsedMs)));
        if (rows > 0) {
            registry.counter("lake.query.rows").increment(rows);
        }
    }

    public void quotaRejected(String reason) {
        registry.counter("lake.query.quota.rejected", "reason", reason).increment();
    }

    public void authDenied(String reason) {
        registry.counter("lake.auth.denied", "reason", reason).increment();
    }

    /** 口令校验失败次数（登录页 / Basic 头 / 登录态回显共用），按 IP 限速由 AuthAttemptGuard 负责 */
    public void authFailed() {
        registry.counter("lake.auth.failed").increment();
    }

    /** 对账时发现实例失联并落终态的计数 */
    public void batchLost() {
        registry.counter("lake.batch.lost").increment();
    }

    /** 一轮对账的耗时 */
    public void batchReconcileDuration(long elapsedMs) {
        registry.timer("lake.batch.reconcile.duration").record(Duration.ofMillis(Math.max(0, elapsedMs)));
    }

    /** 当前心跳过期的 RUNNING 记录数（gauge 在构造器里注册一次） */
    public void setRunningStale(int count) {
        runningStale.set(count);
    }
}
