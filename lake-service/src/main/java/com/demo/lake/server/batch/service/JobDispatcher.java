package com.demo.lake.server.batch.service;

import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.batch.store.PipelineLeaseStore;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 调度器：从 Postgres 里按提交顺序认领 QUEUED 作业，受全局并发闸门约束。
 *
 * <p>认领是数据库里的原子 UPDATE（见 {@link RunStateStore#claimNext}），多实例之间不会重复执行。
 * 执行方式由 {@code lake.batch.executor} 选择（local / kubernetes），实现通过 bean 名注入。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JobDispatcher {

    private final RunStateStore state;
    private final PipelineLeaseStore leases;
    private final Map<String, JobExecutor> executors;
    private final JobCompletionService completion;
    private final BatchIdentity identity;
    private final RunningRunRegistry liveRuns;
    private final LakeMetrics metrics;
    private final AuditService audit;
    private final LakeProperties properties;
    private final Scheduler blocking;
    private final Disposable.Composite timer = Disposables.composite();
    /**
     * 已记过 {@code batch.lease_quarantined} 的 {@code lockKey#owner}。
     *
     * <p>派发间隔是秒级，而「停不掉」会一直成立；不收敛的话审计表每秒多一行，
     * 真正需要人工处理的那条反而被淹掉。</p>
     */
    private final Set<String> quarantineReported = ConcurrentHashMap.newKeySet();

    @PostConstruct
    void start() {
        long interval = Math.max(200, properties.getBatch().getDispatchIntervalMs());
        // 一次调度扫描没跑完就不再叠下一轮，避免多个线程同时认领。
        // onBackpressureLatest 请求无界（interval 不会因缺需求报错），concatMap(fn, 1) 只保留最新 tick
        timer.add(Flux.interval(Duration.ofMillis(interval))
                .onBackpressureLatest()
                .concatMap(tick -> Mono.fromCallable(() -> {
                    dispatch();
                    return true;
                }).onErrorResume(e -> {
                    log.warn("调度扫描失败: {}", e.getMessage());
                    return Mono.empty();
                }).subscribeOn(blocking), 1)
                .subscribe(ignored -> { }, e -> log.error("批作业调度器异常退出", e)));
        log.info("批作业调度器已启动: executor={} maxConcurrent={} interval={}ms",
                properties.getBatch().getExecutor(), properties.getBatch().getMaxConcurrentJobs(), interval);
    }

    void dispatch() {
        // 先处理失租约：确认旧执行器已停才允许下一轮认领抢锁（先杀后抢）
        // 只用内存 store 的单测不装配租约表，跳过这段
        if (leases != null) {
            reapStaleLeases();
            checkLeaseOwners();
        }
        metrics.setQueueDepth(state.queuedCount());
        int max = Math.max(1, properties.getBatch().getMaxConcurrentJobs());
        int maxBackfill = Math.max(1, properties.getBatch().getMaxConcurrentBackfill());
        while (true) {
            // 名额是 batch_counters 的条件加一，候选由 SKIP LOCKED 取；多实例共享同一个并发上限。
            // 回填额外受 maxConcurrentBackfill 限制，满了只放行日常。
            BatchRun claimed = state.claimNextIfSlotAvailable(identity.id(), max, maxBackfill);
            if (claimed == null) {
                return;
            }
            liveRuns.add(claimed.id());
            String lockKey = LakeJobs.lockKeyOf(claimed.job());
            if (lockKey != null && audit != null) {
                audit.record("batch.lease_acquired", identity.id(),
                        Map.of("lock_key", lockKey, "run_id", claimed.id()));
            }
            JobExecutor executor = executors.get(properties.getBatch().getExecutor());
            if (executor == null) {
                completion.completed(claimed, BatchRunStatus.FAILED, 1, 0,
                        "未知执行器: " + properties.getBatch().getExecutor());
                continue;
            }
            // started_ms 在认领时已改为执行开始时刻，排队耗时取 queued_ms（旧记录缺列时回退到开始时刻）
            Instant queuedAt = claimed.queuedAt() == null ? claimed.startedAt() : claimed.queuedAt();
            metrics.queueWait(claimed.job(), System.currentTimeMillis() - queuedAt.toEpochMilli());
            String handle;
            try {
                handle = executor.start(claimed, completion);
            } catch (RuntimeException e) {
                log.error("提交作业 {} 失败", claimed.id(), e);
                completion.completed(claimed, BatchRunStatus.FAILED, 1, 0, "提交失败: " + e.getMessage());
                continue;
            }
            try {
                state.setHandle(claimed.id(), handle);
                log.info("调度作业 {} -> {} handle={}", claimed.id(), claimed.job(), handle);
            } catch (RuntimeException e) {
                // 真实执行体已经启动，不能直接按 FAILED 释放租约/名额：先尝试中止；
                // 中止不了就保留租约，等对账走「先杀后抢」，避免幽灵写者与下一作业双写。
                log.error("记录作业 {} 句柄 {} 失败，尝试中止已启动作业", claimed.id(), handle, e);
                boolean stopped = false;
                try {
                    stopped = executor.cancelQuick(claimed, handle, completion);
                } catch (RuntimeException cancelError) {
                    log.warn("中止句柄写入失败的作业 {} 时出错: {}", claimed.id(), cancelError.getMessage());
                }
                if (stopped) {
                    BatchRun current = state.find(claimed.id()).orElse(claimed);
                    if (current.status() == null || !current.status().isTerminal()) {
                        completion.completed(claimed, BatchRunStatus.FAILED, 1, 0,
                                "提交后记录句柄失败: " + e.getMessage());
                    }
                } else {
                    // 必须摘出本实例心跳集合：否则 startMaintenance 每轮 heartbeat 会持续续命，
                    // staleRunning / leases.stale / checkLeaseOwners 永远选不中，对账形同虚设
                    liveRuns.remove(claimed.id());
                    log.error("作业 {} 已启动但句柄未落库且无法确认停止，已停止心跳并保留租约等待对账", claimed.id());
                }
            }
        }
    }

    /**
     * 失联租约的旧 owner 必须先停执行器才允许被接管。
     *
     * <p>心跳过期或运行已是终态都不等于「写者已停止」（markLost 就没停执行器），
     * 所以只有 cancel 返回 true 才放锁；停不掉就保持 owner、记审计等人工处理。</p>
     */
    private void reapStaleLeases() {
        Duration staleAfter = Duration.ofSeconds(Math.max(1,
                properties.getBatch().getState().getStaleAfterSeconds()));
        JobExecutor executor = executors.get(properties.getBatch().getExecutor());
        for (PipelineLease lease : leases.stale(Instant.now(), staleAfter)) {
            String tag = lease.lockKey() + "#" + lease.ownerRunId();
            BatchRun run = state.find(lease.ownerRunId()).orElse(null);
            boolean stopped = run != null && stopLeaseHolder(run, executor);
            if (stopped) {
                quarantineReported.remove(tag);
                // cancel 自己会写终态并释放租约；这里再兜一次，release 按 owner 过滤是幂等的
                leases.release(lease.lockKey(), lease.ownerRunId());
                if (audit != null) {
                    audit.record("batch.lease_taken", identity.id(),
                            Map.of("lock_key", lease.lockKey(), "old_owner", lease.ownerRunId()));
                }
                continue;
            }
            if (audit != null && quarantineReported.add(tag)) {
                log.warn("管道 {} 的租约仍被 {} 持有且执行器未被确认停止，暂停派发该管道", lease.lockKey(),
                        lease.ownerRunId());
                audit.record("batch.lease_quarantined", identity.id(),
                        Map.of("lock_key", lease.lockKey(), "run_id", lease.ownerRunId()));
            }
        }
    }

    /** 本实例的 RUNNING 作业如果丢了租约，不能继续写表，立即停执行器并落 FAILED。 */
    private void checkLeaseOwners() {
        for (String runId : liveRuns.snapshot()) {
            BatchRun run = state.find(runId).orElse(null);
            if (run == null || run.status() != BatchRunStatus.RUNNING) {
                continue;
            }
            String lockKey = LakeJobs.lockKeyOf(run.job());
            if (lockKey == null || leases.heldBy(lockKey, runId)) {
                continue;
            }
            log.warn("作业 {} 丢失管道租约 {}，中止执行", runId, lockKey);
            if (!stopLeaseHolder(run, executors.get(properties.getBatch().getExecutor()))) {
                // 连执行器都停不掉：租约已被别人拿走，至少把本实例记录标失败告警
                completion.completed(run, BatchRunStatus.FAILED, 1, 0, "管道租约丢失且无法中止执行器");
            }
        }
    }

    /** 终止旧执行器；只有返回 true 才表示写者已停止，调用方在此之前不得放锁。 */
    private boolean stopLeaseHolder(
            BatchRun run,
            JobExecutor executor) {
        boolean stopped = false;
        if (executor != null) {
            String handle = state.findHandle(run.id()).orElse(null);
            try {
                stopped = executor.cancelQuick(run, handle, completion);
            } catch (RuntimeException e) {
                log.warn("终止租约持有者 {} 失败: {}", run.id(), e.getMessage());
            }
        }
        if (audit != null) {
            audit.record("batch.lease_lost", identity.id(),
                    Map.of("run_id", run.id(), "stopped", String.valueOf(stopped)));
        }
        return stopped;
    }

    /**
     * 取消作业：QUEUED 直接落 ABORTED；RUNNING 由执行器先落 ABORTED，再停子进程 / 删 K8s Job。
     * 已终态的记录幂等返回，避免重复杀进程。
     *
     * <p>本地执行器在多实例下拿不到实际进程时返回 false，这里映射成 409：
     * 不能让调用方看到「已取消」而进程还在跑。</p>
     */
    public BatchRun cancel(String id) {
        return cancel(id, "batch-service", AuditContext.system());
    }

    /** 带操作者上下文的取消：审计事件必须记真实用户（actor + roles / client_ip / request_id）。 */
    public BatchRun cancel(
            String id,
            String actor,
            AuditContext auditContext) {
        String cancelActor = actor == null || actor.isBlank() ? "batch-service" : actor;
        AuditContext context = auditContext == null ? AuditContext.system() : auditContext;
        BatchRun run = state.find(id).orElse(null);
        if (run == null) {
            recordCancelMissing(cancelActor, context, id, "denied", "not-found");
            throw new ApiException(ErrorCode.BATCH_RUN_NOT_FOUND,
                    "没有这个运行记录: " + id, Map.of("runId", id));
        }
        if (run.status() == null || run.status().isTerminal()) {
            recordCancel(cancelActor, context, run, run.status() == null ? null : run.status().name(),
                    "noop", "already-terminal");
            return run;
        }
        if (run.status() == BatchRunStatus.QUEUED) {
            // 还没被认领，没有真实进程要停；终态写入不占名额（见 RunStateStore#finish）
            completion.completed(run, BatchRunStatus.ABORTED, null, 0, "用户取消排队作业");
            recordCancel(cancelActor, context, run, "QUEUED", "cancelled", null);
            return state.find(id).orElse(run.finished(BatchRunStatus.ABORTED, null, "用户取消排队作业", 0));
        }
        JobExecutor executor = executors.get(properties.getBatch().getExecutor());
        if (executor == null) {
            recordCancel(cancelActor, context, run, "RUNNING", "denied", "executor-unavailable");
            throw new ApiException(ErrorCode.BATCH_CANCEL_CONFLICT,
                    "当前执行器配置不可用，无法取消", Map.of("reason", "executor-unavailable"));
        }
        String handle = state.findHandle(id).orElse(null);
        if (!executor.cancel(run, handle, completion)) {
            recordCancel(cancelActor, context, run, "RUNNING", "denied", "executed-elsewhere");
            throw new ApiException(ErrorCode.BATCH_CANCEL_CONFLICT,
                    "作业由其他实例执行，当前实例无法停止本地进程；请等待失联对账或改用 K8s 执行器",
                    Map.of("reason", "executed-elsewhere"));
        }
        recordCancel(cancelActor, context, run, "RUNNING", "cancelled", null);
        return state.find(id).orElse(run.finished(BatchRunStatus.ABORTED, null, "用户取消作业", 0));
    }

    private void recordCancel(
            String actor,
            AuditContext auditContext,
            BatchRun run,
            String previousStatus,
            String outcome,
            String reason) {
        if (audit == null) {
            return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("run_id", run.id());
        fields.put("job", run.job());
        fields.put("previous_status", previousStatus);
        fields.put("outcome", outcome);
        if (reason != null) {
            fields.put("reason", reason);
        }
        audit.record("batch.cancel", actor, fields, auditContext);
    }

    private void recordCancelMissing(
            String actor,
            AuditContext auditContext,
            String runId,
            String outcome,
            String reason) {
        if (audit == null) {
            return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("run_id", runId);
        fields.put("outcome", outcome);
        if (reason != null) {
            fields.put("reason", reason);
        }
        audit.record("batch.cancel", actor, fields, auditContext);
    }

    @PreDestroy
    void shutdown() {
        timer.dispose();
    }
}
