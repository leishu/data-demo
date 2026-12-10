package com.demo.lake.server.batch.service;

import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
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
import java.util.Map;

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
    private final Map<String, JobExecutor> executors;
    private final JobCompletionService completion;
    private final BatchIdentity identity;
    private final RunningRunRegistry liveRuns;
    private final LakeMetrics metrics;
    private final LakeProperties properties;
    private final Scheduler blocking;
    private final Disposable.Composite timer = Disposables.composite();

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
            JobExecutor executor = executors.get(properties.getBatch().getExecutor());
            if (executor == null) {
                completion.completed(claimed, BatchRunStatus.FAILED, 1, 0,
                        "未知执行器: " + properties.getBatch().getExecutor());
                continue;
            }
            // started_ms 在认领时已改为执行开始时刻，排队耗时取 queued_ms（旧记录缺列时回退到开始时刻）
            Instant queuedAt = claimed.queuedAt() == null ? claimed.startedAt() : claimed.queuedAt();
            metrics.queueWait(claimed.job(), System.currentTimeMillis() - queuedAt.toEpochMilli());
            try {
                String handle = executor.start(claimed, completion);
                state.setHandle(claimed.id(), handle);
                log.info("调度作业 {} -> {} handle={}", claimed.id(), claimed.job(), handle);
            } catch (RuntimeException e) {
                log.error("提交作业 {} 失败", claimed.id(), e);
                completion.completed(claimed, BatchRunStatus.FAILED, 1, 0, "提交失败: " + e.getMessage());
            }
        }
    }

    /**
     * 取消作业：QUEUED 直接落 ABORTED；RUNNING 由执行器先落 ABORTED，再停子进程 / 删 K8s Job。
     * 已终态的记录幂等返回，避免重复杀进程。
     *
     * <p>本地执行器在多实例下拿不到实际进程时返回 false，这里映射成 409：
     * 不能让调用方看到「已取消」而进程还在跑。</p>
     */
    public BatchRun cancel(String id) {
        BatchRun run = state.find(id).orElseThrow(() ->
                new ApiException(ErrorCode.BATCH_RUN_NOT_FOUND,
                        "没有这个运行记录: " + id, Map.of("runId", id)));
        if (run.status() == null || run.status().isTerminal()) {
            return run;
        }
        if (run.status() == BatchRunStatus.QUEUED) {
            // 还没被认领，没有真实进程要停；终态写入不占名额（见 RunStateStore#finish）
            completion.completed(run, BatchRunStatus.ABORTED, null, 0, "用户取消排队作业");
            return state.find(id).orElse(run.finished(BatchRunStatus.ABORTED, null, "用户取消排队作业", 0));
        }
        JobExecutor executor = executors.get(properties.getBatch().getExecutor());
        if (executor == null) {
            throw new ApiException(ErrorCode.BATCH_CANCEL_CONFLICT,
                    "当前执行器配置不可用，无法取消", Map.of("reason", "executor-unavailable"));
        }
        String handle = state.findHandle(id).orElse(null);
        if (!executor.cancel(run, handle, completion)) {
            throw new ApiException(ErrorCode.BATCH_CANCEL_CONFLICT,
                    "作业由其他实例执行，当前实例无法停止本地进程；请等待失联对账或改用 K8s 执行器",
                    Map.of("reason", "executed-elsewhere"));
        }
        return state.find(id).orElse(run.finished(BatchRunStatus.ABORTED, null, "用户取消作业", 0));
    }

    @PreDestroy
    void shutdown() {
        timer.dispose();
    }
}
