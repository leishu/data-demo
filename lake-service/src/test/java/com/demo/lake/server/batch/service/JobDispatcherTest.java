package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.batch.store.PipelineLeaseStore;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** 取消入口的状态语义：排队中可直接取消，本地跨实例取消必须明确拒绝 */
class JobDispatcherTest {

    @Test
    void 排队中取消直接落ABORTED() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        JobDispatcher dispatcher = newDispatcher(store, liveRuns, Map.of());
        BatchRun queued = new BatchRun("queued-1", LakeJobs.INIT, "--job init", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队");
        store.insert(queued, "svc-a");

        BatchRun canceled = dispatcher.cancel("queued-1");

        assertEquals(BatchRunStatus.ABORTED, canceled.status());
        assertEquals(BatchRunStatus.ABORTED, store.find("queued-1").orElseThrow().status());
    }

    @Test
    void 本地执行器跨实例取消返回409且不改状态() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        JobExecutor remote = new JobExecutor() {
            @Override
            public String start(
                    BatchRun run,
                    JobOutcomeListener listener) {
                throw new UnsupportedOperationException("测试替身不启动作业");
            }

            @Override
            public boolean cancel(
                    BatchRun run,
                    String handle,
                    JobOutcomeListener listener) {
                return false;
            }
        };
        JobDispatcher dispatcher = newDispatcher(store, liveRuns, Map.of("local", remote));
        BatchRun running = new BatchRun("running-1", LakeJobs.INIT, "--job init", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, "pid:123", "执行中");
        store.insert(running, "svc-b");

        ApiException thrown = assertThrows(ApiException.class,
                () -> dispatcher.cancel("running-1"));

        assertEquals(ErrorCode.BATCH_CANCEL_CONFLICT, thrown.code());
        assertEquals(BatchRunStatus.RUNNING, store.find("running-1").orElseThrow().status(),
                "拒绝取消时不能写「已中止」的假状态");
    }

    /** 失联租约必须先终止旧执行器，释放锁只能在终止之后 */
    @Test
    void 失租约先杀后抢() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("old-1", LakeJobs.TRANSFORM, "--job transform", BatchRunStatus.RUNNING,
                null, Instant.now(), null, null, "pid:1", "执行中"), "svc-a");

        List<String> events = new ArrayList<>();
        PipelineLeaseStore leases = new PipelineLeaseStore() {
            @Override
            public void ensure(String... lockKeys) {
            }

            @Override
            public Optional<PipelineLease> find(String lockKey) {
                return Optional.empty();
            }

            @Override
            public boolean acquire(
                    String lockKey,
                    String runId,
                    Instant now,
                    Duration staleAfter) {
                events.add("acquire");
                return true;
            }

            @Override
            public void release(String lockKey, String runId) {
                events.add("release");
            }

            @Override
            public boolean heldBy(String lockKey, String runId) {
                return false;
            }

            @Override
            public List<PipelineLease> stale(Instant now, Duration staleAfter) {
                return List.of(new PipelineLease(LakeJobs.ORDERS_PIPELINE, "old-1", 0L, 0L));
            }
        };
        JobExecutor executor = new JobExecutor() {
            @Override
            public String start(BatchRun run, JobOutcomeListener listener) {
                throw new UnsupportedOperationException("测试替身不启动作业");
            }

            @Override
            public boolean cancel(
                    BatchRun run,
                    String handle,
                    JobOutcomeListener listener) {
                events.add("cancel");
                return true;
            }
        };
        JobDispatcher dispatcher = newDispatcher(store, leases, liveRuns, Map.of("local", executor));

        dispatcher.dispatch();

        assertEquals(List.of("cancel", "release"), events, "确认旧执行器已终止之前不能释放租约");
    }

    private static JobDispatcher newDispatcher(
            BatchJobServiceTest.InMemoryRunStateStore store,
            RunningRunRegistry liveRuns,
            Map<String, JobExecutor> executors) {
        JobCompletionService completion = new JobCompletionService(store, liveRuns, null, null, null) {
            @Override
            public void completed(
                    BatchRun run,
                    BatchRunStatus status,
                    Integer exitCode,
                    long elapsedMs,
                    String message) {
                store.finish(run.finished(status, exitCode, message, elapsedMs));
            }
        };
        return newDispatcher(store, null, liveRuns, executors);
    }

    private static JobDispatcher newDispatcher(
            BatchJobServiceTest.InMemoryRunStateStore store,
            PipelineLeaseStore leases,
            RunningRunRegistry liveRuns,
            Map<String, JobExecutor> executors) {
        JobCompletionService completion = new JobCompletionService(store, liveRuns, null, null, null) {
            @Override
            public void completed(
                    BatchRun run,
                    BatchRunStatus status,
                    Integer exitCode,
                    long elapsedMs,
                    String message) {
                store.finish(run.finished(status, exitCode, message, elapsedMs));
            }
        };
        return new JobDispatcher(store, leases, executors, completion, new BatchIdentity(), liveRuns,
                new LakeMetrics(new SimpleMeterRegistry()), null, new LakeProperties(), Schedulers.immediate());
    }
}
