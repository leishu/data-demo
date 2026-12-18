package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.batch.store.PipelineLeaseStore;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.observability.store.AuditBuffer;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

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
        PipelineLeaseStore leases = fakeLeases(events, "old-1");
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

    /** 停不掉旧执行器时保持租约占用，不落假终态 */
    @Test
    void 停止失败时租约保持占用() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("old-2", LakeJobs.TRANSFORM, "--job transform", BatchRunStatus.RUNNING,
                null, Instant.now(), null, null, "pid:2", "执行中"), "svc-a");

        List<String> events = new ArrayList<>();
        JobDispatcher dispatcher = newDispatcher(store, fakeLeases(events, "old-2"), liveRuns,
                Map.of("local", fakeExecutor(events, false)));

        dispatcher.dispatch();

        assertEquals(List.of("cancel"), events, "未确认停止前不得释放租约");
        assertEquals(BatchRunStatus.RUNNING, store.find("old-2").orElseThrow().status(),
                "停不掉时不能写「已中止」的假状态");
    }

    /** 停不掉的租约每轮都会被扫到，但审计只能记一次，否则秒级刷屏把真正要处理的那条淹掉 */
    @Test
    void 停不掉的租约只记一次隔离审计() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("old-3", LakeJobs.TRANSFORM, "--job transform", BatchRunStatus.RUNNING,
                null, Instant.now(), null, null, "pid:3", "执行中"), "svc-a");

        List<String> events = new ArrayList<>();
        List<String> auditEvents = new ArrayList<>();
        JobDispatcher dispatcher = newDispatcher(store, fakeLeases(events, "old-3"), liveRuns,
                Map.of("local", fakeExecutor(events, false)), recordingAudit(auditEvents));

        dispatcher.dispatch();
        dispatcher.dispatch();

        assertEquals(1, auditEvents.stream().filter("batch.lease_quarantined"::equals).count(),
                "同一 (lockKey, owner) 只记一次: " + auditEvents);
        assertEquals(2, events.stream().filter("cancel"::equals).count(), "每轮仍要重试终止旧执行器");
    }

    @Test
    void 句柄写入失败且停不掉执行体时不能释放租约() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore() {
            @Override
            public void setHandle(String runId, String handle) {
                throw new IllegalStateException("state db down");
            }
        };
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("queued-h1", LakeJobs.TRANSFORM, "--job transform", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队"), "svc-a");
        List<String> events = new ArrayList<>();
        JobExecutor executor = new JobExecutor() {
            @Override
            public String start(
                    BatchRun run,
                    JobOutcomeListener listener) {
                return "pid:42";
            }

            @Override
            public boolean cancel(
                    BatchRun run,
                    String handle,
                    JobOutcomeListener listener) {
                events.add("cancel:" + handle);
                return false;
            }
        };
        JobDispatcher dispatcher = newDispatcher(store, null, liveRuns, Map.of("local", executor));

        dispatcher.dispatch();

        assertEquals(List.of("cancel:pid:42"), events, "句柄落库失败必须尝试中止已启动作业");
        assertEquals(BatchRunStatus.RUNNING, store.find("queued-h1").orElseThrow().status(),
                "停不掉时不能写 FAILED 释放租约/名额");
        assertTrue(liveRuns.snapshot().isEmpty(),
                "停不掉时必须摘出心跳集合，否则每轮 heartbeat 会续命让对账永远选不中");
    }

    @Test
    void 取消已终态记录也记noop审计() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("done-c1", LakeJobs.INIT, "--job init", BatchRunStatus.SUCCEEDED, null,
                Instant.now(), null, null, null, "已完成"), "svc-a");
        AuditBuffer buffer = new AuditBuffer();
        JobDispatcher dispatcher = newDispatcher(store, null, liveRuns, Map.of(), new AuditService(buffer));

        dispatcher.cancel("done-c1", "alice", AuditContext.system());

        AuditEvent event = buffer.recent(5).stream()
                .filter(item -> "batch.cancel".equals(item.event()))
                .findFirst().orElseThrow();
        assertEquals("noop", event.fields().get("outcome"));
        assertEquals("already-terminal", event.fields().get("reason"));
        assertEquals("SUCCEEDED", event.fields().get("previous_status"));
    }

    @Test
    void 用户取消作业记下真实操作者与请求上下文() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        store.insert(new BatchRun("queued-c1", LakeJobs.INIT, "--job init", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队"), "svc-a");
        AuditBuffer buffer = new AuditBuffer();
        AuditService audit = new AuditService(buffer);
        JobDispatcher dispatcher = newDispatcher(store, null, liveRuns, Map.of(), audit);

        dispatcher.cancel("queued-c1", "alice",
                new AuditContext(List.of("BATCH"), "10.1.2.3", AuditContext.IP_SOURCE_SOCKET,
                        "req-9", "inst-1", null));

        AuditEvent event = buffer.recent(5).stream()
                .filter(item -> "batch.cancel".equals(item.event()))
                .findFirst().orElseThrow();
        assertEquals("alice", event.actor(), "取消审计要记真实用户，不是 batch-service");
        assertEquals("BATCH", event.fields().get("roles"));
        assertEquals("10.1.2.3", event.fields().get("client_ip"));
        assertEquals("req-9", event.fields().get("request_id"));
        assertEquals("cancelled", event.fields().get("outcome"));
    }

    private static AuditService recordingAudit(
            List<String> events) {
        return new AuditService(null) {
            @Override
            public String record(
                    String event,
                    String actor,
                    Map<String, Object> fields) {
                events.add(event);
                return event;
            }
        };
    }

    private static PipelineLeaseStore fakeLeases(
            List<String> events,
            String staleRunId) {
        return new PipelineLeaseStore() {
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
                    Instant now) {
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
                return List.of(new PipelineLease(LakeJobs.ORDERS_PIPELINE, staleRunId, 0L, 0L));
            }
        };
    }

    private static JobExecutor fakeExecutor(
            List<String> events,
            boolean cancelResult) {
        return new JobExecutor() {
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
                return cancelResult;
            }
        };
    }

    private static JobDispatcher newDispatcher(
            BatchJobServiceTest.InMemoryRunStateStore store,
            RunningRunRegistry liveRuns,
            Map<String, JobExecutor> executors) {
        JobCompletionService completion = new JobCompletionService(store, liveRuns, null, null, null, null) {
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
        return newDispatcher(store, leases, liveRuns, executors, null);
    }

    private static JobDispatcher newDispatcher(
            BatchJobServiceTest.InMemoryRunStateStore store,
            PipelineLeaseStore leases,
            RunningRunRegistry liveRuns,
            Map<String, JobExecutor> executors,
            AuditService audit) {
        JobCompletionService completion = new JobCompletionService(store, liveRuns, null, null, null, null) {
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
                new LakeMetrics(new SimpleMeterRegistry()), audit, new LakeProperties(), Schedulers.immediate());
    }
}
