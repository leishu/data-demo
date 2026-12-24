package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.governance.service.QualityNotificationService;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.observability.store.AuditBuffer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 质量作业 FAILED 时的通知钩子与失败隔离。 */
class JobCompletionServiceTest {

    private static BatchRun run(String job) {
        Instant now = Instant.parse("2026-12-24T01:00:00Z");
        return new BatchRun("run-1", job, "--job " + job, BatchRunStatus.RUNNING, null,
                now, null, null, null, "运行中", now, LocalDate.parse("2026-12-24"),
                RunKind.DAILY, null, 1);
    }

    private static QualityNotificationService recordingNotifier(List<String> runIds) {
        return new QualityNotificationService(null, null, null, null) {
            @Override
            public Outcome notifyFailedRun(String runId) {
                runIds.add(runId);
                return new Outcome(1, 0, 1, 0);
            }
        };
    }

    private static JobCompletionService completion(
            BatchJobServiceTest.InMemoryRunStateStore store,
            QualityNotificationService notifier) {
        JobCompletionService service = new JobCompletionService(
                store, new RunningRunRegistry(), new BatchHistoryService(null, null),
                new AuditService(new AuditBuffer()),
                new LakeMetrics(new SimpleMeterRegistry()), null);
        service.setQualityNotificationService(notifier);
        return service;
    }

    @Test
    void quality作业失败时触发通知且终态照常写入() throws Exception {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun batchRun = run(LakeJobs.QUALITY);
        store.insert(batchRun, "test");
        List<String> notified = new ArrayList<>();
        JobCompletionService service = completion(store, recordingNotifier(notified));

        service.completed(batchRun, BatchRunStatus.FAILED, 4, 1200L, "质量检查失败");
        long deadline = System.currentTimeMillis() + 2_000;
        while (notified.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }

        assertEquals(List.of("run-1"), notified);
        assertEquals(BatchRunStatus.FAILED, store.find("run-1").orElseThrow().status());
    }

    @Test
    void all作业失败时也触发质量通知() throws Exception {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun batchRun = run(LakeJobs.ALL);
        store.insert(batchRun, "test");
        List<String> notified = new ArrayList<>();
        JobCompletionService service = completion(store, recordingNotifier(notified));

        service.completed(batchRun, BatchRunStatus.FAILED, 4, 1500L, "质量检查失败");
        long deadline = System.currentTimeMillis() + 2_000;
        while (notified.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }

        assertEquals(List.of("run-1"), notified);
    }

    @Test
    void 非quality作业不触发质量通知() throws Exception {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun batchRun = run(LakeJobs.TRANSFORM);
        store.insert(batchRun, "test");
        List<String> notified = new ArrayList<>();
        JobCompletionService service = completion(store, recordingNotifier(notified));

        service.completed(batchRun, BatchRunStatus.FAILED, 1, 800L, "失败");
        Thread.sleep(50);

        assertTrue(notified.isEmpty());
    }

    @Test
    void 通知抛异常时终态不回滚() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun batchRun = run(LakeJobs.QUALITY);
        store.insert(batchRun, "test");
        QualityNotificationService throwing = new QualityNotificationService(null, null, null, null) {
            @Override
            public Outcome notifyFailedRun(String runId) {
                throw new IllegalStateException("通知通道不可用");
            }
        };
        JobCompletionService service = completion(store, throwing);

        service.completed(batchRun, BatchRunStatus.FAILED, 4, 1000L, "质量检查失败");

        assertEquals(BatchRunStatus.FAILED, store.find("run-1").orElseThrow().status(),
                "通知失败不能改变作业终态");
    }
}
