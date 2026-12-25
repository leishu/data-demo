package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.server.batch.model.BatchInsightsView;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchInsightsServiceTest {

    private static final Instant NOW = Instant.now();

    private static BatchRun run(
            String id,
            String job,
            BatchRunStatus status,
            Long durationMs,
            FailureClass failureClass) {
        return new BatchRun(id, job, "--job " + job, status, 0,
                NOW.minusSeconds(60), NOW, durationMs, "/tmp/" + id + ".log", null,
                NOW.minusSeconds(61), LocalDate.now(ZoneOffset.UTC), RunKind.DAILY, failureClass, 1);
    }

    @Test
    void 聚合成功率耗时与失败分级() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        store.insert(run("r1", "ingest", BatchRunStatus.SUCCEEDED, 1000L, null), "test");
        store.insert(run("r2", "ingest", BatchRunStatus.FAILED, 3000L, FailureClass.RETRYABLE), "test");
        store.insert(run("r3", "transform", BatchRunStatus.SUCCEEDED, 2000L, null), "test");
        store.insert(run("r4", "quality", BatchRunStatus.FAILED, 4000L, FailureClass.BLOCKING), "test");
        store.insert(run("r5", "quality", BatchRunStatus.QUEUED, null, null), "test");
        BatchInsightsService service = new BatchInsightsService(store, new LakeProperties());

        BatchInsightsView view = service.insights(7);

        assertEquals(7, view.windowDays());
        assertEquals(4, view.totalRuns());
        assertEquals(2, view.succeededRuns());
        assertEquals(2, view.failedRuns());
        assertEquals(0.5, view.successRate(), 1e-9);
        assertEquals(2500L, view.averageDurationMs());
        assertEquals(4000L, view.p95DurationMs());
        assertEquals(1, view.retryableFailures());
        assertEquals(0, view.manualFailures());
        assertEquals(1, view.blockingFailures());
        assertEquals(1, view.queuedCount());
        assertEquals(3, view.jobs().size());

        BatchInsightsView.JobInsightView ingest = view.jobs().stream()
                .filter(job -> "ingest".equals(job.job())).findFirst().orElseThrow();
        assertEquals(2, ingest.totalRuns());
        assertEquals(1, ingest.succeededRuns());
        assertEquals(0.5, ingest.successRate(), 1e-9);
        assertEquals(2000L, ingest.averageDurationMs());
        assertEquals("数据入湖", ingest.title());
    }

    @Test
    void 无终态记录时指标为空而不是零() {
        BatchInsightsService service = new BatchInsightsService(
                new BatchJobServiceTest.InMemoryRunStateStore(), new LakeProperties());

        BatchInsightsView view = service.insights(null);

        assertEquals(7, view.windowDays());
        assertEquals(0, view.totalRuns());
        assertNull(view.successRate());
        assertNull(view.averageDurationMs());
        assertNull(view.p95DurationMs());
        assertTrue(view.jobs().isEmpty());
    }

    @Test
    void 窗口天数按上下限夹取() {
        BatchInsightsService service = new BatchInsightsService(
                new BatchJobServiceTest.InMemoryRunStateStore(), new LakeProperties());

        assertEquals(90, service.insights(1000).windowDays());
        assertEquals(1, service.insights(0).windowDays());
        assertEquals(1, service.insights(-5).windowDays());
    }

    @Test
    void 状态库不可读时降级为空聚合与提示() {
        BatchInsightsService service = new BatchInsightsService(new FailingRunStateStore(), new LakeProperties());

        BatchInsightsView view = service.insights(7);

        assertEquals(0, view.totalRuns());
        assertFalse(view.warnings().isEmpty());
    }

    @Test
    void 按逻辑日窗口过滤并忽略窗口外记录() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        store.insert(runWithLogicalDate("in-window", today.minusDays(1), 1000L), "test");
        store.insert(runWithLogicalDate("out-window", today.minusDays(30), 9000L), "test");
        store.insert(runWithLogicalDate("no-date", null, 5000L), "test");
        BatchInsightsService service = new BatchInsightsService(store, new LakeProperties());

        BatchInsightsView view = service.insights(7);

        assertEquals(1, view.totalRuns());
        assertEquals(1000L, view.averageDurationMs());
    }

    @Test
    void 超过最大条数时截断并给出提示() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        for (int i = 0; i < BatchInsightsService.MAX_RUNS + 1; i++) {
            store.insert(runWithLogicalDate("bulk-" + i, today, 1000L), "test");
        }
        BatchInsightsService service = new BatchInsightsService(store, new LakeProperties());

        BatchInsightsView view = service.insights(7);

        assertEquals(BatchInsightsService.MAX_RUNS, view.totalRuns());
        assertTrue(view.warnings().stream().anyMatch(warning -> warning.contains("超过")));
    }

    private static BatchRun runWithLogicalDate(
            String id,
            LocalDate logicalDate,
            Long durationMs) {
        return new BatchRun(id, "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                NOW.minusSeconds(60), NOW, durationMs, "/tmp/" + id + ".log", null,
                NOW.minusSeconds(61), logicalDate, RunKind.DAILY, null, 1);
    }

    private static final class FailingRunStateStore extends BatchJobServiceTest.InMemoryRunStateStore {

        @Override
        public List<BatchRun> recentByLogicalDate(
                LocalDate from,
                LocalDate to,
                int limit) {
            throw new IllegalStateException("state unavailable");
        }

        @Override
        public int runningCount() {
            throw new IllegalStateException("state unavailable");
        }
    }
}
