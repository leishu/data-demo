package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.DependencyGraphView;
import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.batch.store.PipelineLeaseStore;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DependencyGraphServiceTest {

    private static final LocalDate DATE = LocalDate.parse("2026-12-24");

    private LakeProperties properties() {
        LakeProperties properties = new LakeProperties();
        LakeProperties.Batch batch = properties.getBatch();
        batch.setDependencies(Map.of("transform", "ingest", "quality", "transform"));
        batch.setReadinessJobs(List.of("ingest"));
        batch.setReadinessSources(Map.of("ingest", "orders"));
        batch.setQualityGateJobs(List.of("show"));
        return properties;
    }

    private static BatchRun run(
            String id,
            String job,
            BatchRunStatus status,
            LocalDate logicalDate,
            Long durationMs) {
        return new BatchRun(id, job, "--job " + job, status, 0,
                Instant.parse("2026-12-24T01:00:00Z"), Instant.parse("2026-12-24T01:05:00Z"),
                durationMs, "/tmp/" + id + ".log", null,
                Instant.parse("2026-12-24T00:59:00Z"), logicalDate, RunKind.DAILY, null, 1);
    }

    @Test
    void 依赖图展开拓扑链与闸门并叠加当日运行状态() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        store.insert(run("r-ingest", "ingest", BatchRunStatus.SUCCEEDED, DATE, 1000L), "test");
        store.insert(run("r-transform", "transform", BatchRunStatus.FAILED, DATE, 2000L), "test");
        DependencyGraphService service = new DependencyGraphService(properties(), store, null);

        DependencyGraphView view = service.graph(DATE);

        assertEquals(DATE, view.logicalDate());
        assertEquals(List.of("ingest", "transform", "quality"), view.chain());
        assertTrue(view.edges().stream()
                .anyMatch(edge -> "ingest".equals(edge.from()) && "transform".equals(edge.to())));
        assertTrue(view.edges().stream()
                .anyMatch(edge -> "transform".equals(edge.from()) && "quality".equals(edge.to())));

        DependencyGraphView.NodeView transform = view.nodes().stream()
                .filter(node -> "transform".equals(node.job())).findFirst().orElseThrow();
        assertTrue(transform.dependencyReady(), "ingest 当日成功过，transform 应放行");
        assertEquals(BatchRunStatus.FAILED, transform.latestRun().status());

        DependencyGraphView.NodeView quality = view.nodes().stream()
                .filter(node -> "quality".equals(node.job())).findFirst().orElseThrow();
        assertFalse(quality.dependencyReady(), "transform 当日未成功，quality 应被依赖门阻断");
        assertTrue(quality.blockedReasons().stream()
                .anyMatch(reason -> reason.contains("前置作业未成功: transform")));

        DependencyGraphView.NodeView ingest = view.nodes().stream()
                .filter(node -> "ingest".equals(node.job())).findFirst().orElseThrow();
        assertTrue(ingest.readinessRequired());
        assertEquals("orders", ingest.readinessSource());
        assertTrue(ingest.succeeded());

        DependencyGraphView.NodeView show = view.nodes().stream()
                .filter(node -> "show".equals(node.job())).findFirst().orElseThrow();
        assertTrue(show.qualityGate());

        assertTrue(view.gates().stream().anyMatch(gate ->
                "dependency".equals(gate.key()) && "BLOCKED".equals(gate.status())));
        assertTrue(view.gates().stream().anyMatch(gate ->
                "readiness".equals(gate.key()) && "CONFIGURED".equals(gate.status())));
        assertTrue(view.gates().stream().anyMatch(gate ->
                "quality_gate".equals(gate.key()) && "CONFIGURED".equals(gate.status())));
    }

    @Test
    void 逻辑日为空按UTC今天且默认配置无依赖() {
        DependencyGraphService service = new DependencyGraphService(
                new LakeProperties(), new BatchJobServiceTest.InMemoryRunStateStore(), null);

        DependencyGraphView view = service.graph(null);

        assertEquals(LocalDate.now(ZoneOffset.UTC), view.logicalDate());
        assertTrue(view.chain().isEmpty());
        assertEquals(14, view.nodes().size());
        assertTrue(view.nodes().stream().allMatch(DependencyGraphView.NodeView::dependencyReady));
        assertTrue(view.gates().stream().anyMatch(gate ->
                "readiness".equals(gate.key()) && "OFF".equals(gate.status())));
    }

    @Test
    void 老记录无逻辑日时按派生幂等键回退兼容提交判据() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun legacy = new BatchRun("r-legacy", "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                Instant.parse("2026-12-24T01:00:00Z"), Instant.parse("2026-12-24T01:05:00Z"),
                1000L, "/tmp/r-legacy.log", null,
                Instant.parse("2026-12-24T00:59:00Z"), null, null, null, 1);
        store.insert(legacy, "test");
        store.recordIdempotency("lake-ingest-2026-12-24", "r-legacy");
        DependencyGraphService service = new DependencyGraphService(properties(), store, null);

        DependencyGraphView view = service.graph(DATE);

        DependencyGraphView.NodeView ingest = view.nodes().stream()
                .filter(node -> "ingest".equals(node.job())).findFirst().orElseThrow();
        assertTrue(ingest.succeeded(), "老记录命中派生幂等键时应按成功过处理");
        DependencyGraphView.NodeView transform = view.nodes().stream()
                .filter(node -> "transform".equals(node.job())).findFirst().orElseThrow();
        assertTrue(transform.dependencyReady(), "与提交侧回退判据一致，transform 应放行");
    }

    @Test
    void 老记录跨runKind时任一成功即放行() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun dailyOk = new BatchRun("legacy-daily", "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                Instant.parse("2026-12-24T01:00:00Z"), Instant.parse("2026-12-24T01:01:00Z"),
                1000L, "/tmp/legacy-daily.log", null,
                Instant.parse("2026-12-24T00:59:00Z"), null, null, null, 1);
        BatchRun backfillFailed = new BatchRun("legacy-backfill", "ingest", "--job ingest", BatchRunStatus.FAILED, 3,
                Instant.parse("2026-12-24T02:00:00Z"), Instant.parse("2026-12-24T02:01:00Z"),
                1000L, "/tmp/legacy-backfill.log", "失败",
                Instant.parse("2026-12-24T01:59:00Z"), null, null, null, 1);
        store.insert(dailyOk, "test");
        store.insert(backfillFailed, "test");
        store.recordIdempotency("lake-ingest-2026-12-24", dailyOk.id());
        store.recordIdempotency("lake-backfill-ingest-2026-12-24", backfillFailed.id());
        DependencyGraphService service = new DependencyGraphService(properties(), store, null);

        DependencyGraphView view = service.graph(DATE);

        DependencyGraphView.NodeView ingest = view.nodes().stream()
                .filter(node -> "ingest".equals(node.job())).findFirst().orElseThrow();
        assertTrue(ingest.succeeded(), "任一派生键成功过即算成功过");
        assertEquals("legacy-backfill", ingest.latestRun().id(), "最新运行仍展示开始时间最新一条");
        DependencyGraphView.NodeView transform = view.nodes().stream()
                .filter(node -> "transform".equals(node.job())).findFirst().orElseThrow();
        assertTrue(transform.dependencyReady(), "与提交侧共享判据后，daily/backfill 都应放行");
    }

    @Test
    void 只有backfill派生键的老记录也按成功过处理() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchRun backfillOk = new BatchRun("legacy-backfill", "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                Instant.parse("2026-12-24T01:00:00Z"), Instant.parse("2026-12-24T01:01:00Z"),
                1000L, "/tmp/legacy-backfill.log", null,
                Instant.parse("2026-12-24T00:59:00Z"), null, null, null, 1);
        store.insert(backfillOk, "test");
        store.recordIdempotency("lake-backfill-ingest-2026-12-24", backfillOk.id());
        DependencyGraphService service = new DependencyGraphService(properties(), store, null);

        DependencyGraphView view = service.graph(DATE);

        DependencyGraphView.NodeView transform = view.nodes().stream()
                .filter(node -> "transform".equals(node.job())).findFirst().orElseThrow();
        assertTrue(transform.dependencyReady());
    }

    @Test
    void 租约持有者无活跃心跳时标为僵死而非忙碌() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore() {
            @Override
            public List<BatchRun> staleRunning(Instant before) {
                return recent(10);
            }
        };
        store.insert(new BatchRun("stale-owner", "ingest", "--job ingest", BatchRunStatus.RUNNING, null,
                Instant.now().minusSeconds(900), null, null, "/tmp/stale.log", null,
                Instant.now().minusSeconds(901), DATE, RunKind.DAILY, null, 1), "test");
        PipelineLeaseStore leaseStore = new PipelineLeaseStore() {
            @Override
            public void ensure(String... lockKeys) {
            }

            @Override
            public Optional<PipelineLease> find(String lockKey) {
                return Optional.of(new PipelineLease(lockKey, "stale-owner", 1L, 1L));
            }

            @Override
            public boolean acquire(
                    String lockKey,
                    String runId,
                    Instant now) {
                return false;
            }

            @Override
            public void release(String lockKey, String runId) {
            }

            @Override
            public boolean heldBy(String lockKey, String runId) {
                return false;
            }

            @Override
            public List<PipelineLease> stale(Instant now, Duration staleAfter) {
                return List.of();
            }
        };
        DependencyGraphService service = new DependencyGraphService(properties(), store, leaseStore);

        DependencyGraphView view = service.graph(DATE);

        DependencyGraphView.GateView leaseGate = view.gates().stream()
                .filter(gate -> "lease".equals(gate.key())).findFirst().orElseThrow();
        assertEquals("STALE", leaseGate.status(), "失联持有者不能显示成 BUSY");
    }

    @Test
    void 状态库不可读时降级提示并按阻断处理() {
        DependencyGraphService service = new DependencyGraphService(
                properties(), new FailingRunStateStore(), null);

        DependencyGraphView view = service.graph(DATE);

        assertFalse(view.warnings().isEmpty());
        DependencyGraphView.NodeView transform = view.nodes().stream()
                .filter(node -> "transform".equals(node.job())).findFirst().orElseThrow();
        assertFalse(transform.dependencyReady());
        assertTrue(transform.blockedReasons().stream().anyMatch(reason -> reason.contains("状态不可读")));
        DependencyGraphView.GateView dependencyGate = view.gates().stream()
                .filter(gate -> "dependency".equals(gate.key())).findFirst().orElseThrow();
        assertEquals("UNKNOWN", dependencyGate.status(), "状态库不可读时依赖闸门不能显示 OK");
    }

    /** 状态库抛异常：验证降级路径不把接口打成 500。 */
    private static final class FailingRunStateStore extends BatchJobServiceTest.InMemoryRunStateStore {

        @Override
        public boolean hasSucceeded(String job, LocalDate logicalDate) {
            throw new IllegalStateException("state unavailable");
        }

        @Override
        public Optional<BatchRun> findLatestByLogicalDate(
                String job,
                LocalDate logicalDate) {
            throw new IllegalStateException("state unavailable");
        }
    }
}
