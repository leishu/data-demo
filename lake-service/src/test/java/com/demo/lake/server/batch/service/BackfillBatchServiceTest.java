package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BackfillBatchView;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.JdbcBackfillBatchStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** P1 回填批次：DAG 展开、逐日逐作业提交、单步拒绝不阻断、进度计数与校验。 */
class BackfillBatchServiceTest {

    private static JdbcBackfillBatchStore store() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("org.h2.Driver");
        dataSource.setUrl("jdbc:h2:mem:backfill-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUsername("sa");
        dataSource.setPassword("");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        JdbcBackfillBatchStore store = new JdbcBackfillBatchStore(jdbc);
        store.init();
        jdbc.execute(com.demo.lake.server.support.StateDbDdl.batchRuns());
        return store;
    }

    /** 记录每次 submit 的 (作业, 逻辑日, 已满足前置集合)，便于断言 DAG 顺序与豁免传递。 */
    private record SubmitCall(String job, LocalDate date, Set<String> satisfied) {
    }

    private static final class StubJobService extends BatchJobService {
        private final List<SubmitCall> calls = new ArrayList<>();
        private final LocalDate rejectDate;
        private String rejectJob;

        private StubJobService(LocalDate rejectDate) {
            super(null, null, null, null, null, null, null, null, null, null, Schedulers.immediate());
            this.rejectDate = rejectDate;
        }

        private StubJobService reject(String job, LocalDate date) {
            this.rejectJob = job;
            return this;
        }

        @Override
        public BatchRun submit(
                String job,
                String idempotencyKey,
                LocalDate logicalDateRaw,
                String runKindHeader,
                String actor,
                AuditContext auditContext,
                Set<String> satisfiedDependencies) {
            calls.add(new SubmitCall(job, logicalDateRaw, Set.copyOf(satisfiedDependencies)));
            if (rejectDate != null && rejectDate.equals(logicalDateRaw)
                    && (rejectJob == null || rejectJob.equals(job))) {
                throw new ApiException(ErrorCode.BATCH_NOT_READY, "前置作业未完成: " + job,
                        Map.of("dependency", job));
            }
            return new BatchRun("run-" + job + "-" + logicalDateRaw, job, "cmd", BatchRunStatus.QUEUED, null,
                    Instant.now(), null, null, null, "已排队", Instant.now(), logicalDateRaw,
                    com.demo.lake.common.batch.RunKind.BACKFILL, null, 1);
        }
    }

    private static BackfillBatchService service(
            JdbcBackfillBatchStore store,
            StubJobService jobService,
            Map<String, String> dependencies) {
        LakeProperties properties = new LakeProperties();
        properties.getBatch().setDependencies(dependencies);
        return new BackfillBatchService(jobService, store, properties, Schedulers.immediate());
    }

    @Test
    void 创建回填批次逐日提交且单日拒绝不阻断其他日期() {
        JdbcBackfillBatchStore store = store();
        StubJobService jobService = new StubJobService(LocalDate.parse("2026-12-02"));
        BackfillBatchService service = service(store, jobService, Map.of());

        BackfillBatchView batch = service.create("ingest", LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-03"), "bf-test", "operator", AuditContext.system());

        assertEquals(3, batch.totalDays());
        assertEquals(List.of("ingest"), batch.jobs());
        assertEquals(3, batch.days().size());
        assertEquals(3, batch.counts().total());
        assertEquals(1, batch.counts().rejected());
        assertEquals(2, batch.counts().pending());
        assertEquals("REJECTED", batch.days().get(1).submitStatus());
        assertEquals("bf-test", batch.batchKey());

        BackfillBatchView.ListView list = service.list(10);
        assertTrue(list.warnings().isEmpty());
        assertEquals(1, list.batches().size());
        assertEquals(batch.batchId(), list.batches().getFirst().batchId());
    }

    @Test
    void 选下游作业时按DAG拓扑序连带前置并逐日提交() {
        JdbcBackfillBatchStore store = store();
        StubJobService jobService = new StubJobService(null);
        BackfillBatchService service = service(store, jobService,
                Map.of("transform", "ingest", "quality", "transform"));

        BackfillBatchView batch = service.create("quality", LocalDate.parse("2026-12-23"),
                LocalDate.parse("2026-12-24"), null, "operator", AuditContext.system());

        assertEquals(List.of("ingest", "transform", "quality"), batch.jobs());
        assertEquals(2, batch.totalDays());
        assertEquals(6, batch.days().size());
        assertEquals(6, batch.counts().pending());
        assertEquals(6, jobService.calls.size());

        // 以逻辑日为主序、天内按 DAG 序：每天 ingest → transform → quality
        assertEquals(List.of(
                new SubmitCall("ingest", LocalDate.parse("2026-12-23"), Set.of()),
                new SubmitCall("transform", LocalDate.parse("2026-12-23"), Set.of("ingest")),
                new SubmitCall("quality", LocalDate.parse("2026-12-23"), Set.of("ingest", "transform")),
                new SubmitCall("ingest", LocalDate.parse("2026-12-24"), Set.of()),
                new SubmitCall("transform", LocalDate.parse("2026-12-24"), Set.of("ingest")),
                new SubmitCall("quality", LocalDate.parse("2026-12-24"), Set.of("ingest", "transform"))),
                jobService.calls);

        // 明细 step 与 job 落库顺序正确，读取列表时能还原作业链
        BackfillBatchView reloaded = service.list(10).batches().getFirst();
        assertEquals(List.of("ingest", "transform", "quality"), reloaded.jobs());
        assertEquals(0, reloaded.days().get(0).step());
        assertEquals("ingest", reloaded.days().get(0).job());
        assertEquals("quality", reloaded.days().get(5).job());
    }

    @Test
    void 某一步被拒时下游不豁免该前置但仍继续提交() {
        JdbcBackfillBatchStore store = store();
        StubJobService jobService = new StubJobService(LocalDate.parse("2026-12-23")).reject("ingest",
                LocalDate.parse("2026-12-23"));
        BackfillBatchService service = service(store, jobService, Map.of("transform", "ingest"));

        BackfillBatchView batch = service.create("transform", LocalDate.parse("2026-12-23"),
                LocalDate.parse("2026-12-24"), null, "operator", AuditContext.system());

        assertEquals(4, batch.days().size());
        assertEquals(1, batch.counts().rejected());
        assertEquals(3, batch.counts().pending());
        // 第一天 ingest 被拒，transform 的 satisfied 不含 ingest；第二天正常
        assertEquals(Set.of(), jobService.calls.get(1).satisfied());
        assertEquals(Set.of("ingest"), jobService.calls.get(3).satisfied());
    }

    @Test
    void 依赖配置存在环时拒绝创建() {
        BackfillBatchService service = service(store(), new StubJobService(null),
                Map.of("transform", "ingest", "ingest", "transform"));
        ApiException e = assertThrows(ApiException.class, () -> service.create("transform",
                LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-01"), null,
                "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, e.code());
    }

    @Test
    void 回填批次校验作业白名单与跨度() {
        BackfillBatchService service = service(store(), new StubJobService(null), Map.of());
        LocalDate from = LocalDate.parse("2026-12-01");

        ApiException unknown = assertThrows(ApiException.class, () ->
                service.create("no-such-job", from, from.plusDays(1), null, "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_JOB_UNKNOWN, unknown.code());

        ApiException cliOnly = assertThrows(ApiException.class, () ->
                service.create("verify-sql", from, from.plusDays(1), null, "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_JOB_UNKNOWN, cliOnly.code());

        ApiException tooLong = assertThrows(ApiException.class, () ->
                service.create("transform", from, from.plusDays(92), null, "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, tooLong.code());

        ApiException reversed = assertThrows(ApiException.class, () ->
                service.create("transform", from.plusDays(1), from, null, "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, reversed.code());
    }

    @Test
    void 读取列表时按运行终态聚合成功失败运行中进度() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("org.h2.Driver");
        dataSource.setUrl("jdbc:h2:mem:backfill-progress-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUsername("sa");
        dataSource.setPassword("");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        JdbcBackfillBatchStore store = new JdbcBackfillBatchStore(jdbc);
        store.init();
        jdbc.execute(com.demo.lake.server.support.StateDbDdl.batchRuns());
        BackfillBatchService service = service(store, new StubJobService(null), Map.of());
        BackfillBatchView batch = service.create("ingest", LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-03"), "bf-progress", "operator", AuditContext.system());

        insertRun(jdbc, "run-ingest-2026-12-01", "SUCCEEDED", 0L);
        insertRun(jdbc, "run-ingest-2026-12-02", "FAILED", 4L);
        insertRun(jdbc, "run-ingest-2026-12-03", "RUNNING", null);

        BackfillBatchView reloaded = service.list(10).batches().getFirst();
        assertEquals(batch.batchId(), reloaded.batchId());
        assertEquals(1, reloaded.counts().succeeded());
        assertEquals(1, reloaded.counts().failed());
        assertEquals(1, reloaded.counts().running());
        assertEquals(0, reloaded.counts().pending());
    }

    @Test
    void 列表版本号随内容变化() {
        BackfillBatchService service = service(store(), new StubJobService(null), Map.of());
        String empty = BackfillBatchService.version(service.list(10));
        service.create("ingest", LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-01"),
                null, "operator", AuditContext.system());
        String filled = BackfillBatchService.version(service.list(10));
        assertEquals(filled, BackfillBatchService.version(service.list(10)));
        assertTrue(!empty.equals(filled));
    }

    private static void insertRun(
            JdbcTemplate jdbc,
            String runId,
            String status,
            Long exitCode) {
        jdbc.update("""
                INSERT INTO lake_batch.batch_runs
                (run_id, job, status, exit_code, started_ms, owner, heartbeat_ms, updated_ms)
                VALUES (?,?,?,?,?,?,?,?)
                """, runId, "ingest", status, exitCode, 1700000000000L, "svc-test", 1700000000000L, 1700000000000L);
    }

    @Test
    void 非法批次键被拒绝() {
        BackfillBatchService service = service(store(), new StubJobService(null), Map.of());
        LocalDate day = LocalDate.parse("2026-12-01");
        ApiException invalid = assertThrows(ApiException.class, () ->
                service.create("ingest", day, day, "bad key!", "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, invalid.code());
    }
}
