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
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** P1 回填批次：批量提交、单日拒绝不阻断、进度计数与校验。 */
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

    private static BackfillBatchService service(
            JdbcBackfillBatchStore store,
            LocalDate rejectDate) {
        BatchJobService jobService = new BatchJobService(null, null, null, null, null, null, null, null, null, null,
                Schedulers.immediate()) {
            @Override
            public BatchRun submit(
                    String job,
                    String idempotencyKey,
                    LocalDate logicalDateRaw,
                    String runKindHeader,
                    String actor,
                    AuditContext auditContext) {
                if (rejectDate != null && rejectDate.equals(logicalDateRaw)) {
                    throw new ApiException(ErrorCode.BATCH_NOT_READY, "前置作业未完成: transform",
                            java.util.Map.of("dependency", "transform"));
                }
                return new BatchRun("run-" + logicalDateRaw, job, "cmd", BatchRunStatus.QUEUED, null,
                        Instant.now(), null, null, null, "已排队", Instant.now(), logicalDateRaw,
                        com.demo.lake.common.batch.RunKind.BACKFILL, null, 1);
            }
        };
        return new BackfillBatchService(jobService, store, new LakeProperties());
    }

    @Test
    void 创建回填批次逐日提交且单日拒绝不阻断其他日期() {
        JdbcBackfillBatchStore store = store();
        BackfillBatchService service = service(store, LocalDate.parse("2026-12-02"));

        BackfillBatchView batch = service.create("ingest", LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-03"), "bf-test", "operator", AuditContext.system());

        assertEquals(3, batch.totalDays());
        assertEquals(3, batch.days().size());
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
    void 回填批次校验作业白名单与跨度() {
        BackfillBatchService service = service(store(), null);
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
        org.springframework.jdbc.datasource.DriverManagerDataSource dataSource =
                new org.springframework.jdbc.datasource.DriverManagerDataSource();
        dataSource.setDriverClassName("org.h2.Driver");
        dataSource.setUrl("jdbc:h2:mem:backfill-progress-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUsername("sa");
        dataSource.setPassword("");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        JdbcBackfillBatchStore store = new JdbcBackfillBatchStore(jdbc);
        store.init();
        jdbc.execute(com.demo.lake.server.support.StateDbDdl.batchRuns());
        BackfillBatchService service = service(store, null);
        BackfillBatchView batch = service.create("ingest", LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-03"), "bf-progress", "operator", AuditContext.system());

        insertRun(jdbc, "run-2026-12-01", "SUCCEEDED", 0L);
        insertRun(jdbc, "run-2026-12-02", "FAILED", 4L);
        insertRun(jdbc, "run-2026-12-03", "RUNNING", null);

        BackfillBatchView reloaded = service.list(10).batches().getFirst();
        assertEquals(batch.batchId(), reloaded.batchId());
        assertEquals(1, reloaded.counts().succeeded());
        assertEquals(1, reloaded.counts().failed());
        assertEquals(1, reloaded.counts().running());
        assertEquals(0, reloaded.counts().pending());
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
        BackfillBatchService service = service(store(), null);
        LocalDate day = LocalDate.parse("2026-12-01");
        ApiException invalid = assertThrows(ApiException.class, () ->
                service.create("ingest", day, day, "bad key!", "operator", AuditContext.system()));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, invalid.code());
    }
}
