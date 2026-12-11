package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.config.LakeProperties;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 管道租约的 H2 行为：获取互斥、心跳判定、释放与抢占 */
class JdbcPipelineLeaseStoreTest {

    private static final Duration STALE = Duration.ofSeconds(120);
    private static final String KEY = LakeJobs.ORDERS_PIPELINE;

    private JdbcTemplate jdbc;
    private JdbcPipelineLeaseStore leases;
    private JdbcRunStateStore store;

    @BeforeEach
    void setUp() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:lease-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(ds);
        leases = new JdbcPipelineLeaseStore(jdbc);
        store = new JdbcRunStateStore(jdbc,
                new TransactionTemplate(new DataSourceTransactionManager(ds)), leases, new LakeProperties());
        store.init();
    }

    private BatchRun run(
            String id,
            String job,
            BatchRunStatus status) {
        Instant now = Instant.now();
        return new BatchRun(id, job, "--job " + job, status, null, now, null, 0L, null, null,
                null, null, null, null, 1);
    }

    private void insertRunning(
            String id,
            String job) {
        store.insert(run(id, job, BatchRunStatus.RUNNING), "owner");
    }

    @Test
    void acquireIsMutuallyExclusiveAndReleaseAllowsNextOwner() {
        // 租约有效性由 batch_runs 推导：owner 必须是真实 RUNNING 运行
        insertRunning("run-1", LakeJobs.TRANSFORM);
        insertRunning("run-2", LakeJobs.TRANSFORM);
        Instant now = Instant.now();
        assertTrue(leases.acquire(KEY, "run-1", now, STALE));
        assertFalse(leases.acquire(KEY, "run-2", now, STALE), "租约未释放时不能被抢占");
        assertTrue(leases.heldBy(KEY, "run-1"));
        assertFalse(leases.heldBy(KEY, "run-2"));

        leases.release(KEY, "run-1");
        assertFalse(leases.heldBy(KEY, "run-1"));
        assertTrue(leases.acquire(KEY, "run-2", now, STALE));
    }

    @Test
    void leaseValidityFollowsRunHeartbeatNotItsOwnTtl() {
        insertRunning("run-1", LakeJobs.TRANSFORM);
        Instant now = Instant.now();
        assertTrue(leases.acquire(KEY, "run-1", now, STALE));
        assertFalse(leases.acquire(KEY, "run-2", now, STALE), "owner 心跳新鲜时不可抢占");

        // 心跳过期（即使 acquired_ms 很近）也应视为失效
        jdbc.update("UPDATE lake_batch.batch_runs SET heartbeat_ms=? WHERE run_id=?",
                now.minus(STALE).minusSeconds(1).toEpochMilli(), "run-1");
        List<com.demo.lake.server.batch.model.PipelineLease> stale = leases.stale(now, STALE);
        assertEquals(1, stale.size());
        assertEquals("run-1", stale.getFirst().ownerRunId());
        assertTrue(leases.acquire(KEY, "run-2", now, STALE));
        assertFalse(leases.heldBy(KEY, "run-1"));
    }

    @Test
    void terminalOwnerLeaseIsStaleAndCanBeTaken() {
        insertRunning("run-1", LakeJobs.TRANSFORM);
        leases.acquire(KEY, "run-1", Instant.now(), STALE);
        BatchRun done = run("run-1", LakeJobs.TRANSFORM, BatchRunStatus.SUCCEEDED);
        store.finish(done);

        assertTrue(leases.stale(Instant.now(), STALE).isEmpty(), "finish 应顺带释放租约");
        assertTrue(leases.acquire(KEY, "run-2", Instant.now(), STALE));
    }

    @Test
    void claimSerializesSamePipelineAndFinishReleasesIt() {
        for (String id : List.of("run-1", "run-2")) {
            store.insert(run(id, LakeJobs.TRANSFORM, BatchRunStatus.QUEUED), "owner");
        }
        BatchRun first = store.claimNextIfSlotAvailable("inst-a", 10, 10);
        assertEquals("run-1", first.id());
        assertTrue(leases.heldBy(KEY, first.id()));
        assertNull(store.claimNextIfSlotAvailable("inst-b", 10, 10),
                "同管道已有 RUNNING 作业时，下一条必须继续排队");

        store.finish(first.finished(BatchRunStatus.SUCCEEDED, 0, "完成", 10));
        BatchRun second = store.claimNextIfSlotAvailable("inst-b", 10, 10);
        assertEquals("run-2", second.id());
        assertTrue(leases.heldBy(KEY, second.id()));
    }

    @Test
    void readOnlyJobsDoNotTakeLease() {
        store.insert(run("run-read", LakeJobs.SHOW, BatchRunStatus.QUEUED), "owner");
        BatchRun claimed = store.claimNextIfSlotAvailable("inst-a", 10, 10);
        assertEquals("run-read", claimed.id());
        assertTrue(leases.find(KEY).orElseThrow().ownerRunId() == null);
    }
}
