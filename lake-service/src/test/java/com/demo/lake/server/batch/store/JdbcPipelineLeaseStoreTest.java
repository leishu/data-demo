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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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
        assertTrue(leases.acquire(KEY, "run-1", now));
        assertFalse(leases.acquire(KEY, "run-2", now), "租约未释放时不能被抢占");
        assertTrue(leases.heldBy(KEY, "run-1"));
        assertFalse(leases.heldBy(KEY, "run-2"));

        leases.release(KEY, "run-1");
        assertFalse(leases.heldBy(KEY, "run-1"));
        assertTrue(leases.acquire(KEY, "run-2", now));
    }

    @Test
    void heartbeatExpiryAloneDoesNotGrantLease() {
        insertRunning("run-1", LakeJobs.TRANSFORM);
        insertRunning("run-2", LakeJobs.TRANSFORM);
        Instant now = Instant.now();
        assertTrue(leases.acquire(KEY, "run-1", now));
        assertFalse(leases.acquire(KEY, "run-2", now), "owner 未释放时不可抢占");

        // 心跳过期只让租约进入待收割列表，不能证明写者已停
        jdbc.update("UPDATE lake_batch.batch_runs SET heartbeat_ms=? WHERE run_id=?",
                now.minus(STALE).minusSeconds(1).toEpochMilli(), "run-1");
        List<com.demo.lake.server.batch.model.PipelineLease> stale = leases.stale(now, STALE);
        assertEquals(1, stale.size());
        assertEquals("run-1", stale.getFirst().ownerRunId());
        assertFalse(leases.acquire(KEY, "run-2", now),
                "只把 heartbeat_ms 改旧、未确认执行器已停止时不得抢锁");
        assertTrue(leases.heldBy(KEY, "run-1"));

        // 收割器确认停止并释放后，才允许新 owner 获取
        leases.release(KEY, "run-1");
        assertTrue(leases.acquire(KEY, "run-2", now));
    }

    @Test
    void concurrentAcquireGrantsLeaseToExactlyOneOwner() throws Exception {
        insertRunning("run-a", LakeJobs.TRANSFORM);
        insertRunning("run-b", LakeJobs.TRANSFORM);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Boolean> firstClaim = pool.submit(() -> {
                start.await();
                return leases.acquire(KEY, "run-a", Instant.now());
            });
            Future<Boolean> secondClaim = pool.submit(() -> {
                start.await();
                return leases.acquire(KEY, "run-b", Instant.now());
            });
            start.countDown();
            assertTrue(firstClaim.get() ^ secondClaim.get(), "并发获取只能有一个成功");
            assertTrue(leases.heldBy(KEY, "run-a") != leases.heldBy(KEY, "run-b"));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void lockedPipelineDoesNotBlockReadOnlyJobs() {
        insertRunning("writer", LakeJobs.TRANSFORM);
        leases.acquire(KEY, "writer", Instant.now());
        store.insert(run("blocked-transform", LakeJobs.TRANSFORM, BatchRunStatus.QUEUED), "owner");
        store.insert(run("read-only", LakeJobs.SHOW, BatchRunStatus.QUEUED), "owner");

        BatchRun claimed = store.claimNextIfSlotAvailable("inst-a", 10, 10);

        assertEquals("read-only", claimed.id(), "队头被锁时后面的只读作业不能被阻塞");
    }

    @Test
    void terminalOwnerLeaseIsStaleAndCanBeTaken() {
        insertRunning("run-1", LakeJobs.TRANSFORM);
        leases.acquire(KEY, "run-1", Instant.now());
        BatchRun done = run("run-1", LakeJobs.TRANSFORM, BatchRunStatus.SUCCEEDED);
        store.finish(done);

        assertTrue(leases.stale(Instant.now(), STALE).isEmpty(), "finish 应顺带释放租约");
        assertTrue(leases.acquire(KEY, "run-2", Instant.now()));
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
