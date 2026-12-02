package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 用 H2 验证运行态表的 SQL 行为；不依赖 infra 里的 Postgres */
class JdbcRunStateStoreTest {

    private JdbcRunStateStore store;
    private JdbcDataSource ds;

    @BeforeEach
    void setUp() {
        ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:state-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new JdbcRunStateStore(new JdbcTemplate(ds),
                new TransactionTemplate(new DataSourceTransactionManager(ds)));
        store.init();
    }

    private static BatchRun running(String id, Instant started) {
        return new BatchRun(id, "init", "--job init", BatchRunStatus.RUNNING, null,
                started, null, null, "/tmp/" + id + ".log", "已提交");
    }

    @Test
    void insert查找与终态更新() throws Exception {
        Instant started = Instant.parse("2026-01-02T03:04:05Z");
        store.insert(running("r1", started), "svc-a");
        assertTrue(store.find("r1").isPresent());
        assertEquals(BatchRunStatus.RUNNING, store.find("r1").orElseThrow().status());

        Instant finished = started.plusSeconds(5);
        store.finish(new BatchRun("r1", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                started, finished, 5000L, "/tmp/r1.log", "完成"));
        BatchRun done = store.find("r1").orElseThrow();
        assertEquals(BatchRunStatus.SUCCEEDED, done.status());
        assertEquals(0, done.exitCode());
        assertEquals(finished, done.finishedAt());
        assertEquals(5000L, done.durationMs());
    }

    @Test
    void 心跳只续本实例的RUNNING并识别失联() throws Exception {
        store.insert(running("own", Instant.now().minusSeconds(600)), "svc-a");
        store.insert(running("other", Instant.now().minusSeconds(600)), "svc-b");

        // 模拟心跳停了 10 分钟（insert 默认写的是当前时间）
        try (
                Connection c = open();
                Statement s = c.createStatement()) {
            s.executeUpdate("UPDATE lake_batch.batch_runs SET heartbeat_ms="
                    + (System.currentTimeMillis() - 600_000));
        }
        assertEquals(2, store.staleRunning(Instant.now().minusSeconds(120)).size());

        store.heartbeat("own", Instant.now());
        assertEquals(1, store.staleRunning(Instant.now().minusSeconds(120)).size());
        try (
                Connection c = open();
                Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT heartbeat_ms FROM lake_batch.batch_runs WHERE run_id='own'")) {
            assertTrue(rs.next());
            assertTrue(rs.getLong(1) > System.currentTimeMillis() - 10_000);
        }

        store.markLost("other", "实例失联", Instant.now());
        assertEquals(BatchRunStatus.FAILED, store.find("other").orElseThrow().status());
        assertTrue(store.find("other").orElseThrow().message().contains("失联"));
    }

    @Test
    void 批量心跳一次刷新多个活跃run() throws Exception {
        store.insert(running("bulk-1", Instant.now().minusSeconds(600)), "svc-a");
        store.insert(running("bulk-2", Instant.now().minusSeconds(600)), "svc-a");
        try (
                Connection c = open();
                Statement s = c.createStatement()) {
            s.executeUpdate("UPDATE lake_batch.batch_runs SET heartbeat_ms=0");
        }
        assertEquals(2, store.staleRunning(Instant.now().minusSeconds(120)).size());

        store.heartbeat(List.of("bulk-1", "bulk-2"), Instant.now());
        assertEquals(0, store.staleRunning(Instant.now().minusSeconds(120)).size());
        // 空集合是心跳周期的常态（没有活跃作业），不能生成 IN () 这种无效 SQL
        store.heartbeat(List.of(), Instant.now());
    }

    @Test
    void recent按开始时间倒序并限量() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        for (int i = 0; i < 5; i++) {
            store.insert(running("r" + i, base.plusSeconds(i)), "svc-a");
        }
        List<BatchRun> latest = store.recent(3);
        assertEquals(List.of("r4", "r3", "r2"), latest.stream().map(BatchRun::id).toList());
    }

    @Test
    void 幂等键与排队认领() {
        BatchRun queued = new BatchRun("q1", "init", "--job init", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队");
        store.insert(queued, "svc-a");
        store.recordIdempotency("key-1", "q1");
        store.recordIdempotency("key-1", "another"); // 重复写入应被忽略
        assertEquals("q1", store.findByIdempotencyKey("key-1").orElseThrow().id());

        assertEquals(0, store.runningCount());
        BatchRun claimed = store.claimNext("svc-b");
        assertEquals("q1", claimed.id());
        assertEquals(BatchRunStatus.RUNNING, claimed.status());
        assertEquals(1, store.runningCount());
        assertNull(store.claimNext("svc-b"), "没有更多 QUEUED 时应返回 null");

        store.setHandle("q1", "pid:123");
        assertTrue(claimed.job().equals("init"));
    }

    @Test
    void 并发幂等提交只有一个胜出() throws Exception {
        Instant now = Instant.now();
        BatchRun firstRun = queued("qa", now);
        BatchRun secondRun = queued("qb", now.plusMillis(1));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<String> fa = pool.submit(() -> {
                start.await();
                return store.insertWithIdempotency(firstRun, "svc-a", "same-key");
            });
            Future<String> fb = pool.submit(() -> {
                start.await();
                return store.insertWithIdempotency(secondRun, "svc-b", "same-key");
            });
            start.countDown();
            String winnerA = fa.get(5, TimeUnit.SECONDS);
            String winnerB = fb.get(5, TimeUnit.SECONDS);
            assertEquals(winnerA, winnerB);
            assertEquals(1, store.recent(10).size(), "幂等命中不应插入第二条 run");
            assertEquals(winnerA, store.findByIdempotencyKey("same-key").orElseThrow().id());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void 存储层按队列深度上限拒收且幂等不受影响() {
        Instant now = Instant.now();
        assertEquals("cap-1", store.submitQueued(queued("cap-1", now), "svc-a", null, 2));
        assertEquals("cap-2", store.submitQueued(queued("cap-2", now), "svc-a", "cap-key", 2));
        assertNull(store.submitQueued(queued("cap-3", now), "svc-a", null, 2));
        assertEquals("cap-2", store.submitQueued(queued("cap-4", now), "svc-a", "cap-key", 2),
                "幂等命中必须在队列已满时仍能返回原记录");
        assertEquals(2, store.queuedCount());
    }

    @Test
    void 并发提交不会越过队列深度上限() throws Exception {
        Instant now = Instant.now();
        ExecutorService pool = Executors.newFixedThreadPool(5);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 5; i++) {
                int index = i;
                futures.add(pool.submit(() -> {
                    start.await();
                    return store.submitQueued(queued("burst-" + index, now.plusMillis(index)),
                            "svc-a", null, 2);
                }));
            }
            start.countDown();
            int accepted = 0;
            for (Future<String> future : futures) {
                if (future.get(10, TimeUnit.SECONDS) != null) {
                    accepted++;
                }
            }
            assertEquals(2, accepted, "并发提交只能有上限内的记录落库");
            assertEquals(2, store.queuedCount());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void 调度计数器随认领与终态增减() throws Exception {
        Instant now = Instant.now();
        store.insert(queued("gate-1", now), "svc-a");
        store.insert(queued("gate-2", now), "svc-a");
        assertEquals(0, runningCounter());

        BatchRun first = store.claimNextIfSlotAvailable("svc-a", 1);
        assertNotNull(first);
        assertEquals(1, runningCounter());
        assertNull(store.claimNextIfSlotAvailable("svc-b", 1), "名额被占满时不能再认领");

        store.finish(new BatchRun("gate-1", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                now, Instant.now(), 100L, null, "完成"));
        assertEquals(0, runningCounter(), "终态归还名额");
        assertNotNull(store.claimNextIfSlotAvailable("svc-b", 1));

        store.markLost("gate-2", "实例失联", Instant.now());
        assertEquals(0, runningCounter(), "失联终态也要归还名额");
        assertEquals(0, store.runningCount(), "终态后没有 RUNNING 记录");
    }

    @Test
    void 失联终态保留耗时() {
        Instant started = Instant.now().minusSeconds(30);
        store.insert(running("lost", started), "svc-a");
        store.markLost("lost", "实例失联", started.plusSeconds(10));
        BatchRun lost = store.find("lost").orElseThrow();
        assertEquals(BatchRunStatus.FAILED, lost.status());
        assertEquals(10_000L, lost.durationMs());
    }

    private static BatchRun queued(String id, Instant started) {
        return new BatchRun(id, "init", "--job init", BatchRunStatus.QUEUED, null,
                started, null, null, null, "已排队");
    }

    private long runningCounter() throws Exception {
        try (
                Connection conn = open();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT used FROM lake_batch.batch_counters WHERE name='running'")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private Connection open() throws Exception {
        return ds.getConnection();
    }
}
