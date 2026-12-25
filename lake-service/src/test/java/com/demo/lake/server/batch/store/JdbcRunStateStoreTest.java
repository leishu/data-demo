package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.config.LakeProperties;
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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.demo.lake.common.batch.RunSemantics.READ_ONLY;
import static com.demo.lake.common.batch.RunSemantics.WRITE_BUSINESS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 用 H2 验证运行态表的 SQL 行为；不依赖 infra 里的 Postgres */
class JdbcRunStateStoreTest {

    private JdbcRunStateStore store;
    private JdbcPipelineLeaseStore leases;
    private JdbcDataSource ds;

    @BeforeEach
    void setUp() {
        ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:state-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        leases = new JdbcPipelineLeaseStore(new JdbcTemplate(ds));
        store = new JdbcRunStateStore(new JdbcTemplate(ds),
                new TransactionTemplate(new DataSourceTransactionManager(ds)),
                leases, new LakeProperties());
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
    void 按逻辑日窗口与开始时间过滤运行记录() {
        LocalDate day = LocalDate.parse("2026-12-24");
        store.insert(runAt("logical-a", day.minusDays(1), Instant.parse("2026-12-23T01:00:00Z"), 1), "svc-a");
        store.insert(runAt("logical-b", day, Instant.parse("2026-12-24T02:00:00Z"), 1), "svc-a");
        store.insert(runAt("logical-c", day, Instant.parse("2026-12-24T01:00:00Z"), 2), "svc-a");
        store.insert(runAt("logical-old", day.minusDays(10), Instant.parse("2026-12-14T01:00:00Z"), 1), "svc-a");

        List<BatchRun> window = store.recentByLogicalDate(day.minusDays(1), day, 10);
        assertEquals(List.of("logical-b", "logical-c", "logical-a"),
                window.stream().map(BatchRun::id).toList(), "按逻辑日闭区间过重且按开始时间倒序");

        List<BatchRun> limited = store.recentByLogicalDate(day.minusDays(1), day, 2);
        assertEquals(2, limited.size(), "limit 应生效");
    }

    @Test
    void 老记录依赖解析按两种派生键回退且任一条成功即视为成功过() {
        LocalDate day = LocalDate.parse("2026-12-24");
        BatchRun dailyOk = new BatchRun("legacy-daily", "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                Instant.parse("2026-12-24T01:00:00Z"), Instant.parse("2026-12-24T01:01:00Z"),
                60000L, "/tmp/legacy-daily.log", null,
                Instant.parse("2026-12-24T00:59:00Z"), null, null, null, 1);
        BatchRun backfillFailed = new BatchRun("legacy-backfill", "ingest", "--job ingest", BatchRunStatus.FAILED, 3,
                Instant.parse("2026-12-24T02:00:00Z"), Instant.parse("2026-12-24T02:01:00Z"),
                60000L, "/tmp/legacy-backfill.log", "失败",
                Instant.parse("2026-12-24T01:59:00Z"), null, null, null, 1);
        store.insert(dailyOk, "svc-a");
        store.insert(backfillFailed, "svc-a");
        store.recordIdempotency("lake-ingest-2026-12-24", dailyOk.id());
        store.recordIdempotency("lake-backfill-ingest-2026-12-24", backfillFailed.id());

        RunStateStore.DependencyState state = store.resolveDependency("ingest", day);

        assertTrue(state.succeeded(), "daily 成功过，即使较新的 backfill 失败也应算成功过");
        assertEquals("legacy-backfill", state.latestRun().id(), "展示用最新运行仍取开始时间最新一条");
    }

    private static BatchRun runAt(
            String id,
            LocalDate logicalDate,
            Instant started,
            int runSeq) {
        return new BatchRun(id, "ingest", "--job ingest", BatchRunStatus.SUCCEEDED, 0,
                started, started.plusSeconds(5), 5000L, "/tmp/" + id + ".log", null,
                started, logicalDate, RunKind.DAILY, null, runSeq);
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
    void 业务写入作业同一逻辑日只保留一条运行() {
        LocalDate date = LocalDate.parse("2026-12-01");
        Instant now = Instant.now();
        BatchRun first = queuedLogical("logical-a", date, RunKind.DAILY, now);
        BatchRun replay = queuedLogical("logical-b", date, RunKind.DAILY, now.plusMillis(1));
        assertEquals("logical-a", store.submitQueued(first, "svc-a", "key-a", 10, WRITE_BUSINESS).id());
        assertEquals("logical-a", store.submitQueued(replay, "svc-a", "key-b", 10, WRITE_BUSINESS).id(),
                "换了 Idempotency-Key 也要被 (job,date,kind,run_seq) 唯一约束挡回");
        assertEquals(1, store.queuedCount());
        assertEquals("logical-a",
                store.findByLogicalRun("init", date, RunKind.DAILY).orElseThrow().id());

        BatchRun backfill = queuedLogical("logical-c", date, RunKind.BACKFILL, now.plusSeconds(1));
        assertEquals("logical-c", store.submitQueued(backfill, "svc-a", "key-c", 10, WRITE_BUSINESS).id(),
                "daily 与 backfill 是两条独立运行");
        assertEquals(2, store.queuedCount());
    }

    @Test
    void 同逻辑日成功过即放行不限运行类型() {
        LocalDate date = LocalDate.parse("2026-12-01");
        Instant now = Instant.now();
        BatchRun backfill = queuedLogical("bf-init", date, RunKind.BACKFILL, now);
        store.submitQueued(backfill, "svc-a", "bf-key", 10, WRITE_BUSINESS);
        store.finish(new BatchRun("bf-init", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                now, now.plusSeconds(1), 1000L, null, "完成", now, date, RunKind.BACKFILL, null, null));

        assertTrue(store.hasSucceeded("init", date), "BACKFILL 成功也算这个逻辑日成功过");
        assertEquals("bf-init", store.findLatestByLogicalDate("init", date).orElseThrow().id());
        assertFalse(store.hasSucceeded("init", date.plusDays(1)), "其他逻辑日不认");
    }

    @Test
    void 可重复作业同一逻辑日按序号落多条运行() {
        LocalDate date = LocalDate.parse("2026-12-01");
        Instant now = Instant.now();
        BatchRun first = queuedLogical("show-1", date, RunKind.DAILY, now);
        BatchRun second = queuedLogical("show-2", date, RunKind.DAILY, now.plusSeconds(1));
        BatchRun third = queuedLogical("show-3", date, RunKind.DAILY, now.plusSeconds(2));

        BatchRun queuedFirst = store.submitQueued(first, "svc-a", null, 10, READ_ONLY);
        assertEquals("show-1", queuedFirst.id());
        assertEquals(1, queuedFirst.runSeq(), "第一次运行是 seq=1");
        assertEquals(2, store.submitQueued(second, "svc-a", null, 10, READ_ONLY).runSeq());
        assertEquals(3, store.submitQueued(third, "svc-a", null, 10, READ_ONLY).runSeq());
        assertEquals(3, store.queuedCount(), "只读作业同一天可以有多条运行记录");
        assertEquals("show-3", store.findByLogicalRun("init", date, RunKind.DAILY).orElseThrow().id(),
                "按逻辑运行查回落取最新一条");
    }

    @Test
    void 可重复作业显式幂等键仍然只算一次() {
        LocalDate date = LocalDate.parse("2026-12-01");
        Instant now = Instant.now();
        BatchRun first = queuedLogical("show-a", date, RunKind.DAILY, now);
        BatchRun replay = queuedLogical("show-b", date, RunKind.DAILY, now.plusMillis(1));

        assertEquals("show-a", store.submitQueued(first, "svc-a", "ui-key-1", 10, READ_ONLY).id());
        assertEquals("show-a", store.submitQueued(replay, "svc-a", "ui-key-1", 10, READ_ONLY).id(),
                "客户端显式复用同一个键时，仍然是一次重放");
        assertEquals(1, store.queuedCount());
    }

    @Test
    void 逻辑唯一索引在补列之后创建() throws Exception {
        // 新装 H2 的基表没有 logical_date/run_kind/run_seq，索引必须在 ensureColumn 之后才建得出来
        try (
                Connection conn = open();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT COUNT(*) FROM information_schema.indexes "
                                + "WHERE LOWER(index_name) = 'uq_batch_runs_logical_seq'")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1), "唯一索引应在首次启动就存在，而不是等第二次重启");
        }
    }

    @Test
    void 存储层按队列深度上限拒收且幂等不受影响() {
        Instant now = Instant.now();
        assertEquals("cap-1", store.submitQueued(queued("cap-1", now), "svc-a", null, 2, WRITE_BUSINESS).id());
        assertEquals("cap-2", store.submitQueued(queued("cap-2", now), "svc-a", "cap-key", 2, WRITE_BUSINESS).id());
        assertNull(store.submitQueued(queued("cap-3", now), "svc-a", null, 2, WRITE_BUSINESS));
        assertEquals("cap-2", store.submitQueued(queued("cap-4", now), "svc-a", "cap-key", 2, WRITE_BUSINESS).id(),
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
                    BatchRun accepted = store.submitQueued(queued("burst-" + index, now.plusMillis(index)),
                            "svc-a", null, 2, WRITE_BUSINESS);
                    return accepted == null ? null : accepted.id();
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

    @Test
    void 认领改写开始时刻但保留入队时刻() {
        // 状态库只存毫秒，入队时刻先对齐到毫秒再比较
        Instant submitted = Instant.ofEpochMilli(Instant.now().minusSeconds(60).toEpochMilli());
        store.insert(queued("claim-time", submitted), "svc-a");
        BatchRun claimed = store.claimNextIfSlotAvailable("svc-a", 1);
        assertNotNull(claimed);
        assertEquals(submitted, claimed.queuedAt());
        assertTrue(claimed.startedAt().isAfter(submitted.plusSeconds(59)), "started_ms 应是认领时刻");
    }

    @Test
    void 减计数失败时终态写入一起回滚() throws Exception {
        Instant now = Instant.now();
        store.insert(queued("atomic-1", now), "svc-a");
        store.claimNextIfSlotAvailable("svc-a", 1);
        JdbcTemplate failing = new JdbcTemplate(ds) {
            @Override
            public int update(
                    String sql,
                    Object[] args,
                    int[] argTypes) {
                failIfRelease(sql);
                return super.update(sql, args, argTypes);
            }

            @Override
            public int update(String sql, Object... args) {
                failIfRelease(sql);
                return super.update(sql, args);
            }

            private void failIfRelease(String sql) {
                if (sql.contains("batch_counters") && sql.contains("used=used-1")) {
                    throw new IllegalStateException("模拟减计数失败");
                }
            }
        };
        JdbcRunStateStore brittle = new JdbcRunStateStore(failing,
                new TransactionTemplate(new DataSourceTransactionManager(ds)),
                new JdbcPipelineLeaseStore(new JdbcTemplate(ds)), new LakeProperties());
        BatchRun done = new BatchRun("atomic-1", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                now, Instant.now(), 100L, null, "完成");
        assertThrows(IllegalStateException.class, () -> brittle.finish(done));
        assertEquals(BatchRunStatus.RUNNING, store.find("atomic-1").orElseThrow().status());
        assertEquals(1, runningCounter(), "终态没落，名额也不能扣");
    }

    @Test
    void 对账重算修掉泄漏的计数() throws Exception {
        store.insert(running("sync-1", Instant.now()), "svc-a");
        try (
                Connection conn = open();
                Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("UPDATE lake_batch.batch_counters SET used=9 WHERE name='running'");
        }
        assertEquals(9, runningCounter());
        store.syncRunningCounter();
        assertEquals(1, runningCounter(), "按真实 RUNNING 数重算");
    }

    @Test
    void 服务侧终态可被湖表终态覆盖且只标记一次() {
        Instant now = Instant.now();
        store.insert(queued("recover-1", now), "svc-a");
        store.claimNextIfSlotAvailable("svc-a", 1);
        store.markLost("recover-1", "实例失联", now.plusSeconds(5));
        Instant since = now.minusSeconds(1);
        assertEquals(1, store.recoverableTerminals(since, 50).size());

        BatchRun archived = new BatchRun("recover-1", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                now, now.plusSeconds(10), 9_000L, null, "湖表终态");
        store.adoptTerminal(archived);
        BatchRun adopted = store.find("recover-1").orElseThrow();
        assertEquals(BatchRunStatus.SUCCEEDED, adopted.status());
        assertEquals(9_000L, adopted.durationMs());
        assertTrue(store.recoverableTerminals(since, 50).isEmpty(), "采纳后不再重复查湖表");
    }

    @Test
    void 停机中止留下可恢复标记() throws Exception {
        Instant now = Instant.now();
        store.insert(queued("abort-1", now), "svc-a");
        store.claimNextIfSlotAvailable("svc-a", 1);
        store.finish(new BatchRun("abort-1", "init", "--job init", BatchRunStatus.ABORTED, null,
                now, Instant.now(), 100L, null, "服务停机"));
        assertEquals(1, store.recoverableTerminals(now.minusSeconds(1), 50).size());
        assertEquals(0, runningCounter());
    }

    @Test
    void 排队中取消落终态但不归还名额也不标可恢复() throws Exception {
        Instant now = Instant.now();
        store.insert(queued("queued-cancel", now), "svc-a");
        assertEquals(0, runningCounter(), "排队记录没有占用名额");

        store.finish(new BatchRun("queued-cancel", "init", "--job init", BatchRunStatus.ABORTED, null,
                now, Instant.now(), 0L, null, "用户取消排队作业"));

        BatchRun canceled = store.find("queued-cancel").orElseThrow();
        assertEquals(BatchRunStatus.ABORTED, canceled.status());
        assertEquals(0, runningCounter(), "排队取消不能把计数扣成负数");
        assertTrue(store.recoverableTerminals(now.minusSeconds(1), 50).isEmpty(),
                "排队取消没有真实执行，不应等湖表终态");
        assertEquals(0, store.queuedCount());
    }

    @Test
    void 可恢复终态按时间正序限量返回() {
        Instant now = Instant.now();
        for (int index = 1; index <= 3; index++) {
            store.insert(queued("recover-limit-" + index, now.plusSeconds(index)), "svc-a");
            store.claimNextIfSlotAvailable("svc-a", 10);
            store.markLost("recover-limit-" + index, "实例失联", now.plusSeconds(index));
            // markLost 不再自动放锁；这里模拟收割器确认停止后释放，下一条才能被认领
            leases.release(LakeJobs.ORDERS_PIPELINE, "recover-limit-" + index);
        }
        List<BatchRun> first = store.recoverableTerminals(now.minusSeconds(1), 2);
        assertEquals(2, first.size());
        assertEquals("recover-limit-1", first.getFirst().id());
        assertEquals("recover-limit-2", first.getLast().id());
    }

    private static BatchRun queued(String id, Instant started) {
        return new BatchRun(id, "init", "--job init", BatchRunStatus.QUEUED, null,
                started, null, null, null, "已排队");
    }

    private static BatchRun queuedLogical(
            String id,
            LocalDate date,
            RunKind kind,
            Instant started) {
        return new BatchRun(id, "init", "--job init", BatchRunStatus.QUEUED, null,
                started, null, null, null, "已排队", started, date, kind, null, null);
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
