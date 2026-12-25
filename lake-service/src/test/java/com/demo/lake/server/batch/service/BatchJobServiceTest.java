package com.demo.lake.server.batch.service;

import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.common.batch.RunSemantics;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.RunsView;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.service.DqResultService;
import com.demo.lake.server.governance.service.DqThresholdService;
import com.demo.lake.server.governance.service.QualityOwnerService;
import reactor.core.publisher.Mono;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.observability.service.LakeMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchJobServiceTest {

    private LakeProperties props(String template) {
        LakeProperties properties = new LakeProperties();
        properties.getBatch().setCommandTemplate(template);
        properties.getBatch().setLogDir("target/test-logs");
        properties.getBatch().setWorkDir(".");
        properties.getBatch().setTimeoutSeconds(20);
        return properties;
    }

    /** 单测不连 Trino：历史一律当读不到 */
    private BatchHistoryService noHistory() {
        return new BatchHistoryService(null, null) {
            @Override
            public BatchHistoryService.Result recent(int limit) {
                return new BatchHistoryService.Result(List.of(),
                        new RunsView.History(RunsView.History.Status.NOT_INITIALIZED, "test", "iceberg.ops.batch_runs"));
            }

            @Override
            public BatchRun find(String id) {
                return null;
            }
        };
    }

    private InMemoryRunStateStore store;
    private InMemoryLogStore logs;
    private JobDispatcher dispatcher;
    private BatchIdentity identity;

    private RunningRunRegistry liveRuns;

    private BatchJobService newService(LakeProperties properties) {
        store = new InMemoryRunStateStore();
        logs = new InMemoryLogStore();
        identity = new BatchIdentity();
        liveRuns = new RunningRunRegistry();
        BatchHistoryService history = noHistory();
        dispatcher = new JobDispatcher(store, null, Map.of("local", new LocalProcessJobExecutor(properties, logs)),
                new JobCompletionService(store, liveRuns, history, auditService(), metrics(), null),
                identity, liveRuns, metrics(), null, properties, Schedulers.immediate());
        return new BatchJobService(properties, history, store, logs, identity, liveRuns, auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());
    }

    /** 测试里手动触发一次调度扫描（生产由 @PostConstruct 的定时器驱动） */
    private void dispatch() {
        dispatcher.dispatch();
    }

    private BatchRun await(BatchJobService service, String id) throws InterruptedException {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(20));
        while (Instant.now().isBefore(deadline)) {
            BatchRun run = service.get(id);
            if (!BatchRunStatus.QUEUED.equals(run.status()) && !BatchRunStatus.RUNNING.equals(run.status())) {
                return run;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("作业 20s 内没有结束: " + id);
    }

    @Test
    void 成功作业记录退出码与耗时() throws Exception {
        BatchJobService service = newService(props("/bin/sh -c \"echo done; exit 0\""));
        BatchRun submitted = service.submit(LakeJobs.INIT, null);
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
        dispatch();

        BatchRun done = await(service, submitted.id());
        assertEquals(BatchRunStatus.SUCCEEDED, done.status());
        assertEquals(0, done.exitCode());
        assertTrue(done.durationMs() >= 0);
        assertTrue(service.tail(done.id(), 10).stream().anyMatch(l -> l.contains("done")));
    }

    @Test
    void 非零退出码标记失败() throws Exception {
        BatchJobService service = newService(props("/bin/sh -c \"exit 3\""));
        BatchRun submitted = service.submit(LakeJobs.INGEST, null);
        dispatch();
        BatchRun done = await(service, submitted.id());
        assertEquals(BatchRunStatus.FAILED, done.status());
        assertEquals(3, done.exitCode());
        assertTrue(done.message().contains("3"));
    }

    @Test
    void 页面触发入湖与全链路自动补落地目录() {
        LakeProperties properties = props("bin/dev-batch.sh --job {job}");
        properties.getBatch().setIngestSource("data/fixtures/orders");
        BatchJobService service = newService(properties);

        String ingest = service.submit(LakeJobs.INGEST, null).command();
        assertTrue(ingest.endsWith("--ingest-source \"data/fixtures/orders\""), ingest);
        String all = service.submit(LakeJobs.ALL, null).command();
        assertTrue(all.endsWith("--ingest-source \"data/fixtures/orders\""), all);

        String show = service.submit(LakeJobs.SHOW, null).command();
        assertFalse(show.contains("--ingest-source"), show);

        // readiness 与 readiness-scan 都读落地区：源目录必须与 ingest 是同一个，
        // 否则库存写到另一个 source 名下，页面按 orders 查永远是 UNKNOWN
        String gate = service.submit(LakeJobs.READINESS, null).command();
        assertTrue(gate.endsWith("--ingest-source \"data/fixtures/orders\""), gate);
        String scan = service.submit(LakeJobs.READINESS_SCAN, null).command();
        assertTrue(scan.endsWith("--ingest-source \"data/fixtures/orders\""), scan);
    }

    @Test
    void 命令模板已带落地目录时不重复追加() {
        LakeProperties properties = props(
                "bin/dev-batch.sh --job {job} --ingest-source s3a://lake/landing/orders");
        properties.getBatch().setIngestSource("data/fixtures/orders");
        BatchJobService service = newService(properties);

        String command = service.submit(LakeJobs.INGEST, null).command();
        assertTrue(command.contains("s3a://lake/landing/orders"), command);
        assertEquals(1, command.split("--ingest-source", -1).length - 1, command);
    }

    @Test
    void 并发闸门让后来的作业排队() throws Exception {
        LakeProperties properties = props("/bin/sh -c \"sleep 1; exit 0\"");
        properties.getBatch().setMaxConcurrentJobs(1);
        BatchJobService service = newService(properties);
        BatchRun first = service.submit(LakeJobs.INIT, null);
        BatchRun second = service.submit(LakeJobs.SHOW, null);
        dispatch();

        assertEquals(BatchRunStatus.RUNNING, service.get(first.id()).status());
        assertEquals(BatchRunStatus.QUEUED, service.get(second.id()).status());

        await(service, first.id());
        dispatch();
        assertEquals(BatchRunStatus.SUCCEEDED, await(service, second.id()).status());
    }

    @Test
    void 幂等键重复提交返回同一条记录() {
        BatchJobService service = newService(props("/bin/sh -c \"exit 0\""));
        BatchRun firstRun = service.submit(LakeJobs.INIT, "batch-2026-01");
        BatchRun secondRun = service.submit(LakeJobs.INIT, "batch-2026-01");
        assertEquals(firstRun.id(), secondRun.id());
        assertEquals(1, store.recent(10).size());
        assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.INIT, "bad key with spaces"));
    }

    @Test
    void 提交快路径的库异常映射成503() {
        LakeProperties properties = props("/bin/echo {job}");
        InMemoryRunStateStore brokenLookup = new InMemoryRunStateStore() {
            @Override
            public Optional<BatchRun> findByIdempotencyKey(String key) {
                throw new IllegalStateException("状态库不可用");
            }
        };
        BatchJobService service = new BatchJobService(properties, noHistory(), brokenLookup,
                new InMemoryLogStore(), new BatchIdentity(), new RunningRunRegistry(),
                auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());
        ApiException e = assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.INIT, "lookup-key"));
        assertEquals(ErrorCode.BATCH_STATE_DB_UNAVAILABLE, e.code());

        InMemoryRunStateStore brokenFind = new InMemoryRunStateStore() {
            @Override
            public Optional<BatchRun> findByIdempotencyKey(String key) {
                return Optional.empty();
            }

            @Override
            public synchronized BatchRun submitQueued(
                    BatchRun run,
                    String owner,
                    String key,
                    int maxQueued,
                    RunSemantics semantics) {
                throw new IllegalStateException("状态库不可用");
            }
        };
        BatchJobService other = new BatchJobService(properties, noHistory(), brokenFind,
                new InMemoryLogStore(), new BatchIdentity(), new RunningRunRegistry(),
                auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());
        ApiException e2 = assertThrows(ApiException.class,
                () -> other.submit(LakeJobs.INIT, "winner-key"));
        assertEquals(ErrorCode.BATCH_STATE_DB_UNAVAILABLE, e2.code());
    }

    @Test
    void 详情采纳湖表终态并写回状态库() {
        LakeProperties properties = props("/bin/echo {job}");
        Instant started = Instant.now().minusSeconds(10);
        BatchRun archived = new BatchRun("live-1", LakeJobs.INIT, "--job init", BatchRunStatus.SUCCEEDED, 0,
                started, Instant.now(), 9_000L, null, "湖表终态");
        BatchHistoryService history = new BatchHistoryService(null, null) {
            @Override
            public BatchHistoryService.Result recent(int limit) {
                return new BatchHistoryService.Result(List.of(),
                        new RunsView.History(RunsView.History.Status.OK, null, "iceberg.ops.batch_runs"));
            }

            @Override
            public BatchRun find(String id) {
                return "live-1".equals(id) ? archived : null;
            }
        };
        store = new InMemoryRunStateStore();
        logs = new InMemoryLogStore();
        identity = new BatchIdentity();
        liveRuns = new RunningRunRegistry();
        BatchJobService service = new BatchJobService(properties, history, store, logs, identity, liveRuns,
                auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());
        store.insert(new BatchRun("live-1", LakeJobs.INIT, "--job init", BatchRunStatus.RUNNING, null,
                started, null, null, null, "执行中"), identity.id());

        BatchRun got = service.get("live-1");
        assertEquals(BatchRunStatus.SUCCEEDED, got.status());
        assertEquals(started, got.startedAt(), "采纳终态不能把开始时刻改回入队时刻");
        assertEquals(BatchRunStatus.SUCCEEDED, service.get("live-1").status());
        assertEquals(BatchRunStatus.SUCCEEDED, store.find("live-1").orElseThrow().status());
    }

    @Test
    void tail只认配置日志目录下的文件() throws Exception {
        BatchJobService service = newService(props("/bin/echo {job}"));
        BatchRun run = service.submit(LakeJobs.INIT, null);
        Path valid = Path.of("target/test-logs", run.id() + ".log");
        Files.writeString(valid, "valid-line\n");
        assertEquals(List.of("valid-line"), service.tail(run.id(), 10));

        BatchRun poisoned = new BatchRun(run.id(), run.job(), run.command(), BatchRunStatus.RUNNING, null,
                run.startedAt(), null, null, "/etc/passwd", "状态库被污染");
        store.finish(poisoned);
        assertTrue(service.tail(run.id(), 10).isEmpty(), "库里的路径必须落在 log-dir 下才允许读");
    }

    @Test
    void 白名单外的作业直接拒绝() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        ApiException e = assertThrows(ApiException.class,
                () -> service.submit("drop-everything", null));
        assertEquals(ErrorCode.BATCH_JOB_UNKNOWN, e.code());
    }

    @Test
    void 关闭时拒绝所有作业() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setEnabled(false);
        ApiException e = assertThrows(ApiException.class,
                () -> newService(properties).submit(LakeJobs.SHOW, null));
        assertEquals(ErrorCode.BATCH_DISABLED, e.code());
    }

    @Test
    void 列表合并湖表历史且运行状态优先() throws Exception {
        BatchRun persisted = new BatchRun("run-1", LakeJobs.INIT, "--job " + LakeJobs.INIT, BatchRunStatus.SUCCEEDED, 0,
                Instant.parse("2026-11-01T00:00:00Z"), Instant.parse("2026-11-01T00:00:05Z"),
                5000L, null, "历史");
        BatchHistoryService history = new BatchHistoryService(null, null) {
            @Override
            public BatchHistoryService.Result recent(int limit) {
                return new BatchHistoryService.Result(List.of(persisted),
                        new RunsView.History(RunsView.History.Status.OK, null, "iceberg.ops.batch_runs"));
            }

            @Override
            public BatchRun find(String id) {
                return "run-1".equals(id) ? persisted : null;
            }
        };
        LakeProperties properties = props("/bin/sh -c \"echo done; exit 0\"");
        store = new InMemoryRunStateStore();
        logs = new InMemoryLogStore();
        identity = new BatchIdentity();
        liveRuns = new RunningRunRegistry();
        dispatcher = new JobDispatcher(store, null, Map.of("local", new LocalProcessJobExecutor(properties, logs)),
                new JobCompletionService(store, liveRuns, history, auditService(), metrics(), null),
                identity, liveRuns, metrics(), null, properties, Schedulers.immediate());
        BatchJobService service = new BatchJobService(properties, history, store, logs, identity, liveRuns, auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());
        BatchRun submitted = service.submit(LakeJobs.INIT, null);
        dispatch();
        BatchRun done = await(service, submitted.id());

        assertEquals(2, service.list(20).runs().size());
        assertEquals(done, service.get(done.id()));
        assertEquals(persisted, service.get("run-1"));
        assertNotEquals(done.id(), persisted.id());
        assertTrue(service.tail("run-1", 10).isEmpty());
        assertThrows(ApiException.class, () -> service.get("run-unknown"));
    }

    /** 历史脏值会映射成 null 状态，不能拿去 finish（status 列 NOT NULL），必须走 markLost 兜底 */
    @Test
    void 对账只采纳已知的湖表终态() {
        assertFalse(BatchJobService.isArchivedTerminal(null));
        assertFalse(BatchJobService.isArchivedTerminal(archivedWith(null)));
        assertFalse(BatchJobService.isArchivedTerminal(archivedWith(BatchRunStatus.RUNNING)));
        assertFalse(BatchJobService.isArchivedTerminal(archivedWith(BatchRunStatus.QUEUED)));
        assertTrue(BatchJobService.isArchivedTerminal(archivedWith(BatchRunStatus.SUCCEEDED)));
        assertTrue(BatchJobService.isArchivedTerminal(archivedWith(BatchRunStatus.FAILED)));
        assertTrue(BatchJobService.isArchivedTerminal(archivedWith(BatchRunStatus.TIMEOUT)));
    }

    private static BatchRun archivedWith(BatchRunStatus status) {
        return new BatchRun("run-archived", LakeJobs.INIT, "--job init", status, 0,
                Instant.now(), Instant.now(), 0L, null, "历史");
    }

    @Test
    void 排队深度到顶后拒绝新提交() {
        LakeProperties properties = props("/bin/sh -c \"exit 0\"");
        properties.getBatch().setMaxQueuedJobs(2);
        BatchJobService service = newService(properties);
        service.submit(LakeJobs.INIT, null);
        service.submit(LakeJobs.INGEST, null);

        ApiException rejected = assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.SHOW, null));
        assertEquals(ErrorCode.BATCH_QUEUE_FULL, rejected.code());
        assertEquals(2, store.queuedCount(), "被拒的提交不应落库");
    }

    @Test
    void 队列满时幂等重提仍返回原记录() {
        LakeProperties properties = props("/bin/sh -c \"exit 0\"");
        properties.getBatch().setMaxQueuedJobs(1);
        BatchJobService service = newService(properties);
        BatchRun first = service.submit(LakeJobs.INIT, "queue-key");
        BatchRun again = service.submit(LakeJobs.INIT, "queue-key");
        assertEquals(first.id(), again.id());
        assertEquals(1, store.queuedCount());
        assertThrows(ApiException.class, () -> service.submit(LakeJobs.SHOW, null));
    }

    @Test
    void 命令分词支持引号包裹的参数() {
        assertEquals(List.of("spark-submit", "--conf", "spark.driver.memory=2g", "--class", "a.B"),
                BatchJobService.tokenize("spark-submit --conf spark.driver.memory=2g --class a.B"));
        assertEquals(List.of("/bin/sh", "-c", "echo hello world"),
                BatchJobService.tokenize("/bin/sh -c \"echo hello world\""));
    }

    @Test
    void 只有跑过但没成功的终态才允许原地重排() {
        // SUCCEEDED 走幂等命中直接返回；QUEUED/RUNNING 还在被调度器推进，重排会把在跑的作业打回队列
        assertFalse(BatchJobService.isRetryableTerminal(null));
        assertFalse(BatchJobService.isRetryableTerminal(BatchRunStatus.SUCCEEDED));
        assertFalse(BatchJobService.isRetryableTerminal(BatchRunStatus.QUEUED));
        assertFalse(BatchJobService.isRetryableTerminal(BatchRunStatus.RUNNING));
        assertTrue(BatchJobService.isRetryableTerminal(BatchRunStatus.FAILED));
        assertTrue(BatchJobService.isRetryableTerminal(BatchRunStatus.TIMEOUT));
        assertTrue(BatchJobService.isRetryableTerminal(BatchRunStatus.ABORTED));
    }

    @Test
    void 同一逻辑日的失败重提复用runId重新排队() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        BatchRun first = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(RunKind.DAILY, first.runKind());
        assertEquals(LocalDate.parse("2026-12-08"), first.logicalDate());

        // 模拟一次 RETRYABLE 失败：退出码 3
        store.finish(first.finished(BatchRunStatus.FAILED, 3, "瞬时故障", 100));

        BatchRun retried = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(first.id(), retried.id(), "同一逻辑日不能新增第二条运行记录");
        assertEquals(BatchRunStatus.QUEUED, retried.status(), "重提必须让它真的再跑一次");
        assertEquals(1, store.recent(10).size());
    }

    @Test
    void 重跑进行中不会被上一次尝试的归档终态秒杀() {
        LakeProperties properties = props("/bin/echo {job}");
        newService(properties); // 先初始化 store / logs / identity / liveRuns 等替身
        // 上一次尝试的归档终点早于本次开始：非法“终态”不能被采纳
        BatchRun oldAttempt = new BatchRun("ignored", LakeJobs.INGEST, "--job ingest",
                BatchRunStatus.FAILED, 3,
                Instant.now().minusSeconds(300), Instant.now().minusSeconds(200),
                100_000L, null, "上次的瞬时故障", Instant.now().minusSeconds(300),
                LocalDate.parse("2026-12-08"), RunKind.DAILY,
                com.demo.lake.common.batch.FailureClass.RETRYABLE, 1);
        BatchHistoryService history = new BatchHistoryService(null, null) {
            @Override
            public BatchRun find(String id) {
                return oldAttempt;
            }

            @Override
            public BatchHistoryService.Result recent(int limit) {
                return new BatchHistoryService.Result(List.of(oldAttempt),
                        new RunsView.History(RunsView.History.Status.OK, null, "iceberg.ops.batch_runs"));
            }
        };
        BatchJobService service = new BatchJobService(properties, history, store, logs, identity,
                liveRuns, auditService(), auditTextStore(), metrics(), null, Schedulers.immediate());

        BatchRun first = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        store.finish(first.finished(BatchRunStatus.FAILED, 3, "瞬时故障", 100));
        service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        BatchRun running = store.claimNext("test");
        assertTrue(running != null && running.status() == BatchRunStatus.RUNNING);

        assertEquals(BatchRunStatus.RUNNING, service.get(running.id()).status(),
                "旧尝试的 FAILED 不能让当前 RUNNING 提前落终态");
        assertEquals(BatchRunStatus.RUNNING, store.find(running.id()).orElseThrow().status());
        assertEquals(BatchRunStatus.RUNNING, service.list(10).runs().getFirst().status(),
                "列表合并也不能把当前 RUNNING 覆盖成旧尝试的 FAILED");
    }

    @Test
    void 只读作业同一逻辑日可以跑多次且各自留痕() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        BatchRun first = service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-08"), "daily");
        BatchRun second = service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-08"), "daily");

        assertNotEquals(first.id(), second.id(), "只读巡检第二次提交必须真的再跑一次");
        assertEquals(BatchRunStatus.QUEUED, second.status());
        assertEquals(1, first.runSeq());
        assertEquals(2, second.runSeq());
        assertEquals(2, store.recent(10).size());
        assertTrue(store.findByIdempotencyKey("lake-show-2026-12-08").isEmpty(),
                "可重复执行的作业不派生幂等键，否则第二次会被自己上一次的键挡回去");
    }

    @Test
    void 业务写入作业同一逻辑日仍然只跑一次() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        BatchRun first = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        BatchRun again = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");

        assertEquals(first.id(), again.id(), "写业务表的作业仍然是一天一条");
        assertEquals(1, store.recent(10).size());
    }

    @Test
    void 上游最近一次失败但成功过时下游仍放行() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.TRANSFORM, LakeJobs.QUALITY));
        BatchJobService service = newService(properties);

        LocalDate date = LocalDate.parse("2026-12-08");
        Instant okAt = Instant.parse("2026-12-08T01:00:00Z");
        // 质量检查是审计写入，同一天可以跑多次：先成功一次，后面又跑了一次失败
        store.insert(new BatchRun("q-ok", LakeJobs.QUALITY, "--job quality", BatchRunStatus.SUCCEEDED, 0,
                okAt, okAt, 1_000L, null, "完成", okAt, date, RunKind.DAILY, null, 1), identity.id());
        Instant failedAt = okAt.plusSeconds(3_600);
        store.insert(new BatchRun("q-late", LakeJobs.QUALITY, "--job quality", BatchRunStatus.FAILED, 1,
                failedAt, failedAt, 500L, null, "重跑失败", failedAt, date, RunKind.DAILY, null, 2),
                identity.id());

        BatchRun submitted = service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status(),
                "依赖门看的是「这个日子成功过没有」，不能因为最新一次失败就把下游卡死");
    }


    @Test
    void 不传幂等键时按job与逻辑日和运行类型派生() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        // 控制台不传 Idempotency-Key：键必须落成派生形式，下游依赖门才查得到这条前置
        BatchRun run = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");

        assertEquals(run.id(),
                store.findByIdempotencyKey("lake-ingest-2026-12-08").map(BatchRun::id).orElse(null),
                "不传键时必须按 lake-<job>-<date> 落库");
        assertEquals(run.id(),
                store.findByIdempotencyKey(
                        RunKind.DAILY.idempotencyKey(LakeJobs.INGEST, "2026-12-08"))
                        .map(BatchRun::id).orElse(null));
    }

    @Test
    void 回填与日常是两条独立的逻辑运行() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        BatchRun daily = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "daily");
        BatchRun backfill = service.submit(LakeJobs.INGEST, null, LocalDate.parse("2026-12-08"), "backfill");
        assertNotEquals(daily.id(), backfill.id());
        assertEquals(RunKind.BACKFILL, backfill.runKind());
        assertEquals(2, store.recent(10).size());
    }

    @Test
    void 回填必须显式带逻辑日() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        ApiException e = assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.INGEST, null, null, "backfill"));
        assertEquals(ErrorCode.BATCH_KEY_INVALID, e.code());
    }

    @Test
    void 前置作业未成功时拒绝提交() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST));
        BatchJobService service = newService(properties);

        ApiException blocked = assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily"));
        assertEquals(ErrorCode.BATCH_NOT_READY, blocked.code());

        // 前置就位（同一逻辑日的 ingest 成功）后放行
        String ingestKey = RunKind.DAILY.idempotencyKey(LakeJobs.INGEST, "2026-12-08");
        BatchRun upstream = new BatchRun("run-upstream", LakeJobs.INGEST, "--job ingest",
                BatchRunStatus.SUCCEEDED, 0, Instant.now(), Instant.now(), 10L, null, "完成",
                Instant.now(), LocalDate.parse("2026-12-08"), RunKind.DAILY, null, null);
        store.insert(upstream, identity.id());
        store.recordIdempotency(ingestKey, upstream.id());

        BatchRun submitted = service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
    }

    @Test
    void 回填前置成功后日常下游放行() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.QUALITY, LakeJobs.TRANSFORM));
        BatchJobService service = newService(properties);
        LocalDate date = LocalDate.parse("2026-12-24");

        // 上游 transform 只跑过 BACKFILL 并成功（回填批次产出 D 日 silver/gold）
        BatchRun upstream = new BatchRun("run-upstream-bf", LakeJobs.TRANSFORM, "--job transform",
                BatchRunStatus.SUCCEEDED, 0, Instant.now(), Instant.now(), 10L, null, "完成",
                Instant.now(), date, RunKind.BACKFILL, null, null);
        store.insert(upstream, identity.id());
        store.recordIdempotency(RunKind.BACKFILL.idempotencyKey(LakeJobs.TRANSFORM, date.toString()), upstream.id());

        // 再以 daily 提交下游 quality：依赖门看的是 D 日数据是否产出，不该卡 run_kind
        BatchRun submitted = service.submit(LakeJobs.QUALITY, null, date, "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
    }

    @Test
    void 回填批次同链前置豁免只对内生效() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST));
        BatchJobService service = newService(properties);
        LocalDate date = LocalDate.parse("2026-12-08");

        // 普通提交（含 HTTP 入口）仍要受依赖门拦截
        assertThrows(ApiException.class, () -> service.submit(LakeJobs.TRANSFORM, null, date, "backfill"));

        // 回填批次内部已按 DAG 序把 ingest 排入队列，transform 可同批入队
        BatchRun submitted = service.submit(LakeJobs.TRANSFORM, null, date, "backfill",
                "operator", null, java.util.Set.of(LakeJobs.INGEST));
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
    }

    @Test
    void 前置作业用客户端幂等键提交时下游依然放行() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST));
        BatchJobService service = newService(properties);

        // 控制台提交时带的是 ui-<uuid>，库里只有这把键，没有派生键 lake-ingest-<date>
        BatchRun upstream = new BatchRun("run-upstream", LakeJobs.INGEST, "--job ingest",
                BatchRunStatus.SUCCEEDED, 0, Instant.now(), Instant.now(), 10L, null, "完成",
                Instant.now(), LocalDate.parse("2026-12-08"), RunKind.DAILY, null, null);
        store.insert(upstream, identity.id());
        store.recordIdempotency("ui-ccaa4601-741c-4445-9b42-fd30bfc65678", upstream.id());
        assertTrue(store.findByIdempotencyKey(
                        RunKind.DAILY.idempotencyKey(LakeJobs.INGEST, "2026-12-08")).isEmpty(),
                "前提：派生幂等键不存在，依赖检查必须回落到 (job, 逻辑日, 运行类型)");

        BatchRun submitted = service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status(),
                "上游已 SUCCEEDED，不能因为幂等键对不上就判前置未完成");
    }

    @Test
    void 幂等重放不受前置状态变化影响() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setDependencies(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST));
        BatchJobService service = newService(properties);

        String upstreamKey = RunKind.DAILY.idempotencyKey(LakeJobs.INGEST, "2026-12-08");
        BatchRun upstream = new BatchRun("run-upstream", LakeJobs.INGEST, "--job ingest",
                BatchRunStatus.SUCCEEDED, 0, Instant.now(), Instant.now(), 10L, null, "完成",
                Instant.now(), LocalDate.parse("2026-12-08"), RunKind.DAILY, null, null);
        store.insert(upstream, identity.id());
        store.recordIdempotency(upstreamKey, upstream.id());

        BatchRun first = service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily");
        // 前置后来失败了：重放仍应返回原记录，而不是变成 409
        store.finish(upstream.finished(BatchRunStatus.FAILED, 1, "上游被重跑", 10));

        BatchRun replay = service.submit(LakeJobs.TRANSFORM, null, LocalDate.parse("2026-12-08"), "daily");
        assertEquals(first.id(), replay.id(), "同一逻辑运行的重放不能因为前置变化变成 409");
    }

    @Test
    void 运行列表可以按逻辑日过滤() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        store.insert(runOn("run-1208", "2026-12-08"), identity.id());
        store.insert(runOn("run-1209", "2026-12-09"), identity.id());

        assertEquals(2, service.list(20).runs().size());
        List<BatchRun> filtered = service.list(20, LocalDate.parse("2026-12-08")).runs();
        assertEquals(1, filtered.size());
        assertEquals("run-1208", filtered.getFirst().id());
        assertEquals(2, service.list(20, null).runs().size(), "不传 date 时不过滤");
        // 日期格式校验已前移到请求绑定层（ApiDates）：service 只收 LocalDate，
        // 空白/非法字符串的拒绝语义由 ApiDatesTest 覆盖，这里不再重复。
    }

    private static BatchRun runOn(String id, String logicalDate) {
        LocalDate date = LocalDate.parse(logicalDate);
        return new BatchRun(id, LakeJobs.INIT, "--job init", BatchRunStatus.SUCCEEDED, 0,
                Instant.parse(logicalDate + "T01:00:00Z"), Instant.parse(logicalDate + "T01:00:05Z"),
                5_000L, null, "完成", Instant.parse(logicalDate + "T01:00:00Z"), date, RunKind.DAILY, null, null);
    }

    private static AuditService auditService() {
        return new AuditService(new AuditBuffer());
    }

    private static LakeMetrics metrics() {
        return new LakeMetrics(new SimpleMeterRegistry());
    }

    /** 测试里保险箱默认关闭，不需要数据库也不需要密钥 */
    private static AuditTextStore auditTextStore() {
        return new AuditTextStore(new LakeProperties(), null, new SimpleMeterRegistry());
    }

    @Test
    void tail优先读共享日志再退回本地文件() throws Exception {
        BatchJobService service = newService(props("/bin/echo never-dispatched"));
        BatchRun run = service.submit(LakeJobs.INIT, null);
        // 共享库有新行，本地文件故意写成不同内容
        logs.append(run.id(), List.of("shared-1", "shared-2"));
        Files.writeString(Path.of("target/test-logs", run.id() + ".log"), "local-only\n");

        List<String> tail = service.tail(run.id(), 10);
        assertEquals(List.of("shared-1", "shared-2"), tail);
    }

    /** 内存版共享日志，用于验证 tail / watcher 的读取顺序 */
    private DqResultView failedCheck(String severity) {
        return new DqResultView("r-1", "893", "silver_unique", "DAY", severity,
                3.0, 0.0, "DQ-DUP", 1766462700000L, LocalDate.parse("2026-12-24"), false);
    }

    private DqResultService gate(java.util.function.Function<LocalDate, Mono<List<DqResultView>>> handler) {
        return new DqResultService(null, null, Schedulers.immediate()) {
            @Override
            public Mono<List<DqResultView>> failedByLogicalDate(LocalDate logicalDate) {
                return handler.apply(logicalDate);
            }
        };
    }

    @Test
    void 发布质量闸门遇到同逻辑日ERROR失败时拒绝提交() {
        LakeProperties properties = props("/bin/echo {job}");
        BatchJobService service = newService(properties);
        service.setQualityOwnerService(new QualityOwnerService());
        service.setDqResultService(gate(date -> Mono.just(List.of(failedCheck("ERROR")))));

        ApiException error = assertThrows(ApiException.class,
                () -> service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-24"), "daily"));
        assertEquals(ErrorCode.BATCH_NOT_READY, error.code());
        assertTrue(error.getMessage().contains("silver_unique"));
        assertTrue(error.getMessage().contains("数据平台组"), "reasons 要带检查项责任人");
        assertEquals(0, store.recent(10).size(), "被闸门拒绝时不得落运行记录");
    }

    @Test
    void 发布质量闸门只有WARN失败时放行() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        service.setDqResultService(gate(date -> Mono.just(List.of(failedCheck("WARN")))));

        BatchRun submitted = service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-24"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
    }

    @Test
    void 发布质量闸门查询异常时降级放行() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        service.setDqResultService(gate(date -> Mono.error(new IllegalStateException("Trino 不可用"))));

        BatchRun submitted = service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-24"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status(), "质量门读失败不能阻断发布");
    }

    @Test
    void 发布质量闸门可通过配置关闭() {
        LakeProperties properties = props("/bin/echo {job}");
        properties.getBatch().setQualityGateJobs(List.of());
        BatchJobService service = newService(properties);
        service.setDqResultService(gate(date -> Mono.just(List.of(failedCheck("ERROR")))));

        BatchRun submitted = service.submit(LakeJobs.SHOW, null, LocalDate.parse("2026-12-24"), "daily");
        assertEquals(BatchRunStatus.QUEUED, submitted.status());
    }

    @Test
    void 阈值覆盖下发到quality与all且不重复追加() {
        BatchJobService service = newService(props("/bin/echo {job}"));
        service.setDqThresholdService(new DqThresholdService(null, null, null, Schedulers.immediate()) {
            @Override
            public Map<String, Double> effectiveOverrides() {
                return Map.of("silver_unique", 0.05, "gold_refund_rate", 1.5);
            }
        });

        String quality = service.withDqThresholds("bin/dev-batch.sh --job quality", "quality");
        assertEquals("bin/dev-batch.sh --job quality --dq-thresholds \"gold_refund_rate=1.5,silver_unique=0.05\"",
                quality);
        String all = service.withDqThresholds("bin/dev-batch.sh --job all", "all");
        assertTrue(all.contains("--dq-thresholds"), all);
        String already = service.withDqThresholds(
                "bin/dev-batch.sh --job quality --dq-thresholds \"silver_unique=0.1\"", "quality");
        assertEquals("bin/dev-batch.sh --job quality --dq-thresholds \"silver_unique=0.1\"", already);
        assertEquals("bin/dev-batch.sh --job transform",
                service.withDqThresholds("bin/dev-batch.sh --job transform", "transform"));
    }

    static class InMemoryLogStore implements LogStore {
        private final Map<String, List<LogLine>> lines = new ConcurrentHashMap<>();

        @Override
        public synchronized void append(String runId, List<String> newLines) {
            List<LogLine> all = lines.computeIfAbsent(runId, k -> new ArrayList<>());
            long seq = all.isEmpty() ? 0 : all.get(all.size() - 1).seq();
            for (String line : newLines) {
                all.add(new LogLine(++seq, line));
            }
        }

        @Override
        public List<LogLine> tail(String runId, int limit) {
            List<LogLine> all = lines.getOrDefault(runId, List.of());
            return List.copyOf(all.subList(Math.max(0, all.size() - limit), all.size()));
        }

        @Override
        public List<LogLine> since(
                String runId,
                long afterSeq,
                int limit) {
            return lines.getOrDefault(runId, List.of()).stream()
                    .filter(l -> l.seq() > afterSeq).limit(limit).toList();
        }

        @Override
        public int purge(Instant before) {
            return 0;
        }
    }

    /** 不连 Postgres 的测试替身：行为和 JdbcRunStateStore 一致，只是放在内存里 */
    @Test
    void 多个列表订阅共用一次轮询() throws Exception {
        LakeProperties properties = props("bin/echo {job}");
        newService(properties); // 初始化 store / logs / identity / liveRuns 等替身
        AtomicInteger polls = new AtomicInteger();
        BatchJobService service = new BatchJobService(properties, noHistory(), store, logs, identity,
                liveRuns, auditService(), auditTextStore(), metrics(), null, Schedulers.immediate()) {
            @Override
            public RunsView list(int limit) {
                polls.incrementAndGet();
                return super.list(limit);
            }
        };

        Disposable first = service.streamList(20).subscribe();
        Disposable second = service.streamList(5).subscribe();
        Thread.sleep(4_500); // 首帧 + 2s + 4s 两次轮询
        first.dispose();
        second.dispose();

        assertTrue(polls.get() >= 2 && polls.get() <= 4,
                "两个订阅应共用一条轮询，而不是各查各的: polls=" + polls.get());
    }

    @Test
    void 列表版本随终态与历史可用性变化() {
        Instant started = Instant.parse("2026-01-02T03:04:05Z");
        RunsView.History ok = new RunsView.History(RunsView.History.Status.OK, null, "iceberg.lake.ops.batch_runs");
        BatchRun queued = new BatchRun("r1", "init", "--job init", BatchRunStatus.QUEUED, null,
                started, null, null, null, "已排队");
        String version = BatchJobService.version(new RunsView(List.of(queued), ok));
        // 32 位 hashCode 会碰撞：版本号必须是 SHA-256 十六进制，避免假 304
        assertTrue(version.matches("[0-9a-f]{64}"), version);
        assertEquals(version, BatchJobService.version(new RunsView(List.of(queued), ok)));

        BatchRun done = queued.finished(BatchRunStatus.SUCCEEDED, 0, "完成", 1000);
        assertNotEquals(version, BatchJobService.version(new RunsView(List.of(done), ok)));
        RunsView.History broken = new RunsView.History(RunsView.History.Status.UNAVAILABLE, "连不上 Trino", null);
        assertNotEquals(version, BatchJobService.version(new RunsView(List.of(queued), broken)));
    }

    static class InMemoryRunStateStore implements RunStateStore {
        private final Map<String, BatchRun> runs = new ConcurrentHashMap<>();
        private final Map<String, String> idempotency = new ConcurrentHashMap<>();
        private final Map<String, String> handles = new ConcurrentHashMap<>();

        @Override
        public void insert(BatchRun run, String owner) {
            runs.put(run.id(), run);
        }

        @Override
        public synchronized String insertWithIdempotency(
                BatchRun run,
                String owner,
                String key) {
            BatchRun existing = findByIdempotencyKey(key).orElse(null);
            if (existing != null) {
                return existing.id();
            }
            insert(run, owner);
            idempotency.put(key, run.id());
            return run.id();
        }

        /** 与 JdbcRunStateStore 同语义：独占作业一天一条，可重复作业在锁内递增 run_seq */
        @Override
        public synchronized BatchRun submitQueued(
                BatchRun run,
                String owner,
                String key,
                int maxQueued,
                RunSemantics semantics) {
            if (key != null) {
                BatchRun existing = findByIdempotencyKey(key).orElse(null);
                if (existing != null) {
                    return existing;
                }
            }
            if (!semantics.allowsRepeatRuns()) {
                BatchRun byLogical = findByLogicalRun(run.job(), run.logicalDate(), run.runKind()).orElse(null);
                if (byLogical != null) {
                    return byLogical;
                }
            }
            if (queuedCount() >= maxQueued) {
                return null;
            }
            BatchRun stored = withRunSeq(run, nextRunSeq(run));
            runs.put(stored.id(), stored);
            if (key != null) {
                idempotency.put(key, stored.id());
            }
            return stored;
        }

        private int nextRunSeq(BatchRun run) {
            if (run.logicalDate() == null || run.runKind() == null) {
                return 1;
            }
            int max = 0;
            for (BatchRun candidate : runs.values()) {
                if (run.job().equals(candidate.job())
                        && run.logicalDate().equals(candidate.logicalDate())
                        && run.runKind() == candidate.runKind()) {
                    max = Math.max(max, candidate.runSeq() == null ? 0 : candidate.runSeq());
                }
            }
            return max + 1;
        }

        private static BatchRun withRunSeq(BatchRun run, int runSeq) {
            return new BatchRun(run.id(), run.job(), run.command(), run.status(), run.exitCode(),
                    run.startedAt(), run.finishedAt(), run.durationMs(), run.logFile(), run.message(),
                    run.queuedAt(), run.logicalDate(), run.runKind(), run.failureClass(), runSeq);
        }

        @Override
        public void finish(BatchRun run) {
            runs.put(run.id(), run);
        }

        @Override
        public void adoptTerminal(BatchRun archived) {
            BatchRun current = runs.get(archived.id());
            if (current != null) {
                runs.put(archived.id(), current.adopted(archived));
            }
        }

        @Override
        public Optional<BatchRun> find(String id) {
            return Optional.ofNullable(runs.get(id));
        }

        @Override
        public Optional<BatchRun> findByLogicalRun(
                String job,
                LocalDate logicalDate,
                RunKind runKind) {
            return runs.values().stream()
                    .filter(run -> job.equals(run.job())
                            && logicalDate.equals(run.logicalDate())
                            && runKind == run.runKind())
                    .max(Comparator.comparing(BatchRun::startedAt,
                            Comparator.nullsFirst(Comparator.naturalOrder())));
        }

        /** 与 JdbcRunStateStore 同语义：看「成功过没有」，不是「最新一次成没成功」 */
        @Override
        public boolean hasSucceeded(
                String job,
                LocalDate logicalDate,
                RunKind runKind) {
            return runs.values().stream()
                    .anyMatch(run -> job.equals(run.job())
                            && logicalDate.equals(run.logicalDate())
                            && runKind == run.runKind()
                            && BatchRunStatus.SUCCEEDED == run.status());
        }

        /** 与 JdbcRunStateStore 同语义：只把失败终态改回 QUEUED，同一 run_id 不放新记录 */
        @Override
        public synchronized boolean requeue(BatchRun run, int maxQueued) {
            if (queuedCount() >= maxQueued) {
                return false;
            }
            BatchRun current = runs.get(run.id());
            if (current == null || !BatchJobService.isRetryableTerminal(current.status())) {
                return false;
            }
            Instant now = Instant.now();
            runs.put(run.id(), new BatchRun(current.id(), current.job(), current.command(),
                    BatchRunStatus.QUEUED, null, now, null, null, current.logFile(),
                    "重新排队（重试）", now, current.logicalDate(), current.runKind(), null,
                    current.runSeq()));
            return true;
        }

        @Override
        public List<BatchRun> recent(int limit) {
            return runs.values().stream()
                    .sorted(Comparator.comparing(BatchRun::startedAt,
                            Comparator.nullsLast(Comparator.<Instant>reverseOrder())))
                    .limit(limit).toList();
        }

        @Override
        public void heartbeat(String runId, Instant now) {
        }

        @Override
        public List<BatchRun> staleRunning(Instant before) {
            return List.of();
        }

        @Override
        public void markLost(
                String id,
                String message,
                Instant now) {
            BatchRun run = runs.get(id);
            if (run != null) {
                runs.put(id, run.finished(BatchRunStatus.FAILED, 1, message, 0));
            }
        }

        @Override
        public Optional<BatchRun> findByIdempotencyKey(String key) {
            String id = idempotency.get(key);
            return id == null ? Optional.empty() : find(id);
        }

        @Override
        public void recordIdempotency(String key, String runId) {
            idempotency.putIfAbsent(key, runId);
        }

        @Override
        public int runningCount() {
            return (int) runs.values().stream().filter(r -> BatchRunStatus.RUNNING.equals(r.status())).count();
        }

        @Override
        public int queuedCount() {
            return (int) runs.values().stream().filter(r -> BatchRunStatus.QUEUED.equals(r.status())).count();
        }

        @Override
        public BatchRun claimNext(String owner) {
            BatchRun next = runs.values().stream()
                    .filter(r -> BatchRunStatus.QUEUED.equals(r.status()))
                    .min(Comparator.comparing(BatchRun::startedAt)).orElse(null);
            if (next == null) {
                return null;
            }
            BatchRun claimed = new BatchRun(next.id(), next.job(), next.command(), BatchRunStatus.RUNNING, null,
                    next.startedAt(), null, null, next.logFile(), "执行中");
            runs.put(next.id(), claimed);
            return claimed;
        }

        @Override
        public synchronized BatchRun claimNextIfSlotAvailable(String owner, int maxConcurrent) {
            if (runningCount() >= maxConcurrent) {
                return null;
            }
            return claimNext(owner);
        }

        @Override
        public void setHandle(String runId, String handle) {
            handles.put(runId, handle);
        }

        @Override
        public Optional<String> findHandle(String runId) {
            return Optional.ofNullable(handles.get(runId));
        }
    }
}
