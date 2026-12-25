package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.RunKind;
import com.demo.lake.common.batch.RunSemantics;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.RunsView;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.service.DqResultService;
import com.demo.lake.server.governance.service.DqThresholdService;
import com.demo.lake.server.governance.service.QualityOwnerService;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.observability.service.LakeMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.regex.Pattern;

/**
 * 批作业编排的入口：校验 → 幂等去重 → 落 QUEUED，剩下的交给 {@link JobDispatcher}。
 *
 * <p>这里不再 fork 子进程、也不在内存里维护运行态：状态在 Postgres（{@link RunStateStore}），
 * 执行方式由调度器选 local / Kubernetes。本类只负责对外的一致视图（列表、详情、日志尾部）
 * 和失联记录的心跳/对账。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class BatchJobService {

    private static final int MAX_TAIL_LINES = 200;
    private static final int MAX_IDEMPOTENCY_KEY = 128;
    /** SSE 源一次取的上限；各订阅者再按自己的 limit 截断 */
    private static final int STREAM_LIMIT = 100;
    /** 列表接口一次最多返回多少条；按逻辑日过滤时也用它当读取窗口的上界 */
    private static final int MAX_LIST_LIMIT = 100;
    /** 详情里等待湖表终态的探测间隔：SSE 每 500ms 调一次 get()，不能每次都打 Trino */
    private static final long ARCHIVE_CHECK_INTERVAL_MS = 2_000;
    private static final int MAX_ARCHIVE_CHECKS = 1_000;
    private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[A-Za-z0-9._:-]{1,128}");
    /** 开始时间倒序；历史记录时间解析失败时是 null，排到最后 */
    private static final Comparator<BatchRun> NEWEST_FIRST =
            Comparator.comparing(BatchRun::startedAt, Comparator.nullsLast(Comparator.<Instant>reverseOrder()));
    /** 子进程从这两个环境变量拿到服务端的运行 ID 与日志路径，写进 ops.batch_runs */
    static final String ENV_RUN_ID = "BATCH_RUN_ID";
    static final String ENV_RUN_LOG = "BATCH_RUN_LOG";
    /** 逻辑日与运行类型：子进程据此写一致的归档，ingest 回填也靠它进入 --backfill 模式 */
    static final String ENV_LOGICAL_DATE = "BATCH_LOGICAL_DATE";
    static final String ENV_RUN_KIND = "BATCH_RUN_KIND";
    /** 第几次运行：由服务端在提交锁内分配，子进程只负责原样写进归档 */
    static final String ENV_RUN_SEQ = "BATCH_RUN_SEQ";
    private static final String INGEST_SOURCE_ARG = "--ingest-source";
    /** 质量阈值覆盖下发参数：{@code --dq-thresholds check=value,...} */
    static final String DQ_THRESHOLDS_ARG = "--dq-thresholds";

    private final LakeProperties properties;
    private final BatchHistoryService history;
    private final RunStateStore state;
    private final LogStore logStore;
    private final BatchIdentity identity;
    private final RunningRunRegistry liveRuns;
    private final AuditService auditService;
    private final AuditTextStore auditTextStore;
    private final LakeMetrics metrics;
    private final ReadinessService readinessService;
    private final Scheduler blocking;
    private final Disposable.Composite maintenance = Disposables.composite();
    /** 阈值配置与质量门是可选协作组件：单测不注入时保持默认阈值 / 跳过质量门 */
    private DqThresholdService dqThresholdService;
    private DqResultService dqResultService;
    private QualityOwnerService qualityOwnerService;

    @Autowired(required = false)
    void setDqThresholdService(DqThresholdService dqThresholdService) {
        this.dqThresholdService = dqThresholdService;
    }

    @Autowired(required = false)
    void setDqResultService(DqResultService dqResultService) {
        this.dqResultService = dqResultService;
    }

    @Autowired(required = false)
    void setQualityOwnerService(QualityOwnerService qualityOwnerService) {
        this.qualityOwnerService = qualityOwnerService;
    }

    /**
     * 列表 SSE 的共享源：每个服务实例只有一条轮询流，扇出给所有订阅者。
     *
     * <p>一次性取 {@link #STREAM_LIMIT} 条，各订阅者再按自己的 limit 截断；
     * {@code share()} 带 refCount，第一个订阅者到来时启动轮询，最后一个断开时取消。
     * {@code onBackpressureLatest} + {@code concatMap(fn, 1)} 保证状态库慢时只补一次 list()，不会叠加成突发。</p>
     */
    private Flux<RunsView> sharedRuns;
    /** 共享源最近一次列表：share() 没有 replay，后加入的订阅者靠它补首帧 */
    private volatile RunsView latestRuns;
    /** 每个 run 下次允许查湖表终态的时刻，避免 SSE 轮询把 Trino 打爆 */
    private final ConcurrentMap<String, Long> archiveChecks = new ConcurrentHashMap<>();

    /** 连续失联周期计数：runId -> 已连续多少轮没拿到湖表终态 */
    private final ConcurrentMap<String, Integer> lostCycles = new ConcurrentHashMap<>();

    /** 生产装配 fail-fast：可选注入只为单测直接 new；Spring 容器里这三个协作者必须存在。 */
    @PostConstruct
    void verifyCollaborators() {
        if (dqThresholdService == null || dqResultService == null || qualityOwnerService == null) {
            throw new IllegalStateException("质量阈值/质量门协作者未注入（DqThresholdService / DqResultService / QualityOwnerService）");
        }
    }

    @PostConstruct
    void startMaintenance() {
        // 配置守卫：依赖门配错是静默失效（typo / 成环 / 空依赖），必须启动就炸，不能等第一次 409
        new BatchDependencyGuard(properties.getBatch()).check();
        LakeProperties.Batch.State conf = properties.getBatch().getState();
        // 配置守卫：staleAfterSeconds 必须大于 2 倍心跳周期，对账周期必须小于 staleAfterSeconds
        if (conf.getStaleAfterSeconds() <= 2 * conf.getHeartbeatSeconds()) {
            throw new IllegalStateException("配置非法: staleAfterSeconds(" + conf.getStaleAfterSeconds()
                    + ") 必须大于 2 × heartbeatSeconds(" + conf.getHeartbeatSeconds() + ")");
        }
        if (conf.getReconcileSeconds() >= conf.getStaleAfterSeconds()) {
            throw new IllegalStateException("配置非法: reconcileSeconds(" + conf.getReconcileSeconds()
                    + ") 必须小于 staleAfterSeconds(" + conf.getStaleAfterSeconds() + ")");
        }
        // concatMap 而不是 flatMap：同一时刻只有一轮在跑。
        // onBackpressureLatest + concatMap(fn, 1)：上一轮没跑完就只保留最新一个 tick，
        // 既不会叠出并发轮次，也不会让 interval 因下游暂时没需求而报 "Could not emit tick"
        maintenance.add(Flux.interval(Duration.ofSeconds(Math.max(1, conf.getHeartbeatSeconds())))
                .onBackpressureLatest()
                .concatMap(tick -> Mono.fromCallable(() -> {
                    // 只给「执行器还活着」的 run 续心跳；写终态失败时心跳也会停，交给对账收尸
                    // 批量 UPDATE：活跃作业多时避免 N 次状态库往返把连接池打满
                    try {
                        state.heartbeat(liveRuns.snapshot(), Instant.now());
                    } catch (RuntimeException e) {
                        log.warn("运行态心跳失败: {}", e.getMessage());
                    }
                    return true;
                }).onErrorResume(e -> {
                    log.warn("运行状态心跳失败: {}", e.getMessage());
                    return Mono.empty();
                }).subscribeOn(blocking), 1)
                .subscribe(ignored -> { }, e -> log.error("运行状态心跳定时器异常退出", e)));

        maintenance.add(Flux.interval(Duration.ofSeconds(Math.max(5, conf.getReconcileSeconds())))
                .onBackpressureLatest()
                .concatMap(tick -> Mono.fromCallable(() -> {
                    reconcile();
                    return true;
                }).onErrorResume(e -> {
                    log.warn("运行状态对账失败: {}", e.getMessage());
                    return Mono.empty();
                }).subscribeOn(blocking), 1)
                .subscribe(ignored -> { }, e -> log.error("运行状态对账定时器异常退出", e)));
    }

    /** 失联的 RUNNING：能从湖表拿到终态就采纳，否则按连续失联周期落终态；顺带重算并发计数、清理过期日志行 */
    private void reconcile() {
        long startMs = System.currentTimeMillis();
        auditTextStore.purge(Instant.now());
        int removed = logStore.purge(Instant.now().minus(
                Math.max(1, properties.getBatch().getState().getLogRetentionDays()), java.time.temporal.ChronoUnit.DAYS));
        if (removed > 0) {
            log.debug("清理过期作业日志 {} 行", removed);
        }
        // 兜底：旧版本只落终态没减计数时会留下泄漏，按真实 RUNNING 数重算（与认领/终态共用行锁）
        state.syncRunningCounter();
        LakeProperties.Batch.State conf = properties.getBatch().getState();
        Instant cutoff = Instant.now().minusSeconds(Math.max(30, conf.getStaleAfterSeconds()));
        List<BatchRun> staleRuns = state.staleRunning(cutoff);
        metrics.setRunningStale(staleRuns.size());
        // 每轮最多处理 staleBatch 条，避免大批失联时对账时长无界
        int staleBatch = Math.max(1, conf.getStaleBatch());
        int staleCycles = Math.max(1, conf.getStaleCycles());
        int processed = 0;
        for (BatchRun stale : staleRuns) {
            if (processed >= staleBatch) {
                log.warn("对账：本轮失联 RUNNING 超过 {} 条，剩余 {} 条下轮再处理", staleBatch,
                        staleRuns.size() - processed);
                break;
            }
            processed++;
            BatchHistoryService.Lookup lookup = history.lookup(stale.id());
            if (lookup.status() == BatchHistoryService.LookupStatus.UNAVAILABLE) {
                // 查询不可用不等于作业失联：本轮跳过，不计入失联周期
                log.info("对账：{} 湖表暂不可查，本轮跳过（不累计失联周期）", stale.id());
                continue;
            }
            BatchRun archived = lookup.run();
            if (isArchivedForCurrentAttempt(stale, archived)) {
                state.finish(archived);
                lostCycles.remove(stale.id());
                log.info("对账：{} 采纳湖表终态 {}", stale.id(), archived.status());
            } else {
                // 连续失联周期计数：Trino 抖动时不急于落终态
                int cycles = lostCycles.merge(stale.id(), 1, Integer::sum);
                if (cycles >= staleCycles) {
                    state.markLost(stale.id(), "运行实例失联（连续 " + cycles + " 个对账周期无心跳），请查看作业日志",
                            Instant.now());
                    lostCycles.remove(stale.id());
                    metrics.batchLost();
                    log.warn("对账：{} 连续 {} 个周期没有可用终态，标记实例失联", stale.id(), cycles);
                } else {
                    log.info("对账：{} 暂无湖表终态（第 {}/{} 个周期），暂不标记失联", stale.id(), cycles, staleCycles);
                }
            }
        }
        // K8s watch 随进程消失、停机被记成 ABORTED 的作业：湖表终态写入后仍有机会被采纳。
        // 窗口 + 每轮条数都设上限，避免积压时每分钟对 Trino 发大量 find。
        Instant recoverableSince = Instant.now().minus(
                Math.max(1, conf.getRecoverableWindowMinutes()),
                java.time.temporal.ChronoUnit.MINUTES);
        int recoverableBatch = Math.max(1, conf.getRecoverableBatch());
        for (BatchRun recoverable : state.recoverableTerminals(recoverableSince, recoverableBatch)) {
            BatchRun archived = history.find(recoverable.id());
            if (isArchivedForCurrentAttempt(recoverable, archived)) {
                state.adoptTerminal(archived);
                archiveChecks.remove(recoverable.id());
                log.info("对账：{} 用湖表终态 {} 覆盖服务侧终态 {}", recoverable.id(), archived.status(),
                        recoverable.status());
            }
        }
        metrics.batchReconcileDuration(System.currentTimeMillis() - startMs);
    }

    /**
     * 只有已知的终态才能采纳：{@code BatchRunStatus.from} 对历史脏值返回 null，
     * 直接拿去 {@code finish} 会把 null 写进状态库的 NOT NULL 列，让对账每轮都失败。
     */
    static boolean isArchivedTerminal(BatchRun archived) {
        if (archived == null) {
            return false;
        }
        BatchRunStatus status = archived.status();
        return status != null && status.isTerminal();
    }

    /**
     * 归档行是否属于当前这次尝试。
     *
     * <p>失败重排复用同一个 {@code run_id}，归档里仍留着上一次尝试的终态。若只按 id 采纳，
     * 重跑刚进入 RUNNING 时会被旧 FAILED 行「秒杀」：并发名额提前归还、真正跑完的结果反而写不进去。
     * 判据用归档结束时刻与本次开始时刻比较：旧尝试必然在本次开始前就已经结束。</p>
     */
    static boolean isArchivedForCurrentAttempt(
            BatchRun live,
            BatchRun archived) {
        if (!isArchivedTerminal(archived) || archived.finishedAt() == null) {
            return false;
        }
        return live.startedAt() == null || !archived.finishedAt().isBefore(live.startedAt());
    }

    /** 兼容旧调用方：不带逻辑日/运行类型时退化为纯幂等键提交。 */
    public BatchRun submit(String job, String idempotencyKey) {
        return submit(job, idempotencyKey, null, null);
    }

    /** 兼容后台/测试调用方：没有 HTTP 请求上下文时按系统主体记审计。 */
    public BatchRun submit(
            String job,
            String idempotencyKey,
            LocalDate logicalDateRaw,
            String runKindHeader) {
        return submit(job, idempotencyKey, logicalDateRaw, runKindHeader, "batch-service", AuditContext.system());
    }

    /**
     * 提交作业：校验白名单后先落 QUEUED。
     *
     * <p>「同一逻辑日能跑几次」由作业的运行语义 {@link RunSemantics} 决定，不是由日期决定：</p>
     * <ul>
     *   <li>只读/审计/幂等 DDL 作业：同一天可以跑多次，每次落一条独立记录。
     *       服务端不为它们派生幂等键——派生键会让第二次提交被上一次的键当成重放挡住；
     *       想重放就显式传 {@code Idempotency-Key}。</li>
     *   <li>业务写入作业：同一 {@code (job, 逻辑日, 运行类型)} 只有一条记录。
     *       重复提交返回原记录；已是可重试终态时原地重排（保持 run_id），让调度器的重试真能再跑一次。</li>
     * </ul>
     *
     * <p>幂等查找必须早于前置校验：同一逻辑运行的重放应返回原记录，
     * 不能因为上游状态已变化（readiness 过期、前置被重跑）把重放变成 409。</p>
     */
    public BatchRun submit(
            String job,
            String idempotencyKey,
            LocalDate logicalDateRaw,
            String runKindHeader,
            String actor,
            AuditContext auditContext) {
        return submit(job, idempotencyKey, logicalDateRaw, runKindHeader, actor, auditContext, Set.of());
    }

    /**
     * 回填批次内部使用：{@code satisfiedDependencies} 里的前置作业已由本批次按 DAG 拓扑序排入队列，
     * 不用再要求它们此刻已经 SUCCEEDED（否则同一批次里 transform 刚入队就会被依赖门拒掉）。
     *
     * <p>这个参数不对外暴露：HTTP 入口恒传空集，无法借此绕过普通提交的依赖门。
     * 执行顺序由 orders 管道租约 + 按入队时刻（started_ms）升序认领共同保证。</p>
     */
    public BatchRun submit(
            String job,
            String idempotencyKey,
            LocalDate logicalDateRaw,
            String runKindHeader,
            String actor,
            AuditContext auditContext,
            Set<String> satisfiedDependencies) {
        String auditActor = actor == null || actor.isBlank() ? "batch-service" : actor;
        AuditContext context = auditContext == null ? AuditContext.system() : auditContext;
        LakeProperties.Batch conf = properties.getBatch();
        if (!conf.isEnabled()) {
            throw new ApiException(ErrorCode.BATCH_DISABLED, "批作业编排已关闭");
        }
        if (job == null || !conf.getAllowedJobs().contains(job)) {
            throw new ApiException(ErrorCode.BATCH_JOB_UNKNOWN,
                    "不支持的作业: " + job + "，可选: " + conf.getAllowedJobs(),
                    Map.of("job", String.valueOf(job), "allowedJobs", conf.getAllowedJobs()));
        }
        // 逻辑日：缺省 UTC 今天（格式校验已在请求绑定阶段完成）；backfill 必须显式带日期
        LocalDate logicalDate = logicalDateRaw == null ? LocalDate.now(ZoneOffset.UTC) : logicalDateRaw;
        RunKind runKind = RunKind.from(runKindHeader);
        if (runKind == RunKind.BACKFILL && logicalDateRaw == null) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "backfill 必须带 logicalDate", Map.of());
        }
        RunSemantics semantics = LakeJobs.semanticsOf(job);
        // 派生键只给「不能重跑」的作业：可重复执行的作业派生同一个键，第二次提交会被自己挡回去
        String derivedKey = semantics.allowsRepeatRuns()
                ? null
                : runKind.idempotencyKey(job, logicalDate.toString());
        String key = resolveKey(idempotencyKey, derivedKey);
        if (key != null && (key.length() > MAX_IDEMPOTENCY_KEY || !IDEMPOTENCY_KEY.matcher(key).matches())) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "Idempotency-Key 只能是字母数字与 . _ : -，最长 128 字符",
                    Map.of("maxLength", MAX_IDEMPOTENCY_KEY));
        }
        int maxQueued = Math.max(1, conf.getMaxQueuedJobs());
        BatchRun existing = findExistingRun(job, key, logicalDate, runKind, semantics);
        if (existing != null) {
            // 同一逻辑运行已失败：保持 run_id 重新排队，让调度器的 RETRYABLE 重试真正再跑一次。
            // 只读作业不走这条路——它想要的是「再跑一次」，应该是一条新记录而不是覆盖旧记录。
            if (!semantics.allowsRepeatRuns() && isRetryableTerminal(existing.status())) {
                if (!state.requeue(existing, maxQueued)) {
                    // 队列满与「另一个重提已把它推进到 QUEUED/RUNNING」都会返回 false：
                    // 后者是并发重放的正常结果，应该返回 202 原记录，不能误报 429
                    BatchRun current = state.find(existing.id()).orElse(existing);
                    if (!isRetryableTerminal(current.status())) {
                        log.info("失败重试已由并发请求推进 {} -> {}（{}）",
                                job, current.id(), current.status());
                        return current;
                    }
                    metrics.batchQueueRejected(job);
                    throw new ApiException(ErrorCode.BATCH_QUEUE_FULL,
                            "排队中的作业已达上限 " + maxQueued + "，请等队列消化后再提交",
                            Map.of("limit", maxQueued));
                }
                BatchRun requeued = state.find(existing.id()).orElse(existing);
                auditService.record("batch.requeue", auditActor, Map.of(
                        "run_id", requeued.id(), "job", job,
                        "logical_date", logicalDate.toString(), "run_kind", runKind.name(),
                        "outcome", "success"), context);
                log.info("失败重试已重新排队 {} -> {}（date={} kind={}）",
                        job, requeued.id(), logicalDate, runKind);
                return requeued;
            }
            log.info("幂等命中 {} -> {}", key, existing.id());
            return existing;
        }

        // 前置校验（纵深防御）：运行依赖 + 就绪依赖
        checkDependencies(job, logicalDate, runKind, satisfiedDependencies);

        String command = withDqThresholds(
                withIngestSource(
                        conf.getCommandTemplate().replace("{job}", job),
                        job,
                        conf.getIngestSource()),
                job);
        String id = RunIds.generate();
        Path logFile = Paths.get(conf.getLogDir()).toAbsolutePath().resolve(id + ".log");
        try {
            Files.createDirectories(logFile.getParent());
        } catch (IOException e) {
            // 5xx 对外只给 SYS_UNEXPECTED，内部路径只进日志
            throw new IllegalStateException("无法创建日志目录: " + logFile.getParent(), e);
        }

        BatchRun run = new BatchRun(id, job, command, BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, logFile.toString(), "已排队，等待调度",
                Instant.now(), logicalDate, runKind, null, null);
        // 幂等查键 + 逻辑运行回查 + run_seq 分配 + 队列深度检查 + 插入，在存储层的一次提交锁里完成
        BatchRun queued;
        try {
            queued = state.submitQueued(run, identity.id(), key, maxQueued, semantics);
        } catch (RuntimeException e) {
            log.error("运行态写入失败，拒绝提交作业 {}", job, e);
            throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                        "运行状态库不可用，无法提交作业", Map.of(), e);
        }
        if (queued == null) {
            metrics.batchQueueRejected(job);
            auditService.record("batch.queue.rejected", auditActor,
                    java.util.Map.of("job", job, "limit", maxQueued, "outcome", "denied"), context);
            log.warn("排队作业已达上限 {}，拒绝提交 {}", maxQueued, job);
            throw new ApiException(ErrorCode.BATCH_QUEUE_FULL,
                    "排队中的作业已达上限 " + maxQueued + "，请等队列消化后再提交",
                    Map.of("limit", maxQueued));
        }
        if (!run.id().equals(queued.id())) {
            log.info("幂等命中 {} -> {}", key, queued.id());
            return queued;
        }
        metrics.batchSubmitted(job);
        auditService.record("batch.submit", auditActor, java.util.Map.of(
                "run_id", id, "job", job, "idempotent", String.valueOf(key != null),
                "logical_date", logicalDate.toString(), "run_kind", runKind.name(),
                "run_seq", String.valueOf(queued.runSeq()), "outcome", "success"), context);
        log.info("批作业已排队 {} -> {}（date={} kind={} seq={}）",
                job, id, logicalDate, runKind, queued.runSeq());
        return queued;
    }

    /**
     * 前置校验（纵深防御）：DAG 依赖的事实源是调度器，这里只做提交时的兜底检查。
     *
     * <p>1. 运行依赖：同逻辑日前置 job 有 SUCCEEDED；
     * 2. 就绪依赖：readiness-jobs 里的 job 要求同日期就绪信号 ready=true；
     * 3. 发布质量闸门：quality-gate-jobs 里的 job 要求同逻辑日没有 ERROR 级质量失败
     * （读 {@code ops.dq_results}；查询失败降级放行并打 warning）。</p>
     *
     * <p>依赖门（1）看 quality 作业是否 SUCCEEDED；质量闸门（3）用于没有配 quality 依赖的
     * 发布类作业（默认 show），避免为了卡发布而篡改整个依赖图。</p>
     */
    private void checkDependencies(
            String job,
            LocalDate logicalDate,
            RunKind runKind,
            Set<String> satisfiedDependencies) {
        LakeProperties.Batch conf = properties.getBatch();
        String dateStr = logicalDate.toString();
        // 1. 运行依赖
        String upstream = conf.getDependencies().get(job);
        if (upstream != null && !upstream.isBlank()) {
            for (String dep : upstream.split(",")) {
                String depJob = dep.trim();
                if (depJob.isEmpty()) {
                    continue;
                }
                // 同批次里已按 DAG 序提交的前置，靠管道租约 + 入队顺序保证执行在其之前
                if (satisfiedDependencies != null && satisfiedDependencies.contains(depJob)) {
                    continue;
                }
                boolean upstreamSucceeded;
                BatchRun latest;
                try {
                    // 判据是「这个逻辑日成功过没有」，而不是「最新一次成没成功」：
                    // 只读作业重跑失败不该把已经发布过的下游信号作废，否则依赖门会随重跑抖动。
                    // 也不限 run_kind：上游产出按逻辑日分区，回填跑成的 transform 已经把 D 日数据写好，
                    // 之后再提交 daily 的 quality 不该被判「前置未完成」。
                    upstreamSucceeded = state.hasSucceeded(depJob, logicalDate);
                    latest = upstreamSucceeded
                            ? null
                            : state.findLatestByLogicalDate(depJob, logicalDate)
                                    // 兼容 G02 之前的老记录：没有 logical_date，只能按派生键找回
                                    .or(() -> state.findByIdempotencyKey(
                                            runKind.idempotencyKey(depJob, dateStr)))
                                    .orElse(null);
                    if (!upstreamSucceeded && latest != null) {
                        upstreamSucceeded = latest.status() == BatchRunStatus.SUCCEEDED;
                    }
                } catch (RuntimeException e) {
                    throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                            "运行状态库不可用，无法校验前置依赖", Map.of(), e);
                }
                if (!upstreamSucceeded) {
                    throw new ApiException(ErrorCode.BATCH_NOT_READY,
                            "前置作业未完成: " + depJob + "（date=" + dateStr + "）",
                            Map.of("dependency", depJob, "expected", "SUCCEEDED",
                                    "actual", latest == null || latest.status() == null
                                            ? "NOT_FOUND" : latest.status().name()));
                }
            }
        }
        // 2. 就绪依赖
        if (conf.getReadinessJobs().contains(job)) {
            com.demo.lake.server.batch.model.ReadinessView view = readinessService.check(job, logicalDate);
            if (!view.ready()) {
                throw new ApiException(ErrorCode.BATCH_NOT_READY,
                        "数据未就绪: " + String.join("; ", view.reasons()),
                        Map.of("job", job, "date", dateStr, "reasons", view.reasons()));
            }
        }
        // 3. 发布质量闸门：同逻辑日有 ERROR 级质量失败时阻断（读 ops.dq_results，读失败不阻断）
        checkQualityGate(job, logicalDate, conf);
    }

    private void checkQualityGate(
            String job,
            LocalDate logicalDate,
            LakeProperties.Batch conf) {
        List<String> gateJobs = conf.getQualityGateJobs();
        if (dqResultService == null || gateJobs == null || !gateJobs.contains(job)) {
            return;
        }
        List<DqResultView> failed;
        try {
            failed = dqResultService.failedByLogicalDate(logicalDate).block(Duration.ofSeconds(5));
        } catch (RuntimeException e) {
            log.warn("质量门查询失败，放行 {}（date={}）: {}", job, logicalDate, e.getMessage());
            return;
        }
        if (failed == null || failed.isEmpty()) {
            return;
        }
        List<String> reasons = failed.stream()
                .filter(row -> "ERROR".equals(row.severity()))
                .map(row -> row.check() + " observed=" + row.observed() + " > threshold=" + row.threshold()
                        + "（责任人 " + ownerOf(row.check()) + "，run_id " + row.runId() + "）")
                .toList();
        if (reasons.isEmpty()) {
            return;
        }
        String message = "质量门未通过: " + String.join("; ", reasons);
        throw new ApiException(ErrorCode.BATCH_NOT_READY, message,
                Map.of("job", job, "date", logicalDate.toString(), "reasons", reasons));
    }

    private String ownerOf(String check) {
        return qualityOwnerService == null ? "-" : qualityOwnerService.ownerOf(check);
    }

    /** 客户端显式传 key 时保持原有契约；没传 key 时按 job/date/kind 推导。 */
    private static String resolveKey(String clientKey, String derivedKey) {
        return clientKey == null || clientKey.isBlank() ? derivedKey : clientKey.trim();
    }

    /**
     * 找同一逻辑运行已有的记录：先按 Idempotency-Key（兼容历史/自定义 key），
     * 再按 {@code (job, logical_date, run_kind)} 回落。
     *
     * <p>回落只在「不能重跑」的语义下做：可重复执行的作业同一天本来就有 N 条记录，
     * 再按逻辑运行回落就等于把第二次提交变成一次重放，用户点了没反应。</p>
     */
    private BatchRun findExistingRun(
            String job,
            String key,
            LocalDate logicalDate,
            RunKind runKind,
            RunSemantics semantics) {
        try {
            if (key != null) {
                BatchRun byKey = state.findByIdempotencyKey(key).orElse(null);
                if (byKey != null) {
                    return byKey;
                }
            }
            if (semantics.allowsRepeatRuns()) {
                return null;
            }
            return state.findByLogicalRun(job, logicalDate, runKind).orElse(null);
        } catch (RuntimeException e) {
            // 提交快路径也必须和 submitQueued 一样映射成 503，不能漏成通用 500
            log.error("查幂等/逻辑运行失败 job={} date={} kind={}", job, logicalDate, runKind, e);
            throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                    "运行状态库不可用，无法提交作业", Map.of(), e);
        }
    }

    /**
     * 列表 SSE：首帧立即推当前列表，之后跟随共享轮询，内容没变就不推。
     * 页面不必每 6 秒重发整份列表请求；查询仍走 blocking 调度器。
     */
    public synchronized Flux<RunsView> streamList(int limit) {
        if (sharedRuns == null) {
            // 构造器完成后才能引用 blocking；share() 带 refCount，最后一个订阅者断开就停轮询
            sharedRuns = Flux.defer(() -> {
                Mono<RunsView> first = Mono.fromCallable(() -> list(STREAM_LIMIT)).subscribeOn(blocking);
                Flux<RunsView> polls = Flux.interval(Duration.ofSeconds(2))
                        // 只保留最新一个 tick：onBackpressureLatest 请求无界（interval 不会因缺需求报错），
                        // concatMap(fn, 1) 一次只要一个，上一轮 list() 没跑完时中间 tick 直接丢
                        .onBackpressureLatest()
                        .concatMap(tick -> Mono.fromCallable(() -> list(STREAM_LIMIT)).subscribeOn(blocking), 1);
                return Flux.concat(first, polls).distinctUntilChanged(BatchJobService::version);
            })
                    .doOnNext(view -> latestRuns = view)
                    // 最后一个订阅者断开时清缓存：不跨空闲期留下过期列表
                    .doFinally(signal -> latestRuns = null)
                    .share();
        }
        int capped = Math.clamp(limit, 1, STREAM_LIMIT);
        // share() 不重放：后加入的标签页先补一条缓存快照，不用等下一轮 2s 轮询；
        // 首个订阅者缓存为空，仍由共享源自己发首帧，不会重复
        Flux<RunsView> replayed = Flux.defer(() -> {
            RunsView latest = latestRuns;
            return latest == null ? Flux.<RunsView>empty() : Flux.<RunsView>just(latest);
        });
        return Flux.concat(replayed, sharedRuns)
                .map(view -> new RunsView(view.runs().stream().limit(capped).toList(), view.history()))
                .distinctUntilChanged(BatchJobService::version);
    }

    /** 列表版本号：ETag 与 SSE 去重共用；覆盖终态/耗时/历史可用性这些页面关心的字段 */
    public static String version(RunsView view) {
        StringBuilder builder = new StringBuilder();
        RunsView.History history = view.history();
        builder.append(history == null ? "?" : history.status()).append('|');
        if (history != null) {
            builder.append(history.hint()).append('|');
        }
        for (BatchRun run : view.runs()) {
            builder.append(run.id()).append(':').append(run.status()).append(':')
                    .append(run.exitCode()).append(':')
                    .append(run.finishedAt() == null ? 0 : run.finishedAt().toEpochMilli()).append(':')
                    .append(run.durationMs()).append(';');
        }
        // 32 位 hashCode 的碰撞会让两份不同列表拿到同一个 ETag，回 304 后前端永远看不到更新。
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(builder.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 不可用，无法计算运行列表版本号", e);
        }
    }

    /** 运行状态库 ∪ 湖表历史，按 id 去重（终态优先），再按开始时间倒序截断 */
    public RunsView list(int limit) {
        return list(limit, null);
    }

    /**
     * 带逻辑日过滤的列表。
     *
     * <p>过滤在内存里做（状态库与湖表各读一次，避免为演示规模再长一条 SQL），
     * 所以带日期时要读比 limit 更大的窗口：否则最近 N 条全是别的日期，
     * 目标日的记录会被窗口截掉、看起来像「那天没跑过」。窗口仍按列表接口上限封顶。</p>
     *
     * @param logicalDate 逻辑日 YYYY-MM-DD；null/空白表示不过滤
     */
    public RunsView list(
            int limit,
            LocalDate logicalDate) {
        int cappedLimit = Math.clamp(limit, 1, MAX_LIST_LIMIT);
        LocalDate filter = logicalDate;
        int window = filter == null ? cappedLimit : MAX_LIST_LIMIT;
        Map<String, BatchRun> merged = new LinkedHashMap<>();
        try {
            state.recent(window).forEach(run -> merged.put(run.id(), run));
        } catch (RuntimeException e) {
            log.warn("读运行状态失败（只显示湖表历史）: {}", e.getMessage());
        }

        BatchHistoryService.Result persisted = history.recent(window);
        for (BatchRun run : persisted.runs()) {
            BatchRun current = merged.get(run.id());
            if (current == null) {
                // 同一 id 的归档已由 BatchHistoryService 去重成最新尝试，先到先留
                merged.put(run.id(), run);
            } else if (!isTerminal(current.status()) && isArchivedForCurrentAttempt(current, run)) {
                // 本次尝试的归档终态比状态库更早可见；旧尝试的终态不能覆盖仍在跑的记录
                merged.put(run.id(), run);
            }
        }

        List<BatchRun> ordered = merged.values().stream()
                .filter(run -> filter == null || filter.equals(run.logicalDate()))
                .sorted(NEWEST_FIRST)
                .limit(cappedLimit)
                .toList();
        return new RunsView(ordered, persisted.history());
    }

    /**
     * 先看运行状态库；RUNNING 记录按节流间隔探一次湖表，拿到终态就写回状态库，
     * 让列表 / 详情 / SSE 不再出现「列表已成功、详情还 Running」的窗口。
     * 只有状态库里没有的记录（命令行直跑、历史归档）才直接回落湖表。
     *
     * <p>QUEUED 不可能有归档终态，不探测；RUNNING 采纳终态时走 {@link RunStateStore#finish}
     * 而不是 {@link RunStateStore#adoptTerminal}，因为前者会一并归还并发名额。</p>
     */
    public BatchRun get(String id) {
        try {
            BatchRun live = state.find(id).orElse(null);
            if (live != null) {
                if (live.status() != BatchRunStatus.RUNNING || history == null || !shouldCheckArchive(id)) {
                    return live;
                }
                BatchRun archived = history.find(id);
                if (isArchivedForCurrentAttempt(live, archived)) {
                    state.finish(archived);
                    liveRuns.remove(id);
                    history.invalidate();
                    archiveChecks.remove(id);
                    return live.adopted(archived);
                }
                return live;
            }
        } catch (RuntimeException e) {
            log.warn("读运行状态失败 {}: {}", id, e.getMessage());
        }
        try {
            BatchRun persisted = history.find(id);
            if (persisted != null) {
                return persisted;
            }
        } catch (RuntimeException e) {
            log.warn("读湖表历史失败 {}: {}", id, e.getMessage());
        }
        throw new ApiException(ErrorCode.BATCH_RUN_NOT_FOUND,
                "没有这个运行记录: " + id, Map.of("runId", id));
    }

    private static boolean isTerminal(BatchRunStatus status) {
        return status != null && status.isTerminal();
    }

    /**
     * 是否是「跑过但没成功」的终态：这类记录允许原地重新排队。
     *
     * <p>同一 {@code (job, logical_date, run_kind)} 只允许一条记录，所以调度器的 RETRYABLE
     * 重试与人工作废重跑都只能复用原 run_id（{@link RunStateStore#requeue}），不能另起一条。
     * SUCCEEDED 走幂等命中直接返回；QUEUED/RUNNING 还在被调度器推进，重排会把正在跑的作业
     * 打回队列，所以都不在这里。</p>
     */
    static boolean isRetryableTerminal(BatchRunStatus status) {
        return status == BatchRunStatus.FAILED
                || status == BatchRunStatus.TIMEOUT
                || status == BatchRunStatus.ABORTED;
    }

    private boolean shouldCheckArchive(String id) {
        long now = System.currentTimeMillis();
        long next = archiveChecks.getOrDefault(id, 0L);
        if (now < next) {
            return false;
        }
        if (archiveChecks.size() >= MAX_ARCHIVE_CHECKS) {
            archiveChecks.clear();
        }
        archiveChecks.put(id, now + ARCHIVE_CHECK_INTERVAL_MS);
        return true;
    }

    /** 读日志尾部，够定位失败原因就行，别把整个 spark 日志甩给调用方 */
    public List<String> tail(String id, int lines) {
        BatchRun run = get(id);
        int cappedLimit = Math.clamp(lines, 1, MAX_TAIL_LINES);
        // 优先读共享日志（跨实例可用）；老记录/命令行直跑的作业没写库，再退回本地文件
        List<LogStore.LogLine> shared = logStore.tail(id, cappedLimit);
        if (!shared.isEmpty()) {
            return shared.stream().map(LogStore.LogLine::text).toList();
        }
        Path file = logFile(run);
        if (file == null || !Files.isReadable(file)) {
            // 历史记录可能来自别的机器/已被清理，没日志就返回空，不报错
            return List.of();
        }
        try {
            // 只从文件尾部读一块（最多 256KB），别把整个 spark 日志读进内存
            return LogTailCursor.readTail(file, cappedLimit);
        } catch (IOException e) {
            throw new IllegalStateException("读日志失败", e);
        }
    }

    /**
     * 日志路径可能为空（命令行直接跑的作业，或历史记录来自另一台机器）；
     * 也可能被外部写进状态库，此时必须拒绝：只认 lake.batch.log-dir 下的文件。
     */
    public Path logFile(BatchRun run) {
        String path = run.logFile();
        if (path == null || path.isBlank()) {
            return null;
        }
        try {
            Path base = Paths.get(properties.getBatch().getLogDir()).toAbsolutePath().normalize();
            Path file = Paths.get(path).toAbsolutePath().normalize();
            if (!file.startsWith(base)) {
                log.warn("日志路径不在 log-dir 下，拒绝读取: {}", path);
                return null;
            }
            return file;
        } catch (RuntimeException e) {
            log.warn("非法日志路径: {}", path);
            return null;
        }
    }

    /**
     * 给 {@code quality} / {@code all} 作业追加生效阈值覆盖（{@code --dq-thresholds name=value,...}）。
     * 阈值只存在状态库覆盖表里的项才拼进去；命令模板已带该参数时保持原样。
     */
    String withDqThresholds(
            String command,
            String job) {
        if (dqThresholdService == null
                || !(LakeJobs.QUALITY.equals(job) || LakeJobs.ALL.equals(job))) {
            return command;
        }
        if (tokenize(command).contains(DQ_THRESHOLDS_ARG)) {
            return command;
        }
        Map<String, Double> overrides = dqThresholdService.effectiveOverrides();
        if (overrides.isEmpty()) {
            return command;
        }
        String joined = overrides.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(Collectors.joining(","));
        return command + " " + DQ_THRESHOLDS_ARG + " \"" + joined + "\"";
    }

    /**
     * 页面触发的 ingest / all / readiness / readiness-scan 自动补落地区参数，
     * 避免每张作业卡片都要手填 {@code --ingest-source}。
     * 源目录只在服务配置里写一次；命令模板里已带该参数时保持原样。
     */
    static String withIngestSource(
            String command,
            String job,
            String ingestSource) {
        // readiness 与 readiness-scan 都读落地区：源目录必须与 ingest 看到的是同一个，
        // 否则信号/库存会写到另一个 source 名下，页面按 orders 查永远是 UNKNOWN
        boolean needsSource = LakeJobs.INGEST.equals(job)
                || LakeJobs.ALL.equals(job)
                || LakeJobs.READINESS.equals(job)
                || LakeJobs.READINESS_SCAN.equals(job);
        if (!needsSource || ingestSource == null || ingestSource.isBlank()) {
            return command;
        }
        if (tokenize(command).contains(INGEST_SOURCE_ARG)) {
            return command;
        }
        return command + " " + INGEST_SOURCE_ARG + " \"" + ingestSource.trim() + "\"";
    }

    /** 空白分词，支持单/双引号包住带空格的参数；local 执行器复用它 */
    static List<String> tokenize(String command) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        for (int i = 0; i < command.length(); i++) {
            char ch = command.charAt(i);
            if (quote != 0) {
                if (ch == quote) {
                    quote = 0;
                } else {
                    current.append(ch);
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (Character.isWhitespace(ch)) {
                if (!current.isEmpty()) {
                    tokens.add(current.toString());
                    current.setLength(0);
                }
            } else {
                current.append(ch);
            }
        }
        if (!current.isEmpty()) {
            tokens.add(current.toString());
        }
        if (tokens.isEmpty()) {
            throw new IllegalArgumentException("命令为空: " + command);
        }
        return tokens;
    }

    @PreDestroy
    void shutdown() {
        maintenance.dispose();
    }
}
