package com.demo.lake.server.batch.service;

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
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.observability.service.LakeMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
    private static final String INGEST_SOURCE_ARG = "--ingest-source";

    private final LakeProperties properties;
    private final BatchHistoryService history;
    private final RunStateStore state;
    private final LogStore logStore;
    private final BatchIdentity identity;
    private final RunningRunRegistry liveRuns;
    private final AuditService auditService;
    private final AuditTextStore auditTextStore;
    private final LakeMetrics metrics;
    private final Scheduler blocking;
    private final Disposable.Composite maintenance = Disposables.composite();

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

    @PostConstruct
    void startMaintenance() {
        LakeProperties.Batch.State conf = properties.getBatch().getState();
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

    /** 失联的 RUNNING：能从湖表拿到终态就采纳，否则落「实例失联」终态；顺带重算并发计数、清理过期日志行 */
    private void reconcile() {
        auditTextStore.purge(Instant.now());
        int removed = logStore.purge(Instant.now().minus(
                Math.max(1, properties.getBatch().getState().getLogRetentionDays()), java.time.temporal.ChronoUnit.DAYS));
        if (removed > 0) {
            log.debug("清理过期作业日志 {} 行", removed);
        }
        // 兜底：旧版本只落终态没减计数时会留下泄漏，按真实 RUNNING 数重算（与认领/终态共用行锁）
        state.syncRunningCounter();
        Instant cutoff = Instant.now().minusSeconds(Math.max(30, properties.getBatch().getState().getStaleAfterSeconds()));
        for (BatchRun stale : state.staleRunning(cutoff)) {
            BatchRun archived = history.find(stale.id());
            if (isArchivedTerminal(archived)) {
                state.finish(archived);
                log.info("对账：{} 采纳湖表终态 {}", stale.id(), archived.status());
            } else {
                state.markLost(stale.id(), "运行实例失联（心跳超时），请查看作业日志", Instant.now());
                log.warn("对账：{} 没有可用终态，标记实例失联", stale.id());
            }
        }
        // K8s watch 随进程消失、停机被记成 ABORTED 的作业：湖表终态写入后仍有机会被采纳。
        // 窗口 + 每轮条数都设上限，避免积压时每分钟对 Trino 发大量 find。
        Instant recoverableSince = Instant.now().minus(
                Math.max(1, properties.getBatch().getState().getRecoverableWindowMinutes()),
                java.time.temporal.ChronoUnit.MINUTES);
        int recoverableBatch = Math.max(1, properties.getBatch().getState().getRecoverableBatch());
        for (BatchRun recoverable : state.recoverableTerminals(recoverableSince, recoverableBatch)) {
            BatchRun archived = history.find(recoverable.id());
            if (isArchivedTerminal(archived)) {
                state.adoptTerminal(archived);
                archiveChecks.remove(recoverable.id());
                log.info("对账：{} 用湖表终态 {} 覆盖服务侧终态 {}", recoverable.id(), archived.status(),
                        recoverable.status());
            }
        }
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
     * 提交作业：校验白名单后先落 QUEUED。带 Idempotency-Key 的重复请求直接返回原记录，
     * 不会重复起作业。
     */
    public BatchRun submit(String job, String idempotencyKey) {
        LakeProperties.Batch conf = properties.getBatch();
        if (!conf.isEnabled()) {
            throw new ApiException(ErrorCode.BATCH_DISABLED, "批作业编排已关闭");
        }
        if (job == null || !conf.getAllowedJobs().contains(job)) {
            throw new ApiException(ErrorCode.BATCH_JOB_UNKNOWN,
                    "不支持的作业: " + job + "，可选: " + conf.getAllowedJobs(),
                    Map.of("job", String.valueOf(job), "allowedJobs", conf.getAllowedJobs()));
        }
        String key = idempotencyKey == null || idempotencyKey.isBlank() ? null : idempotencyKey.trim();
        if (key != null && (key.length() > MAX_IDEMPOTENCY_KEY || !IDEMPOTENCY_KEY.matcher(key).matches())) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "Idempotency-Key 只能是字母数字与 . _ : -，最长 128 字符",
                    Map.of("maxLength", MAX_IDEMPOTENCY_KEY));
        }
        if (key != null) {
            BatchRun existing;
            try {
                existing = state.findByIdempotencyKey(key).orElse(null);
            } catch (RuntimeException e) {
                // 提交快路径也必须和 submitQueued 一样映射成 503，不能漏成通用 500
                log.error("查幂等键失败 {}", key, e);
                throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                        "运行状态库不可用，无法提交作业", Map.of(), e);
            }
            if (existing != null) {
                log.info("幂等命中 {} -> {}", key, existing.id());
                return existing;
            }
        }

        String command = withIngestSource(
                conf.getCommandTemplate().replace("{job}", job),
                job,
                conf.getIngestSource());
        String id = RunIds.generate();
        Path logFile = Paths.get(conf.getLogDir()).toAbsolutePath().resolve(id + ".log");
        try {
            Files.createDirectories(logFile.getParent());
        } catch (IOException e) {
            // 5xx 对外只给 SYS_UNEXPECTED，内部路径只进日志
            throw new IllegalStateException("无法创建日志目录: " + logFile.getParent(), e);
        }

        int maxQueued = Math.max(1, conf.getMaxQueuedJobs());
        BatchRun run = new BatchRun(id, job, command, BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, logFile.toString(), "已排队，等待调度");
        // 幂等查键 + 队列深度检查 + 插入在存储层的一次提交锁里完成，多实例并发刷接口也不会越过上限
        String winner;
        try {
            winner = state.submitQueued(run, identity.id(), key, maxQueued);
        } catch (RuntimeException e) {
            log.error("运行态写入失败，拒绝提交作业 {}", job, e);
            throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                        "运行状态库不可用，无法提交作业", Map.of(), e);
        }
        if (winner == null) {
            metrics.batchQueueRejected(job);
            auditService.record("batch.queue.rejected", "batch-service",
                    java.util.Map.of("job", job, "limit", maxQueued));
            log.warn("排队作业已达上限 {}，拒绝提交 {}", maxQueued, job);
            throw new ApiException(ErrorCode.BATCH_QUEUE_FULL,
                    "排队中的作业已达上限 " + maxQueued + "，请等队列消化后再提交",
                    Map.of("limit", maxQueued));
        }
        if (!run.id().equals(winner)) {
            log.info("幂等命中 {} -> {}", key, winner);
            BatchRun existing;
            try {
                existing = state.find(winner).orElse(null);
            } catch (RuntimeException e) {
                log.error("查幂等命中的运行记录失败 {}", winner, e);
                throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                        "运行状态库不可用，无法提交作业", Map.of(), e);
            }
            if (existing == null) {
                throw new IllegalStateException("幂等键指向的运行记录不存在: " + winner);
            }
            return existing;
        }
        metrics.batchSubmitted(job);
        auditService.record("batch.submit", "batch-service", java.util.Map.of(
                "run_id", id, "job", job, "idempotent", String.valueOf(key != null)));
        log.info("批作业已排队 {} -> {}", job, id);
        return run;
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
        int cappedLimit = Math.clamp(limit, 1, 100);
        Map<String, BatchRun> merged = new LinkedHashMap<>();
        try {
            state.recent(cappedLimit).forEach(run -> merged.put(run.id(), run));
        } catch (RuntimeException e) {
            log.warn("读运行状态失败（只显示湖表历史）: {}", e.getMessage());
        }

        BatchHistoryService.Result persisted = history.recent(cappedLimit);
        for (BatchRun run : persisted.runs()) {
            BatchRun current = merged.get(run.id());
            if (current == null || (isTerminal(run.status()) && !isTerminal(current.status()))) {
                merged.put(run.id(), run);
            }
        }

        List<BatchRun> ordered = merged.values().stream()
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
                if (isArchivedTerminal(archived)) {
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
     * 页面触发的 ingest / all 自动补落地区参数，避免每张作业卡片都要手填 {@code --ingest-source}。
     * 源目录只在服务配置里写一次；命令模板里已带该参数时保持原样。
     */
    static String withIngestSource(
            String command,
            String job,
            String ingestSource) {
        boolean needsSource = LakeJobs.INGEST.equals(job) || LakeJobs.ALL.equals(job);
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
