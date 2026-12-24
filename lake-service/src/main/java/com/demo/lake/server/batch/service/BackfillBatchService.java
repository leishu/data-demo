package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.JobMeta;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.pipeline.PipelineLimits;
import com.demo.lake.server.batch.model.BackfillBatchView;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.JdbcBackfillBatchStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 回填批次（P1）：把「一次回填多天」变成可回看的批次记录，并按 DAG 连带提交前置作业。
 *
 * <p>选中目标作业后，先按 {@code lake.batch.dependencies} 递归展开出完整作业链
 * （如选 quality → ingest、transform、quality），再按「逻辑日为主序、DAG 拓扑序为内序」
 * 逐日逐作业提交。这样同一天前置先于下游入队，靠管道租约 + 入队时刻认领顺序保证执行顺序，
 * 用户不必再手工先建 ingest 批次、再建 transform 批次。</p>
 *
 * <p>批量提交复用现有的 {@link BatchJobService#submit} 路径，保留白名单、幂等、队列与权限语义；
 * 某一天/某一步被拒只记录该行 REJECTED，不阻断其余日期与作业，便于看进度与补跑。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class BackfillBatchService {

    private static final Pattern BATCH_KEY = Pattern.compile("[A-Za-z0-9._:-]{1,128}");
    private static final int MAX_LIST_LIMIT = 50;
    private static final int DEFAULT_LIST_LIMIT = 20;

    private final BatchJobService jobService;
    private final JdbcBackfillBatchStore store;
    private final LakeProperties properties;
    /** 按类型注入（容器里只有一个 Scheduler bean：LakeConfiguration.blockingScheduler） */
    private final Scheduler blocking;

    /** 创建回填批次并按区间逐日、按 DAG 拓扑序逐作业提交；单步拒绝记录在批次明细里。 */
    public BackfillBatchView create(
            String jobRaw,
            LocalDate from,
            LocalDate to,
            String batchKeyRaw,
            String actor,
            AuditContext auditContext) {
        LakeProperties.Batch conf = properties.getBatch();
        if (!conf.isEnabled()) {
            throw new ApiException(ErrorCode.BATCH_DISABLED, "批作业编排已关闭");
        }
        String job = jobRaw == null ? "" : jobRaw.trim();
        if (job.isEmpty() || !conf.getAllowedJobs().contains(job)) {
            throw new ApiException(ErrorCode.BATCH_JOB_UNKNOWN,
                    "不支持的作业: " + jobRaw + "，可选: " + conf.getAllowedJobs(),
                    Map.of("job", String.valueOf(jobRaw), "allowedJobs", conf.getAllowedJobs()));
        }
        JobMeta meta = LakeJobs.visible(conf.getAllowedJobs()).stream()
                .filter(candidate -> candidate.name().equals(job))
                .findFirst()
                .orElse(null);
        if (meta == null) {
            throw new ApiException(ErrorCode.BATCH_JOB_UNKNOWN,
                    "不支持的作业: " + jobRaw, Map.of("job", String.valueOf(jobRaw)));
        }
        if (meta.cliOnly()) {
            throw new ApiException(ErrorCode.BATCH_JOB_UNKNOWN,
                    "该作业只能命令行执行，不支持页面回填批次: " + job, Map.of("job", job));
        }
        if (from == null || to == null) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID, "回填批次必须给 from 与 to",
                    Map.of("field", "from/to"));
        }
        if (from.isAfter(to)) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID, "回填批次 from 不能晚于 to",
                    Map.of("from", from.toString(), "to", to.toString()));
        }
        long span = to.toEpochDay() - from.toEpochDay() + 1;
        if (span > PipelineLimits.MAX_WINDOW_DAYS) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "回填批次跨度最多 " + PipelineLimits.MAX_WINDOW_DAYS + " 天，请分批提交",
                    Map.of("maxDays", PipelineLimits.MAX_WINDOW_DAYS));
        }
        List<String> jobs = expandPipeline(job, conf);
        String batchKey = resolveBatchKey(batchKeyRaw, job, from, to);
        String batchId = "bf-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String createdBy = actor == null || actor.isBlank() ? "batch-service" : actor;
        long createdMs = Instant.now().toEpochMilli();
        int totalDays = (int) span;
        // 先落批次抬头：状态库不可用时在提交任何运行前就 503，不会留下无法回查的孤儿运行。
        try {
            store.insertBatchHeader(batchId, job, from, to, batchKey, createdBy, createdMs, totalDays);
        } catch (DataAccessException e) {
            throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                    "回填状态库不可用，无法创建回填批次", Map.of(), e);
        }
        List<JdbcBackfillBatchStore.DayRow> rows = new ArrayList<>(totalDays * jobs.size());
        List<String> submittedRunIds = new ArrayList<>();
        for (int offset = 0; offset < totalDays; offset++) {
            LocalDate date = from.plusDays(offset);
            // 同一天里按 DAG 序提交；已成功提交的前置进入豁免集，下游才能在同一批次里入队
            Set<String> satisfiedForDate = new HashSet<>();
            for (int step = 0; step < jobs.size(); step++) {
                String stepJob = jobs.get(step);
                JdbcBackfillBatchStore.DayRow dayRow;
                try {
                    BatchRun run = jobService.submit(stepJob, null, date, "backfill",
                            createdBy, auditContext, satisfiedForDate);
                    submittedRunIds.add(run.id());
                    satisfiedForDate.add(stepJob);
                    dayRow = new JdbcBackfillBatchStore.DayRow(
                            date, step, stepJob, run.id(), "SUBMITTED", "已提交");
                } catch (ApiException e) {
                    dayRow = new JdbcBackfillBatchStore.DayRow(
                            date, step, stepJob, null, "REJECTED", e.getMessage());
                } catch (RuntimeException e) {
                    dayRow = new JdbcBackfillBatchStore.DayRow(
                            date, step, stepJob, null, "REJECTED",
                            e.getMessage() == null ? "提交失败" : e.getMessage());
                }
                rows.add(dayRow);
                try {
                    store.insertDay(batchId, dayRow);
                } catch (DataAccessException e) {
                    log.error("回填批次 {} 明细落库失败（已提交运行 runId={}）: {}",
                            batchId, submittedRunIds, e.getMessage());
                    throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                            "回填状态库不可用，批次明细未能完整记录",
                            Map.of("batchId", batchId, "submittedRunIds", submittedRunIds), e);
                }
            }
        }
        log.info("回填批次已创建 {} job={} 作业链={} {}..{} days={}", batchId, job, jobs, from, to, totalDays);
        return build(new JdbcBackfillBatchStore.Header(
                batchId, job, from, to, batchKey, createdBy, createdMs, totalDays), submittedDays(rows));
    }

    /**
     * 按 {@code lake.batch.dependencies} 递归展开目标作业的前置依赖，返回拓扑序作业链（前置在前、目标在后）。
     * 依赖里的环直接拒绝；不在可见白名单里的依赖跳过并记日志，避免把非法作业送进提交路径。
     */
    public List<String> expandPipeline(String target, LakeProperties.Batch conf) {
        Set<String> visible = LakeJobs.visible(conf.getAllowedJobs()).stream()
                .map(JobMeta::name)
                .collect(Collectors.toSet());
        LinkedHashSet<String> order = new LinkedHashSet<>();
        expandDfs(target, conf.getDependencies(), visible, new HashSet<>(), order);
        return List.copyOf(order);
    }

    private static void expandDfs(
            String job,
            Map<String, String> dependencies,
            Set<String> visible,
            Set<String> visiting,
            LinkedHashSet<String> order) {
        if (order.contains(job)) {
            return;
        }
        if (!visiting.add(job)) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "回填依赖配置存在环: " + job, Map.of("job", job));
        }
        String upstream = dependencies.get(job);
        if (upstream != null && !upstream.isBlank()) {
            for (String dep : upstream.split(",")) {
                String depJob = dep.trim();
                if (depJob.isEmpty()) {
                    continue;
                }
                if (!visible.contains(depJob)) {
                    log.warn("回填依赖 {} 不在可见作业白名单内，跳过", depJob);
                    continue;
                }
                expandDfs(depJob, dependencies, visible, visiting, order);
            }
        }
        visiting.remove(job);
        order.add(job);
    }

    public BackfillBatchView.ListView list(Integer limitRaw) {
        int limit = limitRaw == null
                ? DEFAULT_LIST_LIMIT : Math.max(1, Math.min(MAX_LIST_LIMIT, limitRaw));
        List<String> warnings = new ArrayList<>();
        try {
            List<BackfillBatchView> batches = new ArrayList<>();
            for (JdbcBackfillBatchStore.Header header : store.recent(limit)) {
                batches.add(viewOf(header));
            }
            return new BackfillBatchView.ListView(List.copyOf(batches), List.of());
        } catch (DataAccessException e) {
            warnings.add("回填批次存储不可用：" + e.getMessage());
            return new BackfillBatchView.ListView(List.of(), List.copyOf(warnings));
        }
    }

    /** 回填批次列表 SSE：首帧立即推当前列表，之后每 2s 跟随一次，内容不变不推。 */
    public Flux<BackfillBatchView.ListView> streamList(int limit) {
        return Flux.defer(() -> Flux.concat(
                        Mono.fromCallable(() -> list(limit)).subscribeOn(blocking),
                        Flux.interval(Duration.ofSeconds(2))
                                .concatMap(tick -> Mono.fromCallable(() -> list(limit)).subscribeOn(blocking)))
                .distinctUntilChanged(BackfillBatchService::version));
    }

    /** 用 SHA-256 做列表版本号，避免 hashCode 碰撞让 SSE 漏推更新。 */
    public static String version(BackfillBatchView.ListView view) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(view.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 不可用，无法计算回填批次列表版本号", e);
        }
    }

    private BackfillBatchView viewOf(JdbcBackfillBatchStore.Header header) {
        return build(header, store.days(header.batchId()));
    }

    /** 创建批次时直接按提交结果算一次进度；读取列表时由 store.days() 回查 run 状态。 */
    private static List<BackfillBatchView.DayView> submittedDays(
            List<JdbcBackfillBatchStore.DayRow> submittedRows) {
        List<BackfillBatchView.DayView> days = new ArrayList<>(submittedRows.size());
        for (JdbcBackfillBatchStore.DayRow row : submittedRows) {
            days.add(new BackfillBatchView.DayView(
                    row.logicalDate(), row.step(), row.job(), row.runId(), row.submitStatus(),
                    null, null, null, row.message()));
        }
        return days;
    }

    private static BackfillBatchView build(
            JdbcBackfillBatchStore.Header header,
            List<BackfillBatchView.DayView> days) {
        int succeeded = 0;
        int failed = 0;
        int running = 0;
        int queued = 0;
        int rejected = 0;
        LinkedHashSet<String> jobs = new LinkedHashSet<>();
        for (BackfillBatchView.DayView day : days) {
            if (day.job() != null && !day.job().isBlank()) {
                jobs.add(day.job());
            }
            if ("REJECTED".equals(day.submitStatus())) {
                rejected++;
                continue;
            }
            String status = day.runStatus();
            if (status == null) {
                // 刚提交还没回查运行态，或状态库暂缺该运行：交给 pending 计数
                continue;
            }
            switch (status) {
                case "SUCCEEDED" -> succeeded++;
                case "FAILED", "TIMEOUT", "ABORTED" -> failed++;
                case "RUNNING" -> running++;
                case "QUEUED" -> queued++;
                default -> {
                    // 未知状态归待跑
                }
            }
        }
        if (jobs.isEmpty()) {
            jobs.add(header.job());
        }
        int pending = Math.max(0, days.size() - succeeded - failed - running - queued - rejected);
        BackfillBatchView.CountsView counts = new BackfillBatchView.CountsView(
                days.size(), succeeded, failed, running, queued, pending, rejected);
        return new BackfillBatchView(
                header.batchId(), header.job(), header.from(), header.to(), header.batchKey(),
                header.createdBy(), header.createdMs(), header.totalDays(), List.copyOf(jobs), counts, days);
    }

    private String resolveBatchKey(
            String batchKeyRaw,
            String job,
            LocalDate from,
            LocalDate to) {
        if (batchKeyRaw == null || batchKeyRaw.isBlank()) {
            return "bf-" + job + "-" + from + "-" + to;
        }
        String batchKey = batchKeyRaw.trim();
        if (!BATCH_KEY.matcher(batchKey).matches()) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "批次键只能是字母数字与 . _ : -，最长 128 字符",
                    Map.of("maxLength", 128));
        }
        return batchKey;
    }
}
