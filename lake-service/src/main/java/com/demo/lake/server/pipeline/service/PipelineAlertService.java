package com.demo.lake.server.pipeline.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.service.ReadinessService;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.pipeline.model.PipelineAlertListView;
import com.demo.lake.server.pipeline.model.PipelineAlertView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanReminderView;
import com.demo.lake.server.pipeline.model.PipelineStatus;
import com.demo.lake.server.pipeline.store.JdbcPipelineAlertStore;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * SLA 超时 / 缺数 / 作业失败告警（P1）：后台周期评估 → 事件化归并 → 责任人路由 → 通知。
 *
 * <p>告警事实源仍是监控日历本身（{@link PipelineCalendarService} + 状态库运行计数），
 * 不新增第二套口径：每日的 overdue、整体 MISSING/PARTIAL、失败运行、DQ ERROR 与
 * scanReminders 在这里转成告警事件，写状态库 {@code lake_batch.pipeline_alerts}。</p>
 *
 * <p>评估是只读监控的旁路：评估失败只写 warning / 日志，不影响监控接口；事实恢复后
 * 对应告警自动置 {@code RESOLVED}，已确认（ACKED）也一样。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PipelineAlertService {

    private static final String DEFAULT_OWNER = "data-ops";
    private static final int MAX_LIST_LIMIT = 200;
    private static final int DEFAULT_LIST_LIMIT = 50;
    /** 评估周期：<=0 按 300 秒兜底；正数下限 30 秒。 */
    private static final int DEFAULT_EVALUATION_SECONDS = 300;
    private static final int MIN_EVALUATION_SECONDS = 30;

    private final PipelineCalendarService calendarService;
    private final JdbcPipelineAlertStore alertStore;
    private final PipelineAlertNotificationService notificationService;
    private final LakeProperties properties;
    private final PlatformConfig platformConfig;
    private final Scheduler blocking;

    private volatile Disposable evaluationLoop;
    private volatile String lastEvaluateError;
    private volatile Instant lastEvaluatedAt;

    @PostConstruct
    void startEvaluation() {
        LakeProperties.Pipeline conf = properties.getPipeline();
        if (!conf.isAlertEnabled()) {
            log.info("管道告警后台评估已关闭（lake.pipeline.alert-enabled=false）");
            return;
        }
        long intervalSeconds = effectiveEvaluationSeconds(conf.getAlertEvaluationSeconds());
        evaluationLoop = Flux.interval(Duration.ofSeconds(5), Duration.ofSeconds(intervalSeconds))
                .onBackpressureLatest()
                .concatMap(tick -> Mono.fromCallable(() -> {
                    evaluateQuietly();
                    return true;
                }).subscribeOn(blocking), 1)
                .subscribe(ignored -> { }, error -> log.error("管道告警评估定时器异常退出", error));
    }

    @PreDestroy
    void stopEvaluation() {
        Disposable loop = evaluationLoop;
        if (loop != null && !loop.isDisposed()) {
            loop.dispose();
        }
    }

    /** 定时评估：失败只记日志与 lastEvaluateError，下一次周期继续尝试；成功路径在 evaluate() 内自行清空错误。 */
    void evaluateQuietly() {
        try {
            evaluate();
        } catch (RuntimeException e) {
            lastEvaluateError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            log.warn("管道告警评估失败（不影响监控接口）: {}", e.getMessage());
        }
    }

    /** 立即评估一次并返回最新列表；供手动接口与测试调用。 */
    public PipelineAlertListView evaluateAndList(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String status,
            Integer limit) {
        EvaluateOutcome outcome = evaluate();
        return list(fromRaw, toRaw, sourceRaw, status, limit, outcome.warnings());
    }

    /** 评估窗口 = 最近 alertWindowDays 天（展示时区今天为右端），写事件并对新事件发通知。 */
    public EvaluateOutcome evaluate() {
        LakeProperties.Pipeline conf = properties.getPipeline();
        LocalDate to = LocalDate.now(ZoneId.of(platformConfig.displayZone().getId()));
        int windowDays = Math.max(1, conf.getAlertWindowDays());
        LocalDate from = to.minusDays(windowDays - 1L);
        List<String> warnings = new ArrayList<>();
        if (!conf.isAlertEnabled()) {
            warnings.add("告警评估已关闭（lake.pipeline.alert-enabled=false）");
            return new EvaluateOutcome(0, 0, 0, warnings);
        }
        PipelineCalendarView view;
        try {
            view = calendarService.calendarFresh(from, to, null, "BIZ_DATE", "MATRIX", List.of("BATCH"));
        } catch (ApiException e) {
            warnings.add("日历查询失败，本次未评估告警：" + e.getMessage());
            lastEvaluateError = e.getMessage();
            return new EvaluateOutcome(0, 0, 0, warnings);
        }
        if (!view.warnings().isEmpty()) {
            // 监控部分降级时（某层/RUN/DQ 没读到）候选集天然不完整，不能把“这次没读到”当成
            // “事实恢复”去 RESOLVED 已有告警；整次跳过归并，等下一次完整查询再评估。
            for (PipelineCalendarView.WarningView warning : view.warnings()) {
                warnings.add(warning.layer() + " " + warning.code() + "：" + warning.message());
            }
            String message = "监控部分层未读到，本次跳过告警归并（不消解已有告警）";
            warnings.add(message);
            lastEvaluateError = message;
            return new EvaluateOutcome(0, 0, 0, warnings);
        }
        long nowMs = Instant.now().toEpochMilli();
        List<AlertCandidate> candidates = candidatesOf(view.source(), view);
        try {
            JdbcPipelineAlertStore.MergeResult merged = alertStore.mergeEvaluation(
                    candidates.stream().map(AlertCandidate::toDraft).toList(),
                    view.source(), view.from(), view.to(), nowMs);
            for (PipelineAlertView created : merged.createdAlerts()) {
                PipelineAlertNotificationService.NotifyOutcome notifyOutcome =
                        notificationService.notify(created);
                alertStore.recordNotify(created.id(), nowMs, notifyOutcome.status(), notifyOutcome.error());
            }
            lastEvaluatedAt = Instant.ofEpochMilli(nowMs);
            lastEvaluateError = null;
            return new EvaluateOutcome(merged.created(), merged.updated(), merged.resolved(), warnings);
        } catch (DataAccessException e) {
            lastEvaluateError = e.getMessage();
            warnings.add("告警存储不可用，本次评估未落库：" + e.getMessage());
            return new EvaluateOutcome(0, 0, 0, warnings);
        }
    }

    /** 读取告警历史（只读，不触发评估）。 */
    public PipelineAlertListView list(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String status,
            Integer limit) {
        return list(fromRaw, toRaw, sourceRaw, status, limit, List.of());
    }

    private PipelineAlertListView list(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String status,
            Integer limit,
            List<String> baseWarnings) {
        LakeProperties.Pipeline conf = properties.getPipeline();
        LocalDate to = toRaw == null
                ? LocalDate.now(ZoneId.of(platformConfig.displayZone().getId()))
                : toRaw;
        LocalDate from = fromRaw == null ? to.minusDays(Math.max(1, conf.getAlertWindowDays()) - 1L) : fromRaw;
        if (from.isAfter(to)) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "from 不能晚于 to", Map.of());
        }
        String source = resolveSource(sourceRaw);
        List<String> warnings = new ArrayList<>(baseWarnings);
        if (lastEvaluateError != null && warnings.isEmpty()) {
            warnings.add("最近一次后台评估失败：" + lastEvaluateError);
        }
        List<PipelineAlertView> allRows;
        try {
            allRows = alertStore.findInWindow(source, from, to);
        } catch (DataAccessException e) {
            warnings.add("告警存储不可用：" + e.getMessage());
            allRows = List.of();
        }
        PipelineAlertListView.AlertCountsView counts = countsOf(allRows);
        int cappedLimit = limit == null
                ? DEFAULT_LIST_LIMIT : Math.max(1, Math.min(MAX_LIST_LIMIT, limit));
        String normalizedStatus = status == null || status.isBlank()
                ? null : status.trim().toUpperCase(java.util.Locale.ROOT);
        List<PipelineAlertView> filtered = allRows.stream()
                .filter(row -> normalizedStatus == null || normalizedStatus.equals(row.status()))
                .limit(cappedLimit)
                .toList();
        return new PipelineAlertListView(
                source,
                from,
                to,
                Instant.now().toString(),
                conf.isAlertEnabled(),
                effectiveEvaluationSeconds(conf.getAlertEvaluationSeconds()),
                List.copyOf(warnings),
                counts,
                filtered);
    }

    private static PipelineAlertListView.AlertCountsView countsOf(List<PipelineAlertView> rows) {
        int open = 0;
        int acked = 0;
        int resolved = 0;
        int critical = 0;
        int warning = 0;
        for (PipelineAlertView row : rows) {
            switch (row.status()) {
                case PipelineAlertView.STATUS_OPEN -> open++;
                case PipelineAlertView.STATUS_ACKED -> acked++;
                case PipelineAlertView.STATUS_RESOLVED -> resolved++;
                default -> {
                    // 未知状态按未确认计入总数，不让计数缺项
                    open++;
                }
            }
            if (PipelineAlertView.SEVERITY_CRITICAL.equals(row.severity())) {
                critical++;
            } else {
                warning++;
            }
        }
        return new PipelineAlertListView.AlertCountsView(
                rows.size(), open, acked, resolved, critical, warning);
    }

    /** 确认一条告警：仅 OPEN → ACKED，幂等（已确认/已消解原样返回）。 */
    public PipelineAlertView ack(
            String id,
            String actor) {
        PipelineAlertView current;
        try {
            current = alertStore.findById(id).orElseThrow(() -> new ApiException(
                    ErrorCode.BATCH_RUN_NOT_FOUND, "没有这个告警事件", Map.of("alertId", id)));
            if (!PipelineAlertView.STATUS_OPEN.equals(current.status())) {
                return current;
            }
            alertStore.ack(id, actor == null || actor.isBlank() ? "unknown" : actor,
                    Instant.now().toEpochMilli());
            return alertStore.findById(id).orElse(current);
        } catch (DataAccessException e) {
            throw new ApiException(ErrorCode.BATCH_STATE_DB_UNAVAILABLE,
                    "告警存储不可用，无法确认告警", Map.of(), e);
        }
    }

    private List<AlertCandidate> candidatesOf(
            String source,
            PipelineCalendarView view) {
        List<AlertCandidate> candidates = new ArrayList<>();
        for (DayView day : view.days()) {
            if (day.future()) {
                continue;
            }
            List<PipelineStatus> statuses = day.cells().stream().map(CellView::status).toList();
            PipelineStatus overall = PipelineStatus.overall(statuses);
            if (day.overdue()) {
                candidates.add(new AlertCandidate(
                        source,
                        PipelineAlertView.TYPE_OVERDUE,
                        PipelineAlertView.SEVERITY_CRITICAL,
                        day.date(),
                        "LANDING",
                        "应到未到：" + view.source() + " " + day.date() + " 过了到达期限仍未就绪",
                        "到达期限按 D+1 " + properties.getPipeline().getArrivalDeadlineHour() + ":00 UTC",
                        ownerOf(PipelineAlertView.TYPE_OVERDUE)));
            }
            if (overall == PipelineStatus.MISSING || overall == PipelineStatus.PARTIAL) {
                String worstLayers = worstLayers(day, overall);
                String type = overall == PipelineStatus.MISSING
                        ? PipelineAlertView.TYPE_LAYER_MISSING
                        : PipelineAlertView.TYPE_LAYER_PARTIAL;
                String label = overall == PipelineStatus.MISSING ? "断链" : "有残差";
                candidates.add(new AlertCandidate(
                        source,
                        type,
                        overall == PipelineStatus.MISSING
                                ? PipelineAlertView.SEVERITY_CRITICAL
                                : PipelineAlertView.SEVERITY_WARNING,
                        day.date(),
                        worstLayers,
                        view.source() + " " + day.date() + " " + worstLayers + " " + label,
                        "四层状态：" + cellSummary(day),
                        ownerOf(type)));
            }
            if (day.run() != null && day.run().failed()) {
                candidates.add(new AlertCandidate(
                        source,
                        PipelineAlertView.TYPE_JOB_FAILED,
                        PipelineAlertView.SEVERITY_CRITICAL,
                        day.date(),
                        null,
                        view.source() + " " + day.date() + " 有失败运行（共 "
                                + day.run().count() + " 次，最后状态 " + day.run().lastStatus() + "）",
                        "运行记录按 logical_date 归集，运行失败不直接改写数据层状态",
                        ownerOf(PipelineAlertView.TYPE_JOB_FAILED)));
            }
            if (day.dq() != null && "ERROR".equals(day.dq().status())) {
                candidates.add(new AlertCandidate(
                        source,
                        PipelineAlertView.TYPE_DQ_FAILED,
                        PipelineAlertView.SEVERITY_CRITICAL,
                        day.date(),
                        null,
                        view.source() + " " + day.date() + " 质量检查 ERROR："
                                + day.dq().failed() + "/" + day.dq().checks() + " 项失败",
                        "逐日 DQ 信号；全表口径不并入任何一天",
                        ownerOf(PipelineAlertView.TYPE_DQ_FAILED)));
            }
        }
        for (ScanReminderView reminder : view.scanReminders()) {
            candidates.add(new AlertCandidate(
                    source,
                    PipelineAlertView.TYPE_SCAN_REMINDER,
                    PipelineAlertView.SEVERITY_WARNING,
                    reminder.date(),
                    "LANDING",
                    view.source() + " " + reminder.date() + " 有新数据但缺少 readiness-scan 库存："
                            + reminder.evidence(),
                    reminder.message(),
                    ownerOf(PipelineAlertView.TYPE_SCAN_REMINDER)));
        }
        return candidates;
    }

    private static String worstLayers(
            DayView day,
            PipelineStatus overall) {
        List<String> layers = day.cells().stream()
                .filter(cell -> cell.status() == overall)
                .map(cell -> cell.layer().name())
                .toList();
        if (layers.isEmpty()) {
            return overall.name();
        }
        return String.join("/", layers);
    }

    private static String cellSummary(DayView day) {
        StringBuilder builder = new StringBuilder();
        for (CellView cell : day.cells()) {
            if (!builder.isEmpty()) {
                builder.append(", ");
            }
            builder.append(cell.layer()).append('=').append(cell.status());
        }
        return builder.toString();
    }

    private String ownerOf(String alertType) {
        Map<String, String> owners = properties.getPipeline().getAlertOwners();
        if (owners == null || owners.isEmpty()) {
            return DEFAULT_OWNER;
        }
        String owner = owners.get(alertType);
        if (owner == null || owner.isBlank()) {
            owner = owners.get("default");
        }
        return owner == null || owner.isBlank() ? DEFAULT_OWNER : owner.trim();
    }

    private String resolveSource(String sourceRaw) {
        if (sourceRaw != null && !sourceRaw.isBlank()) {
            return sourceRaw.trim();
        }
        String configured = ReadinessService.defaultSourceName(properties);
        return configured == null || configured.isBlank() ? "orders" : configured;
    }

    /** 评估结果（供接口 warning 与日志使用）。 */
    public record EvaluateOutcome(
            int created,
            int updated,
            int resolved,
            List<String> warnings) {
    }

    private record AlertCandidate(
            String source,
            String type,
            String severity,
            LocalDate logicalDate,
            String layer,
            String message,
            String detail,
            String owner) {

        String fingerprint() {
            return source + "|" + type + "|" + logicalDate + "|" + (layer == null ? "-" : layer);
        }

        JdbcPipelineAlertStore.AlertDraft toDraft() {
            return new JdbcPipelineAlertStore.AlertDraft(
                    fingerprint(), type, severity, source, logicalDate, layer, owner, message, detail);
        }
    }

    static int effectiveEvaluationSeconds(int configured) {
        if (configured <= 0) {
            return DEFAULT_EVALUATION_SECONDS;
        }
        return Math.max(MIN_EVALUATION_SECONDS, configured);
    }

    /** 测试/观测用：最近一次评估时刻与告警存储可用性。 */
    Instant lastEvaluatedAt() {
        return lastEvaluatedAt;
    }

}
