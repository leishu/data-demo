package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.model.AuditReportRequest;
import com.demo.lake.server.observability.model.AuditReportView;
import com.demo.lake.server.observability.model.AuditReportView.EventRow;
import com.demo.lake.server.observability.model.AuditReportView.TextAccessRow;
import com.demo.lake.server.observability.store.AuditEventStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 合规报告导出（PRD §3.6 功能 6）：按 UTC 日窗口装配审计事件、哈希链校验结果与原文访问记录，
 * 再渲染成 json / html / xlsx。
 *
 * <p>三项约束：</p>
 * <ul>
 *   <li>**不含 SQL 原文**：原文访问记录只取 {@code audit.text_access} 的元信息（理由 / IP / 脱敏标记），
 *       绝不读原文保险箱；</li>
 *   <li>**不走 {@code /api/audit} 的 {@code audit.read} 路径**：直接读 {@link AuditEventStore} 与
 *       {@link AuditChainService}，导出本身统一记一条 {@code audit.report.export}；</li>
 *   <li>**有界**：窗口上限 366 天，明细按 {@code page-max-days} 分段读取，事件明细与原文访问记录
 *       单章节各最多 5000 行，任一超出即置 {@code truncated=true} 并在响应头标出；哈希链校验
 *       整窗重算，不受该行数上限影响。</li>
 * </ul>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class AuditReportService {

    private static final int MAX_REPORT_DAYS = 366;
    private static final int DEFAULT_DAYS = 7;
    private static final int MAX_ROWS_PER_SECTION = 5000;
    private static final String TEXT_ACCESS_EVENT = "audit.text_access";

    private final AuditEventStore store;
    private final AuditChainService chainService;
    private final AuditService auditService;
    private final LakeProperties properties;
    private final Scheduler blocking;

    public Mono<RenderedReport> export(
            AuditReportRequest request,
            String actor,
            AuditContext context) {
        return Mono.fromCallable(() -> render(request, actor, context)).subscribeOn(blocking);
    }

    private RenderedReport render(
            AuditReportRequest request,
            String actor,
            AuditContext context) {
        AuditReportRequest effective = request == null
                ? new AuditReportRequest(null, null, null, null) : request;
        LocalDate to = effective.to() == null ? LocalDate.now(ZoneOffset.UTC) : effective.to();
        LocalDate from = effective.from() == null ? to.minusDays(DEFAULT_DAYS - 1L) : effective.from();
        if (from.isAfter(to)) {
            throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE,
                    "时间范围不合法：from 晚于 to", Map.of("reason", "from-after-to"));
        }
        if (ChronoUnit.DAYS.between(from, to) + 1 > MAX_REPORT_DAYS) {
            throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE,
                    "合规报告窗口最多 " + MAX_REPORT_DAYS + " 天，请分段导出",
                    Map.of("limitDays", MAX_REPORT_DAYS));
        }
        String format = effective.format() == null || effective.format().isBlank()
                ? AuditReportRequest.FORMAT_JSON
                : effective.format().trim().toLowerCase(Locale.ROOT);
        if (!AuditReportRequest.ALL_FORMATS.contains(format)) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST,
                    "报告格式不合法，可选：" + String.join("/", AuditReportRequest.ALL_FORMATS),
                    Map.of("reason", "invalid-format"));
        }
        List<String> parts;
        try {
            parts = AuditReportWriter.resolvedParts(effective);
        } catch (IllegalArgumentException e) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST,
                    "报告章节不合法，可选：" + String.join("/", AuditReportRequest.ALL_PARTS),
                    Map.of("reason", "invalid-parts"));
        }
        if (parts.isEmpty()) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST,
                    "报告章节不合法，可选：" + String.join("/", AuditReportRequest.ALL_PARTS),
                    Map.of("reason", "invalid-parts"));
        }

        int maxDays = Math.max(1, properties.getAudit().getPageMaxDays());
        boolean includeEvents = parts.contains(AuditReportRequest.PART_EVENTS);
        boolean includeVerify = parts.contains(AuditReportRequest.PART_VERIFY);
        boolean includeTextAccess = parts.contains(AuditReportRequest.PART_TEXT_ACCESS);

        List<EventRow> events = new ArrayList<>();
        boolean eventsTruncated = false;
        if (includeEvents) {
            boolean[] truncated = new boolean[]{false};
            for (AuditEventRow row : queryRange(from, to, null, maxDays, truncated)) {
                events.add(toEventRow(row));
            }
            eventsTruncated = truncated[0];
        }
        AuditChainVerifyView verify = includeVerify ? chainService.verify(from, to) : null;
        List<TextAccessRow> textAccess = new ArrayList<>();
        boolean textAccessTruncated = false;
        if (includeTextAccess) {
            boolean[] truncated = new boolean[]{false};
            for (AuditEventRow row : queryRange(from, to, TEXT_ACCESS_EVENT, maxDays, truncated)) {
                textAccess.add(toTextAccessRow(row));
            }
            textAccessTruncated = truncated[0];
        }
        boolean truncated = eventsTruncated || textAccessTruncated;

        AuditReportView view = new AuditReportView(from, to, includeEvents, includeVerify,
                includeTextAccess, List.copyOf(events), verify, List.copyOf(textAccess), truncated);
        byte[] body = AuditReportWriter.render(view, format);
        String filename = "compliance-report-" + from + "-" + to + "." + AuditReportWriter.extension(format);

        auditService.record("audit.report.export", actor == null ? "anonymous" : actor,
                Map.of("from", from.toString(),
                        "to", to.toString(),
                        "parts", String.join(",", parts),
                        "format", format,
                        "events", String.valueOf(events.size()),
                        "text_access", String.valueOf(textAccess.size()),
                        "truncated", String.valueOf(truncated),
                        "events_truncated", String.valueOf(eventsTruncated),
                        "text_access_truncated", String.valueOf(textAccessTruncated)),
                context);

        return new RenderedReport(body, AuditReportWriter.contentType(format), filename, truncated);
    }

    /** 按 page-max-days 分段读，避免长窗口撞上单页 90 天上限；单章节最多 MAX_ROWS_PER_SECTION 行 */
    private List<AuditEventRow> queryRange(
            LocalDate from,
            LocalDate to,
            String event,
            int maxDays,
            boolean[] truncated) {
        List<AuditEventRow> out = new ArrayList<>();
        LocalDate cursor = from;
        while (!cursor.isAfter(to) && out.size() < MAX_ROWS_PER_SECTION) {
            LocalDate segmentEnd = cursor.plusDays(maxDays - 1L);
            if (segmentEnd.isAfter(to)) {
                segmentEnd = to;
            }
            long fromMs = cursor.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            long toMs = segmentEnd.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            int remaining = MAX_ROWS_PER_SECTION - out.size();
            AuditQueryRequest request = new AuditQueryRequest(null, null, null, event, null, null, null, null);
            List<AuditEventRow> rows = store.query(request, null, fromMs, toMs, remaining + 1);
            boolean hasMore = rows.size() > remaining;
            List<AuditEventRow> kept = hasMore ? rows.subList(0, remaining) : rows;
            out.addAll(kept);
            if (hasMore) {
                truncated[0] = true;
                break;
            }
            cursor = segmentEnd.plusDays(1);
        }
        if (!cursor.isAfter(to) && out.size() >= MAX_ROWS_PER_SECTION) {
            truncated[0] = true;
        }
        return out;
    }

    private static EventRow toEventRow(AuditEventRow row) {
        return new EventRow(
                Instant.ofEpochMilli(row.atMs()).toString(),
                row.event(), row.actor(), row.roles(), row.outcome(),
                row.sqlFp(), row.eventId(), row.clientIp(), row.requestId());
    }

    private static TextAccessRow toTextAccessRow(AuditEventRow row) {
        Map<String, String> fields = AuditEventStore.parseFields(row.fieldsJson());
        return new TextAccessRow(
                Instant.ofEpochMilli(row.atMs()).toString(),
                fields.getOrDefault("event_id", row.eventId()),
                row.actor(),
                fields.get("reason"),
                fields.getOrDefault("client_ip", row.clientIp()),
                fields.get("redacted"),
                fields.get("key_id"));
    }

    public record RenderedReport(
            byte[] body,
            String contentType,
            String filename,
            boolean truncated) {
    }
}
