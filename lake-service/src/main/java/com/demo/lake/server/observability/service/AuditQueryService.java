package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditCursor;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditPageView;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 审计列表查询（G04_DESIGN §3.8.4）：解析过滤 / 游标 / 时间范围，校验上限，库不可用时退回内存缓冲。
 *
 * <ul>
 *   <li>{@code limit} 默认 100、上限 500；</li>
 *   <li>{@code cursor} 是 {@code at_ms:event_id} 的 base64，客户端不解释；</li>
 *   <li>{@code from} / {@code to} 是 UTC 日标签（{@link LocalDate}），单页跨度上限默认 90 天，
 *       超出返回 {@code AUDIT_RANGE_TOO_WIDE}；</li>
 *   <li>查审计也要被审计：每次查询记一条 {@code audit.read}（actor / 过滤条件指纹 / 返回条数），
 *       同样入库、同样进链。</li>
 * </ul>
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AuditQueryService {

    private static final int DEFAULT_LIMIT = 100;
    private static final int MAX_LIMIT = 500;

    private final AuditEventStore store;
    private final AuditBuffer buffer;
    private final AuditService auditService;
    private final LakeProperties properties;

    public AuditPageView page(
            AuditQueryRequest request,
            String actor,
            AuditContext context) {
        AuditQueryRequest effective = request == null
                ? new AuditQueryRequest(null, null, null, null, null, null, null, null) : request;
        int limit = resolveLimit(effective.limit());
        Long fromMs = null;
        Long toMs = null;
        int maxDays = Math.max(1, properties.getAudit().getPageMaxDays());
        LocalDate from = effective.from();
        LocalDate to = effective.to();
        // 只给一端时补成有界窗口：from 缺省为 to-(maxDays-1)，to 缺省为今天（UTC）；
        // 否则只传 from 或只传 to 就是无界时间窗，能绕过 90 天上限。
        LocalDate effectiveFrom = from != null
                ? from : (to != null ? to.minusDays(maxDays - 1L) : null);
        LocalDate effectiveTo = to != null
                ? to : (from != null ? LocalDate.now(ZoneOffset.UTC) : null);
        if (effectiveFrom != null && effectiveTo != null && effectiveFrom.isAfter(effectiveTo)) {
            throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE,
                    "时间范围不合法：from 晚于 to",
                    Map.of("reason", "from-after-to"));
        }
        if (effectiveFrom != null && effectiveTo != null) {
            long days = ChronoUnit.DAYS.between(effectiveFrom, effectiveTo) + 1;
            if (days > maxDays) {
                throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE,
                        "单页时间范围最多 " + maxDays + " 天，请分段查询",
                        Map.of("days", days, "limitDays", maxDays));
            }
        }
        if (effectiveFrom != null) {
            fromMs = effectiveFrom.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        }
        if (effectiveTo != null) {
            toMs = effectiveTo.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        }
        AuditCursor cursor = AuditCursor.decode(effective.cursor());

        AuditPageView page;
        try {
            List<AuditEventRow> rows = store.query(effective, cursor, fromMs, toMs, limit + 1);
            boolean hasMore = rows.size() > limit;
            List<AuditEventRow> kept = hasMore ? rows.subList(0, limit) : rows;
            List<AuditEvent> items = kept.stream().map(AuditQueryService::toEvent).toList();
            String nextCursor = hasMore && !kept.isEmpty()
                    ? new AuditCursor(kept.getLast().atMs(), kept.getLast().eventId()).encode()
                    : null;
            page = new AuditPageView(items, nextCursor, AuditPageView.SOURCE_DB, false);
        } catch (DataAccessException e) {
            log.warn("审计列表读库失败，降级到内存缓冲: {}", e.getMessage());
            page = fallback(effective, cursor, limit, fromMs, toMs);
        }

        recordRead(effective, page, actor, context);
        return page;
    }

    private static int resolveLimit(Integer requested) {
        if (requested == null || requested <= 0) {
            return DEFAULT_LIMIT;
        }
        return Math.min(requested, MAX_LIMIT);
    }

    /** 降级：只查本实例内存缓冲（最近 200 条），过滤条件在内存里做 */
    private AuditPageView fallback(
            AuditQueryRequest request,
            AuditCursor cursor,
            int limit,
            Long fromMs,
            Long toMs) {
        List<AuditEvent> filtered = new ArrayList<>();
        for (AuditEvent event : buffer.recent(200)) {
            if (!matches(event, request, fromMs, toMs)) {
                continue;
            }
            filtered.add(event);
        }
        // 与库查询保持同一排序：at_ms DESC, event_id DESC；再按同一游标做 keyset 截断
        filtered.sort((left, right) -> {
            int byTime = Long.compare(lastEventAtMs(right), lastEventAtMs(left));
            return byTime != 0 ? byTime : lastEventId(right).compareTo(lastEventId(left));
        });
        if (cursor != null) {
            filtered.removeIf(event -> isNotAfterCursor(event, cursor));
        }
        boolean hasMore = filtered.size() > limit;
        List<AuditEvent> kept = hasMore ? filtered.subList(0, limit) : filtered;
        String nextCursor = hasMore && !kept.isEmpty()
                ? new AuditCursor(lastEventAtMs(kept.getLast()), lastEventId(kept.getLast())).encode()
                : null;
        return new AuditPageView(List.copyOf(kept), nextCursor, AuditPageView.SOURCE_BUFFER, true);
    }

    private static boolean isNotAfterCursor(AuditEvent event, AuditCursor cursor) {
        long atMs = lastEventAtMs(event);
        if (atMs != cursor.atMs()) {
            return atMs > cursor.atMs();
        }
        return lastEventId(event).compareTo(cursor.eventId()) >= 0;
    }

    private static long lastEventAtMs(AuditEvent event) {
        return event.at() == null ? 0 : event.at().toEpochMilli();
    }

    private static String lastEventId(AuditEvent event) {
        return event.fields() == null ? "" : event.fields().getOrDefault("event_id", "");
    }

    private static boolean matches(
            AuditEvent event,
            AuditQueryRequest request,
            Long fromMs,
            Long toMs) {
        if (request.actor() != null && !request.actor().isBlank() && !request.actor().trim().equals(event.actor())) {
            return false;
        }
        if (request.event() != null && !request.event().isBlank() && !request.event().trim().equals(event.event())) {
            return false;
        }
        Map<String, String> fields = event.fields() == null ? Map.of() : event.fields();
        if (request.outcome() != null && !request.outcome().isBlank()
                && !request.outcome().trim().equalsIgnoreCase(fields.get("outcome"))) {
            return false;
        }
        if (request.eventId() != null && !request.eventId().isBlank()
                && !request.eventId().trim().equals(fields.get("event_id"))) {
            return false;
        }
        long atMs = event.at() == null ? 0 : event.at().toEpochMilli();
        if (fromMs != null && atMs < fromMs) {
            return false;
        }
        return toMs == null || atMs < toMs;
    }

    /** 行 → 对外事件形状：新列并回 fields，前端时间线不用改 */
    static AuditEvent toEvent(AuditEventRow row) {
        Map<String, String> fields = new LinkedHashMap<>(AuditEventStore.parseFields(row.fieldsJson()));
        putIfPresent(fields, "roles", row.roles());
        putIfPresent(fields, "client_ip", row.clientIp());
        putIfPresent(fields, "request_id", row.requestId());
        putIfPresent(fields, "outcome", row.outcome());
        putIfPresent(fields, "sql_fp", row.sqlFp());
        putIfPresent(fields, "chain_id", row.chainId());
        putIfPresent(fields, "seq", row.seq() == null ? null : String.valueOf(row.seq()));
        putIfPresent(fields, "event_id", row.eventId());
        return new AuditEvent(Instant.ofEpochMilli(row.atMs()), row.event(), row.actor(), Map.copyOf(fields));
    }

    private static void putIfPresent(
            Map<String, String> fields,
            String key,
            String value) {
        if (value != null && !value.isBlank() && !fields.containsKey(key)) {
            fields.put(key, value);
        }
    }

    private void recordRead(
            AuditQueryRequest request,
            AuditPageView page,
            String actor,
            AuditContext context) {
        String filterFingerprint = AuditService.fingerprint(String.join("|",
                String.valueOf(request.actor()), String.valueOf(request.event()),
                String.valueOf(request.outcome()), String.valueOf(request.eventId()),
                String.valueOf(request.from()), String.valueOf(request.to()),
                String.valueOf(request.cursor())));
        auditService.record("audit.read", actor == null ? "anonymous" : actor,
                Map.of("filter_fp", filterFingerprint,
                        "limit", String.valueOf(request.limit() == null ? DEFAULT_LIMIT : request.limit()),
                        "rows", String.valueOf(page.items().size()),
                        "source", page.source()), context);
    }
}
