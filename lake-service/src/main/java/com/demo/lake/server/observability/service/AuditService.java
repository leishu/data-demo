package com.demo.lake.server.observability.service;

import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditEventWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * 结构化审计：一条事件三处落点——本机 {@code logs/audit.log}（兜底，长期留存）、
 * 内存环形缓冲（降级读 / 首屏）、共享 {@code lake_audit.events}（事实源，G04.8）。
 *
 * <p>只记身份、动作、对象 ID 和结果，不记 SQL 原文 / 口令 / 凭据；SQL 用 SHA-256 指纹代替。
 * 日志行是 {@code key=value} 形式，便于 grep 和被采集系统解析。</p>
 *
 * <p>新列（roles / client_ip / request_id / instance_id / outcome / sql_fp）由 {@link AuditContext}
 * 与字段提升提供：{@code record(event, actor, fields)} 保持老签名，供没有 HTTP 请求的后台线程用
 * （只带 instance_id）；控制器用 {@code record(event, actor, fields, AuditContext.of(exchange))}。</p>
 */
@Component
public class AuditService {

    private static final Logger AUDIT = LoggerFactory.getLogger("AUDIT");

    /** 列宽上限（与 51_audit_events.sql 对齐），超长截断而不是让整条事件写失败 */
    // 与 lake_audit.events.event_id / lake_audit.query_text.event_id 的 VARCHAR(64) 及 AuditTextStore.EVENT_ID 对齐
    private static final int MAX_EVENT_ID = 64;
    private static final int MAX_EVENT = 96;
    private static final int MAX_ACTOR = 200;
    private static final int MAX_ROLES = 200;
    private static final int MAX_CLIENT_IP = 64;
    private static final int MAX_REQUEST_ID = 64;
    private static final int MAX_OUTCOME = 24;
    private static final int MAX_SQL_FP = 32;

    private final AuditBuffer buffer;
    /** 写库（db 模式）；为 null 时只写本机日志 + 内存缓冲（无库 / 单测） */
    private final AuditEventWriter writer;

    // 有两个构造器：必须显式告诉 Spring 用带 writer 的那个
    @Autowired
    public AuditService(AuditBuffer buffer, AuditEventWriter writer) {
        this.buffer = buffer;
        this.writer = writer;
    }

    /** 只写本机日志 + 内存缓冲（单测与无库场景；生产走上面那个构造器） */
    public AuditService(AuditBuffer buffer) {
        this(buffer, null);
    }

    /** @return 事件 ID，用于把原文保险箱记录关联回这条审计事件 */
    public String record(
            String event,
            String actor,
            Map<String, Object> fields) {
        return record(event, actor, fields, AuditContext.system());
    }

    /**
     * 带请求上下文写一条审计事件。
     *
     * <p>高价值事件（见 {@code AuditEventWriter#isHighValue}）会等写入结果（超时默认 200ms），
     * 失败时降级但不让业务请求失败；普通事件走有界队列。</p>
     */
    public String record(
            String event,
            String actor,
            Map<String, Object> fields,
            AuditContext context) {
        return recordInternal(event, actor, fields, context, false);
    }

    /**
     * 写一条审计事件，但只在“确实被收集器接受”时返回事件 ID：
     * writer == null（单测/无库构造）时事件照常进审计日志与内存缓冲，视为已接收；
     * writer != null 但 store=file 或队列满时 append 返回 false，方法返回 null
     * （事件仍进日志/内存缓冲，队列满由 writer 计数并告警）；成功入队时返回事件 ID。
     *
     * <p>报表查询只在这个返回值非 null 时才把 SQL 原文写进保险箱，避免队列满时留下没有事件的孤儿原文。</p>
     */
    public String recordIfEnqueued(
            String event,
            String actor,
            Map<String, Object> fields,
            AuditContext context) {
        return recordInternal(event, actor, fields, context, true);
    }

    private String recordInternal(
            String event,
            String actor,
            Map<String, Object> fields,
            AuditContext context,
            boolean requireEnqueued) {
        Instant recordedAt = Instant.now();
        String eventId = UUID.randomUUID().toString();
        String cleanEvent = sanitize(event);
        String cleanActor = sanitize(actor);
        Map<String, String> clean = new LinkedHashMap<>();
        if (fields != null) {
            fields.forEach((key, value) -> clean.put(sanitize(key), sanitize(String.valueOf(value))));
        }
        clean.put("event_id", eventId);
        AuditContext effective = context == null ? AuditContext.system() : context;
        // 提升为列的上下文同样进 fields：内存缓冲（降级读）与库里读出的形状才一致
        putIfAbsent(clean, "roles", effective.rolesText());
        putIfAbsent(clean, "client_ip", effective.clientIp());
        putIfAbsent(clean, "client_ip_source", effective.clientIpSource());
        putIfAbsent(clean, "request_id", effective.requestId());
        putIfAbsent(clean, "gateway", effective.gateway());
        putIfAbsent(clean, "instance_id", effective.instanceId());

        StringBuilder line = new StringBuilder("at=").append(recordedAt)
                .append(" event=").append(cleanEvent)
                .append(" actor=").append(cleanActor);
        clean.forEach((key, value) -> line.append(' ').append(key).append('=').append(value));
        AUDIT.info(line.toString());

        buffer.add(new AuditEvent(recordedAt, cleanEvent, cleanActor, clean));

        AuditEventRow row = new AuditEventRow(
                truncate(eventId, MAX_EVENT_ID),
                truncate(effective.instanceId(), 64),
                null,
                recordedAt.toEpochMilli(),
                truncate(cleanEvent, MAX_EVENT),
                truncate(cleanActor, MAX_ACTOR),
                truncate(effective.rolesText(), MAX_ROLES),
                truncate(effective.clientIp(), MAX_CLIENT_IP),
                truncate(effective.requestId(), MAX_REQUEST_ID),
                truncate(outcomeOf(clean), MAX_OUTCOME),
                truncate(clean.get("sql_fp"), MAX_SQL_FP),
                AuditEventStore.canonicalJson(clean),
                truncate(effective.instanceId(), 64),
                null,
                null,
                false);
        if (writer != null) {
            boolean accepted = AuditEventWriter.isHighValue(cleanEvent)
                    ? writer.appendSync(row)
                    : writer.append(row);
            if (requireEnqueued && !accepted) {
                return null;
            }
        }
        return eventId;
    }

    private static void putIfAbsent(
            Map<String, String> fields,
            String key,
            String value) {
        if (value != null && !value.isBlank() && !fields.containsKey(key)) {
            fields.put(key, sanitize(value));
        }
    }

    /** outcome 统一小写（现有事件里大小写不一致），只认 success / error / denied / cancelled */
    private static String outcomeOf(Map<String, String> fields) {
        String raw = fields.get("outcome");
        if (raw == null || raw.isBlank() || "-".equals(raw)) {
            return null;
        }
        String lowered = raw.toLowerCase(Locale.ROOT);
        return lowered.length() > MAX_OUTCOME ? lowered.substring(0, MAX_OUTCOME) : lowered;
    }

    private static String truncate(
            String value,
            int maxLength) {
        if (value == null || value.isEmpty() || "-".equals(value)) {
            return null;
        }
        return value.length() <= maxLength ? value : value.substring(0, maxLength);
    }

    /** SQL / 敏感文本只留短指纹，既能关联同一条查询，又不泄露内容 */
    public static String fingerprint(String value) {
        if (value == null) {
            return "-";
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return sb.toString();
        } catch (Exception e) {
            return "unavailable";
        }
    }

    /** 日志是单行格式，字段里的空白/等号要收敛，避免伪造出新的 key=value */
    private static String sanitize(String value) {
        if (value == null) {
            return "-";
        }
        return value.trim().replaceAll("\\s+", "_").replace('=', ':').replace('"', '\'');
    }
}
