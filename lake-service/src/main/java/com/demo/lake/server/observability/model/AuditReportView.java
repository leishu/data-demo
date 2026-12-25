package com.demo.lake.server.observability.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/**
 * 合规报告的内容模型：由 {@code AuditEventStore} 与 {@code AuditChainService} 直接装配，
 * 不含 SQL 原文，供 json / html / xlsx 三种渲染器共用。
 */
public record AuditReportView(
        @Schema(description = "起始 UTC 日")
        LocalDate from,
        @Schema(description = "结束 UTC 日")
        LocalDate to,
        @Schema(description = "是否选中审计事件明细章节")
        boolean includeEvents,
        @Schema(description = "是否选中哈希链校验结果章节")
        boolean includeVerify,
        @Schema(description = "是否选中原文访问记录章节")
        boolean includeTextAccess,
        @Schema(description = "审计事件明细（按 at_ms DESC, event_id DESC）")
        List<EventRow> events,
        @Schema(description = "哈希链校验结果；未选中时为 null")
        AuditChainVerifyView verify,
        @Schema(description = "原文访问记录（audit.text_access 事件，仅元信息）")
        List<TextAccessRow> textAccess,
        @Schema(description = "事件明细或原文访问记录是否因单章节 5000 行上限被截断；verify 不受该上限影响")
        boolean truncated) {

    public record EventRow(
            String at,
            String event,
            String actor,
            String roles,
            String outcome,
            String sqlFp,
            String eventId,
            String clientIp,
            String requestId) {
    }

    public record TextAccessRow(
            String at,
            String eventId,
            String actor,
            String reason,
            String clientIp,
            String redacted,
            String keyId) {
    }
}
