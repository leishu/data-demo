package com.demo.lake.server.observability.model;

import io.swagger.v3.oas.annotations.media.Schema;
import org.springframework.format.annotation.DateTimeFormat;

import java.time.LocalDate;

/**
 * {@code GET /api/audit} 的查询条件（G04_DESIGN §3.8.4）：7 个业务参数收拢到一处，
 * 用 {@code @ModelAttribute} 从 query 绑定；日期字段一律 {@link LocalDate}（UTC 日标签）。
 */
public record AuditQueryRequest(
        @Schema(description = "单页条数，默认 100，上限 500")
        Integer limit,
        @Schema(description = "上一页返回的 nextCursor，客户端不解释")
        String cursor,
        @Schema(description = "按 actor 精确过滤")
        String actor,
        @Schema(description = "按事件名精确过滤，如 table.sample")
        String event,
        @Schema(description = "按结果过滤：success | error | denied")
        String outcome,
        @Schema(description = "按事件 ID 精确反查")
        String eventId,
        @Schema(description = "起始 UTC 日（含）YYYY-MM-DD")
        @DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
        LocalDate from,
        @Schema(description = "结束 UTC 日（含）YYYY-MM-DD；单页跨度上限默认 90 天")
        @DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
        LocalDate to) {
}
