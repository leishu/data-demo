package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * {@code GET /api/governance/lineage} 的查询条件：表名 + 最近写入的分页参数，
 * 用 {@code @ModelAttribute} 从 query 绑定（与 {@code AuditQueryRequest} 同风格）。
 */
public record LineageQueryRequest(
        @Schema(description = "业务表名：bronze_orders / silver_orders / gold_daily_revenue")
        String table,
        @Schema(description = "最近写入每页条数，默认 50，上限 100")
        Integer limit,
        @Schema(description = "最近写入起始偏移（0 基），默认 0")
        Integer offset) {
}
