package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * {@code GET /api/governance/dq} 的分页条件：3 个业务参数收拢到一处，
 * 用 {@code @ModelAttribute} 从 query 绑定（与 {@code AuditQueryRequest} 同风格）。
 */
public record DqQueryRequest(
        @Schema(description = "每页条数，默认 50，上限 100")
        Integer limit,
        @Schema(description = "起始偏移（0 基），默认 0")
        Integer offset,
        @Schema(description = "true = 只看失败项；默认 false 返回全部")
        Boolean failedOnly) {
}
