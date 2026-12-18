package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/** 保留审计事件的分页信封：{@code total} 是 ops.retention_audit 的总行数 */
public record RetentionAuditPageView(
        @Schema(description = "本页事件，按 audited_ms 倒序（最新在前）")
        List<RetentionAuditView> items,
        @Schema(description = "总条数")
        long total,
        @Schema(description = "本页起始偏移（0 基）")
        int offset,
        @Schema(description = "本页条数上限")
        int limit) {
}
