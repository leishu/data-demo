package com.demo.lake.server.observability.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/**
 * 审计列表的分页信封（G04_DESIGN §3.8.4）。
 *
 * <p>{@code items} 仍是老的 {@link AuditEvent} 形状（at / event / actor / fields），
 * 前端时间线不用重写；{@code source=db} 表示来自共享库，{@code source=buffer} + {@code degraded=true}
 * 表示库不可用、退回本实例内存缓冲（只有最近 200 条）。</p>
 */
public record AuditPageView(
        @Schema(description = "本页事件，按时间倒序（最新在前）")
        List<AuditEvent> items,
        @Schema(description = "下一页游标；没有更多时为 null")
        String nextCursor,
        @Schema(description = "db | buffer")
        String source,
        @Schema(description = "true = 读库失败已降级到内存缓冲")
        boolean degraded) {

    public static final String SOURCE_DB = "db";
    public static final String SOURCE_BUFFER = "buffer";
}
