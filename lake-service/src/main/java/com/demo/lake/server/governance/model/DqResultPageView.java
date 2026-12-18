package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/**
 * 质量检查结果（历史明细）的分页信封。
 *
 * <p>一行 = 某次运行的一项检查（回填时再乘逻辑日），{@code total} 是当前筛选条件
 * （{@code failedOnly}）下的历史行数。页面顶部的「最新观测」徽标不用这里的数字，
 * 它来自 {@code GET /api/governance/dq/latest}（每项检查一条最新观测）——
 * 两个口径的粒度不同，不要相互推导。</p>
 */
public record DqResultPageView(
        @Schema(description = "本页结果，按 checked_ms 倒序（最新在前）")
        List<DqResultView> items,
        @Schema(description = "当前筛选条件下的总条数")
        long total,
        @Schema(description = "本页起始偏移（0 基）")
        int offset,
        @Schema(description = "本页条数上限")
        int limit) {
}
