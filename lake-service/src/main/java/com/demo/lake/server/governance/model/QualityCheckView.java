package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 已登记的质量检查项定义（来自 {@code QualityChecks} 注册表 + 资产目录责任人）。
 *
 * <p>治理页顶部的「检查项总数 / 未检查」用它做分母：{@code /dq/latest} 只返回有观测记录的项，
 * 没跑过的检查不会出现在结果里，页面不能拿它当总数。阈值这里给的是<b>注册表默认阈值</b>，
 * 结果行里的 threshold 是当时落库的观测阈值。</p>
 */
public record QualityCheckView(
        @Schema(description = "检查项名字，如 silver_unique")
        String name,
        @Schema(description = "中文展示名")
        String label,
        @Schema(description = "ERROR / WARN")
        String severity,
        @Schema(description = "DAY 逐日 / FULL_TABLE 全表")
        String scope,
        @Schema(description = "bronze / silver / gold")
        String source,
        @Schema(description = "被检查湖表名")
        String table,
        @Schema(description = "注册表默认阈值（允许上限）")
        double threshold,
        @Schema(description = "资产目录责任人，查不到为 -")
        String owner) {
}
