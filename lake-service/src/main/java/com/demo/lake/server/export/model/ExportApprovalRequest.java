package com.demo.lake.server.export.model;

import com.demo.lake.server.controller.SemanticController;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/**
 * 导出审批申请（PRD Q7）：审批人能看到脱敏后的请求摘要，下载时必须与审批时绑定的请求指纹一致。
 *
 * <p>{@code exportType=QUERY} 时传 {@code sql} / {@code maxRows}；
 * {@code exportType=SEMANTIC} 时传 {@code metric} / {@code dimensions} / {@code filters} /
 * {@code limit} / {@code engine}。申请里不落 SQL 原文，只落指纹与脱敏摘要。</p>
 */
public record ExportApprovalRequest(
        @Schema(description = "导出类型：QUERY（即席 SQL）或 SEMANTIC（语义指标）", example = "QUERY")
        String exportType,
        @Schema(description = "QUERY 导出的只读 SQL；与 /api/query/export 同守卫", example = "select dt, gmv from gold_daily_revenue")
        String sql,
        @Schema(description = "QUERY 导出的最大行数；不传用服务端默认", example = "100")
        Integer maxRows,
        @Schema(description = "SEMANTIC 导出的指标名", example = "gmv")
        String metric,
        @Schema(description = "SEMANTIC 导出的维度列表")
        List<String> dimensions,
        @Schema(description = "SEMANTIC 导出的过滤条件")
        List<SemanticController.FilterItem> filters,
        @Schema(description = "SEMANTIC 导出的行数上限")
        Integer limit,
        @Schema(description = "SEMANTIC 渲染方言（仅作摘要）", example = "trino")
        String engine,
        @Schema(description = "申请理由，必填，审批留痕", example = "月度经营复盘")
        String reason) {
}
