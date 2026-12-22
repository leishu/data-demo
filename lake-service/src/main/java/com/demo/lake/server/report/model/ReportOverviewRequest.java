package com.demo.lake.server.report.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;

/** {@code POST /api/reports/overview} 请求：区间二选一（rangeDays 或 from+to）+ 可选精确筛选 */
public record ReportOverviewRequest(
        @Schema(description = "近 N 天（仅允许 7 或 30）；与 from/to 互斥，都不传时默认 7", example = "7")
        Integer rangeDays,
        @Schema(description = "起始业务日 YYYY-MM-DD（含），需与 to 同时提供", example = "2026-12-15")
        LocalDate from,
        @Schema(description = "结束业务日 YYYY-MM-DD（含），需与 from 同时提供", example = "2026-12-21")
        LocalDate to,
        @Schema(description = "商户号精确筛选，去首尾空白后为空视为不筛选", example = "M001")
        String merchantId,
        @Schema(description = "品类精确筛选，去首尾空白后为空视为不筛选", example = "数码家电")
        String category) {
}
