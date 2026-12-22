package com.demo.lake.server.report.model;

import io.swagger.v3.oas.annotations.media.Schema;

/** 商户/品类下拉查询参数（GET query 绑定，空白 keyword 视为不过滤） */
public record ReportOptionSearchRequest(
        @Schema(description = "包含匹配关键字，LIKE 通配符会转义")
        String keyword,
        @Schema(description = "单页条数；商户默认 50、品类默认 100，上限 200")
        Integer limit,
        @Schema(description = "偏移量；负数按 0 处理")
        Integer offset) {
}
