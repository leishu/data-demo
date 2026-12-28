package com.demo.lake.server.export.model;

import io.swagger.v3.oas.annotations.media.Schema;

/** 审批决策：仅 EXPORT_APPROVER 角色可提交。 */
public record ExportDecisionRequest(
        @Schema(description = "true=批准并生成一次性导出凭据；false=拒绝", example = "true")
        boolean approve,
        @Schema(description = "审批意见（拒绝时建议填写原因）", example = "同意用于月度复盘")
        String note) {
}
