package com.demo.lake.server.export.model;

import io.swagger.v3.oas.annotations.media.Schema;

/** 导出审批单视图：列表、决策与下载都返回这一份结构。 */
public record ExportApprovalView(
        @Schema(description = "审批单号；导出时在 X-Export-Approval 请求头携带")
        String approvalId,
        @Schema(description = "申请人")
        String requester,
        @Schema(description = "审批人；PENDING 时为 null")
        String approver,
        @Schema(description = "导出类型：QUERY / SEMANTIC")
        String exportType,
        @Schema(description = "绑定的请求指纹（SHA-256 前 16 hex）")
        String requestFp,
        @Schema(description = "脱敏后的请求摘要，供审批人判断导出内容")
        String requestMeta,
        @Schema(description = "申请理由")
        String reason,
        @Schema(description = "决策：PENDING / APPROVED / REJECTED")
        String decision,
        @Schema(description = "状态：PENDING / CONSUMED / REJECTED / EXPIRED")
        String status,
        @Schema(description = "审批意见")
        String decisionNote,
        @Schema(description = "申请时间（epoch ms）")
        long createdMs,
        @Schema(description = "决策时间（epoch ms）")
        Long decidedMs,
        @Schema(description = "批准单过期时间（epoch ms）")
        Long expiresMs,
        @Schema(description = "下载消费时间（epoch ms）")
        Long consumedMs) {
}
