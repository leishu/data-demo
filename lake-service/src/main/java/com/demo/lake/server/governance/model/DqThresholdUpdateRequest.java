package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

/** 修改质量检查阈值请求：阈值 + 必填理由（留痕审计）。 */
public record DqThresholdUpdateRequest(
        @Schema(description = "新的允许上限（observed > threshold 即失败），必须 >= 0")
        Double threshold,
        @Schema(description = "修改理由，必填，写入审计事件 dq.threshold.update")
        String reason) {
}
