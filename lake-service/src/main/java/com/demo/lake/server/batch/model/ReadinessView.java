package com.demo.lake.server.batch.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.List;

/** 数据就绪信号的对外视图。 */
@Schema(description = "数据就绪信号")
public record ReadinessView(
        @Schema(description = "是否就绪")
        boolean ready,
        @Schema(description = "未就绪的原因列表；就绪时为空")
        List<String> reasons,
        @Schema(description = "信号产生时刻")
        Instant checkedAt,
        @Schema(description = "逻辑源名")
        String source) {
}
