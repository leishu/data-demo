package com.demo.lake.server.pipeline.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/** POST /api/pipeline/alerts 的只读响应：窗口内告警事件 + 状态计数 + 自动评估配置。 */
@Schema(description = "告警历史与当前未消解告警（只读；评估由后台周期任务与手动 evaluate 触发）")
public record PipelineAlertListView(
        @Schema(description = "源名")
        String source,
        @Schema(description = "查询起始业务日")
        LocalDate from,
        @Schema(description = "查询结束业务日")
        LocalDate to,
        @Schema(description = "响应生成时刻（ISO-8601）")
        String generatedAt,
        @Schema(description = "后台告警评估是否开启")
        boolean evaluateEnabled,
        @Schema(description = "评估周期（秒）")
        int evaluationSeconds,
        @Schema(description = "告警存储不可用等降级说明；空数组表示正常")
        List<String> warnings,
        @Schema(description = "窗口内告警计数（按状态与级别）")
        AlertCountsView counts,
        @Schema(description = "窗口内告警事件，未消解（OPEN/ACKED）优先、同状态按最近出现倒序")
        List<PipelineAlertView> alerts) {

    @Schema(description = "告警状态/级别计数")
    public record AlertCountsView(
            @Schema(description = "窗口内总数")
            int total,
            @Schema(description = "未确认")
            int open,
            @Schema(description = "已确认")
            int acked,
            @Schema(description = "已消解")
            int resolved,
            @Schema(description = "CRITICAL 总数（含已消解）")
            int critical,
            @Schema(description = "WARNING 总数（含已消解）")
            int warning) {
    }
}
