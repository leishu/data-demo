package com.demo.lake.server.pipeline.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;

/**
 * 一条 SLA / 缺数 / 作业失败告警事件（P1）。
 *
 * <p>告警是可留存的事件，不再是页面即时计算的临时红条：同一 {@code fingerprint}
 * （source + 类型 + 业务日 + 层）在条件持续期间只保留一条，条件消失后由后台评估自动
 * 置为 {@code RESOLVED}。{@code OPEN} 可被确认成 {@code ACKED}（记录确认人与时刻），
 * 但确认不等于消除——只有事实恢复才自动消解。</p>
 */
@Schema(description = "管道告警事件：OPEN / ACKED / RESOLVED，带责任人、通知结果与时间线")
public record PipelineAlertView(
        @Schema(description = "告警事件 ID")
        String id,
        @Schema(description = "归并指纹：source|type|logicalDate|layer")
        String fingerprint,
        @Schema(description = "告警类型 OVERDUE / LAYER_MISSING / LAYER_PARTIAL / JOB_FAILED / DQ_FAILED / SCAN_REMINDER")
        String type,
        @Schema(description = "严重级别 CRITICAL / WARNING")
        String severity,
        @Schema(description = "逻辑源名")
        String source,
        @Schema(description = "业务日（UTC 日标签）")
        LocalDate logicalDate,
        @Schema(description = "涉及层（LANDING / ODS / DWD / ADS）；无特定层时为 null")
        String layer,
        @Schema(description = "责任人（按告警类型路由）")
        String owner,
        @Schema(description = "状态 OPEN / ACKED / RESOLVED")
        String status,
        @Schema(description = "告警文案")
        String message,
        @Schema(description = "可解释细节（涉及层、失败运行数、DQ 失败项等）")
        String detail,
        @Schema(description = "首次出现时刻（epoch 毫秒）")
        long firstSeenMs,
        @Schema(description = "最近一次仍然成立的时刻（epoch 毫秒）")
        long lastSeenMs,
        @Schema(description = "确认人（仅 ACKED / 确认过的记录有值）")
        String ackedBy,
        @Schema(description = "确认时刻（epoch 毫秒）")
        Long ackedMs,
        @Schema(description = "消解时刻（epoch 毫秒）；只有 RESOLVED 有值")
        Long resolvedMs,
        @Schema(description = "最近一次通知尝试时刻（epoch 毫秒）")
        Long notifiedMs,
        @Schema(description = "通知结果 SENT / FAILED / LOGGED / SKIPPED")
        String notifyStatus,
        @Schema(description = "通知失败原因（成功时为空）")
        String notifyError) {

    public static final String STATUS_OPEN = "OPEN";
    public static final String STATUS_ACKED = "ACKED";
    public static final String STATUS_RESOLVED = "RESOLVED";

    public static final String SEVERITY_CRITICAL = "CRITICAL";
    public static final String SEVERITY_WARNING = "WARNING";

    public static final String TYPE_OVERDUE = "OVERDUE";
    public static final String TYPE_LAYER_MISSING = "LAYER_MISSING";
    public static final String TYPE_LAYER_PARTIAL = "LAYER_PARTIAL";
    public static final String TYPE_JOB_FAILED = "JOB_FAILED";
    public static final String TYPE_DQ_FAILED = "DQ_FAILED";
    public static final String TYPE_SCAN_REMINDER = "SCAN_REMINDER";

    public boolean open() {
        return STATUS_OPEN.equals(status) || STATUS_ACKED.equals(status);
    }
}
