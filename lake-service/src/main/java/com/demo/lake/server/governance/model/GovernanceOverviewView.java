package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;
import java.util.Map;

/**
 * 治理总览看板（PRD §3.6 功能 5）的聚合视图：把资产健康度、质量失败、保留超期与审计异常
 * 汇到一个响应里。各子项独立降级，{@link #degraded()} 标明哪一路读失败，不互相挡。
 *
 * <p>只读聚合，不写审计事件（遵循「治理只读不写审计」决策），因此审计异常直接读
 * {@code lake_audit.events} 的最近窗口，不走 {@code /api/audit} 的 {@code audit.read} 路径。</p>
 */
public record GovernanceOverviewView(
        @Schema(description = "资产健康度汇总")
        Assets assets,
        @Schema(description = "质量检查最新状态汇总")
        Quality quality,
        @Schema(description = "保留审计汇总")
        Retention retention,
        @Schema(description = "近期审计异常汇总（只读，不记 audit.read）")
        Audit audit,
        @Schema(description = "异常聚合清单，严重 ERROR 在提醒 WARN 之前")
        List<Alert> alerts,
        @Schema(description = "子项降级标记：键为 assets/quality/retention/audit，true 表示读失败已兜底为空")
        Map<String, Boolean> degraded) {

    public record Assets(
            @Schema(description = "资产总数（含未登记）")
            int total,
            @Schema(description = "已在 GovernanceCatalog 登记的表数")
            int registered,
            @Schema(description = "information_schema 里存在但未登记的表数")
            int unregistered,
            @Schema(description = "新鲜度 OK 的表数")
            int ok,
            @Schema(description = "新鲜度 WARN 的表数")
            int warn,
            @Schema(description = "新鲜度 BREACH 的表数")
            int breach,
            @Schema(description = "新鲜度 UNKNOWN 的表数")
            int unknown,
            @Schema(description = "资产速览明细")
            List<AssetSummary> items) {
    }

    public record AssetSummary(
            String table,
            String owner,
            String sensitivityLabel,
            boolean registered,
            int retentionDays,
            int freshnessSlaHours,
            String freshnessStatus,
            Double hoursSinceUpdate,
            Long lastUpdatedMs,
            Long fileCount,
            Long snapshotCount,
            Long totalSizeBytes,
            String description) {
    }

    public record Quality(
            @Schema(description = "注册表里的检查项总数")
            int totalChecks,
            @Schema(description = "最近一次观测通过的检查项数")
            int passed,
            @Schema(description = "最近一次观测失败的检查项数")
            int failed,
            @Schema(description = "尚无观测记录的检查项数")
            int unobserved,
            @Schema(description = "失败的检查项明细")
            List<FailedCheck> failedChecks) {
    }

    public record FailedCheck(
            String check,
            String severity,
            Double observed,
            Double threshold,
            String detail,
            String runId,
            Long checkedMs) {
    }

    public record Retention(
            @Schema(description = "最近读取到的保留审计事件数")
            int recentEvents,
            @Schema(description = "其中 dry-run 事件数")
            int dryRunEvents,
            @Schema(description = "其中实际执行（非 dry-run）事件数")
            int executedEvents,
            @Schema(description = "实际执行事件命中的行数合计")
            long affectedRows,
            @Schema(description = "最近的保留审计事件")
            List<RetentionAuditView> latest) {
    }

    public record Audit(
            @Schema(description = "审计库是否降级到内存缓冲")
            boolean degraded,
            @Schema(description = "数据来源：db 或 buffer")
            String source,
            @Schema(description = "最近窗口内读取到的事件数（固定取最近 200 条，不探测是否还有更多）")
            int recentEvents,
            @Schema(description = "其中 outcome=error 的事件数")
            int recentErrors,
            @Schema(description = "其中 outcome=denied 的事件数")
            int recentDenied) {
    }

    public record Alert(
            @Schema(description = "ERROR / WARN")
            String severity,
            @Schema(description = "资产新鲜度 / 资产登记 / 数据质量 / 保留审计 / 审计与链")
            String source,
            @Schema(description = "一行摘要")
            String title,
            @Schema(description = "说明与下钻提示")
            String detail,
            @Schema(description = "下钻路由：/governance 或 /audit")
            String route) {
    }
}
