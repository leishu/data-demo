package com.demo.lake.server.batch.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * 作业耗时与成功率看板：按 UTC 日窗口聚合状态库里的终态运行。
 *
 * <p>口径与 Prometheus 的 {@code lake.batch.*} 指标对齐：成功率 = 成功终态 / 全部终态，
 * 耗时取认领到终态（{@code durationMs}），失败分级按 {@code failureClass} 计数。
 * 没有终态记录时指标为 null，页面显示「—」而不是伪造 0。</p>
 */
@Schema(description = "作业耗时与成功率看板")
public record BatchInsightsView(
        @Schema(description = "统计窗口天数")
        int windowDays,
        @Schema(description = "窗口起始逻辑日（UTC 日标签，含）")
        LocalDate from,
        @Schema(description = "窗口结束逻辑日（UTC 日标签，含）")
        LocalDate to,
        @Schema(description = "生成时刻")
        Instant generatedAt,
        @Schema(description = "窗口内终态运行总数")
        long totalRuns,
        @Schema(description = "成功终态数")
        long succeededRuns,
        @Schema(description = "失败终态数（FAILED / TIMEOUT / ABORTED）")
        long failedRuns,
        @Schema(description = "成功率 0..1；没有终态运行时为 null")
        Double successRate,
        @Schema(description = "平均耗时（毫秒）；没有耗时数据时为 null")
        Long averageDurationMs,
        @Schema(description = "P95 耗时（毫秒）；没有耗时数据时为 null")
        Long p95DurationMs,
        @Schema(description = "失败分级 RETRYABLE 数")
        long retryableFailures,
        @Schema(description = "失败分级 MANUAL 数")
        long manualFailures,
        @Schema(description = "失败分级 BLOCKING 数")
        long blockingFailures,
        @Schema(description = "当前 RUNNING 数")
        int runningCount,
        @Schema(description = "当前 QUEUED 数")
        int queuedCount,
        @Schema(description = "按作业聚合的统计")
        List<JobInsightView> jobs,
        @Schema(description = "降级/提示信息；空数组表示正常")
        List<String> warnings) {

    /** 单个作业在窗口内的成功率与耗时。 */
    @Schema(description = "按作业聚合的统计")
    public record JobInsightView(
            @Schema(description = "作业名")
            String job,
            @Schema(description = "中文标题")
            String title,
            @Schema(description = "终态运行数")
            long totalRuns,
            @Schema(description = "成功终态数")
            long succeededRuns,
            @Schema(description = "失败终态数")
            long failedRuns,
            @Schema(description = "成功率 0..1")
            Double successRate,
            @Schema(description = "平均耗时（毫秒）")
            Long averageDurationMs,
            @Schema(description = "P95 耗时（毫秒）")
            Long p95DurationMs) {
    }
}
