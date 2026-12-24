package com.demo.lake.server.batch.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/** 回填批次视图（P1）：按 DAG 展开前置作业，按批次聚合成功/失败/待跑进度。 */
@Schema(description = "回填批次：作业链 + 逻辑日区间 + 每日各作业运行状态与进度计数")
public record BackfillBatchView(
        @Schema(description = "批次 ID")
        String batchId,
        @Schema(description = "用户选择的目标作业名")
        String job,
        @Schema(description = "起始逻辑日（含）")
        LocalDate from,
        @Schema(description = "结束逻辑日（含）")
        LocalDate to,
        @Schema(description = "批次键：业务标识，仅存批次表用于聚合与展示（不传给 submit 当幂等键）")
        String batchKey,
        @Schema(description = "创建人")
        String createdBy,
        @Schema(description = "创建时刻（epoch 毫秒）")
        long createdMs,
        @Schema(description = "计划回填天数")
        int totalDays,
        @Schema(description = "本次回填按依赖拓扑序展开的作业链（含前置与目标作业）")
        List<String> jobs,
        @Schema(description = "进度计数")
        CountsView counts,
        @Schema(description = "逐日逐作业明细")
        List<DayView> days) {

    @Schema(description = "批次进度计数：成功/失败/运行中/排队/待跑/提交被拒")
    public record CountsView(
            @Schema(description = "计划提交次数（天数 × 作业数）")
            int total,
            @Schema(description = "已成功")
            int succeeded,
            @Schema(description = "已失败/中止/超时")
            int failed,
            @Schema(description = "运行中")
            int running,
            @Schema(description = "排队中")
            int queued,
            @Schema(description = "待跑（已提交但尚无运行态）")
            int pending,
            @Schema(description = "提交被拒（前置未满足/队列满等）")
            int rejected) {
    }

    @Schema(description = "回填批次里某一天的一个作业")
    public record DayView(
            @Schema(description = "逻辑日")
            LocalDate logicalDate,
            @Schema(description = "DAG 拓扑序序号")
            int step,
            @Schema(description = "作业名")
            String job,
            @Schema(description = "运行 ID；提交被拒时为 null")
            String runId,
            @Schema(description = "提交结果 SUBMITTED / REJECTED")
            String submitStatus,
            @Schema(description = "运行状态（状态库里的实时/终态）；未提交或尚无记录时为 null")
            String runStatus,
            @Schema(description = "退出码；未知时为 null")
            Integer exitCode,
            @Schema(description = "耗时毫秒；未知时为 null")
            Long durationMs,
            @Schema(description = "提交被拒或运行说明")
            String message) {
    }

    @Schema(description = "回填批次列表响应")
    public record ListView(
            @Schema(description = "批次列表（创建时间倒序）")
            List<BackfillBatchView> batches,
            @Schema(description = "状态库降级说明；空数组表示正常")
            List<String> warnings) {
    }
}
