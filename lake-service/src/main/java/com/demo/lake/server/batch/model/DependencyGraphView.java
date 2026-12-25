package com.demo.lake.server.batch.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/**
 * 调度依赖图的只读视图：可见作业节点、依赖边与逻辑日闸门状态。
 *
 * <p>数据只来自配置（作业白名单 / 依赖 / 就绪 / 质量闸门）与状态库里该逻辑日的运行记录；
 * 页面不触发任何提交，也不重算作业语义。</p>
 */
@Schema(description = "调度依赖图：作业节点、依赖边与逐日闸门状态")
public record DependencyGraphView(
        @Schema(description = "逻辑日（UTC 日标签）")
        LocalDate logicalDate,
        @Schema(description = "依赖链（拓扑序，仅含参与依赖的可见作业）")
        List<String> chain,
        @Schema(description = "作业节点（按作业注册表顺序）")
        List<NodeView> nodes,
        @Schema(description = "依赖边：from 为前置作业，to 为下游作业")
        List<EdgeView> edges,
        @Schema(description = "闸门与管道租约汇总")
        List<GateView> gates,
        @Schema(description = "降级/提示信息；空数组表示正常")
        List<String> warnings) {

    /** 一个作业节点：依赖关系 + 该逻辑日最新运行 + 闸门判定。 */
    @Schema(description = "依赖图节点")
    public record NodeView(
            @Schema(description = "作业名")
            String job,
            @Schema(description = "中文标题")
            String title,
            @Schema(description = "分组（主链路 / 其他）")
            String group,
            @Schema(description = "是否仅命令行")
            boolean cliOnly,
            @Schema(description = "是否推荐作业")
            boolean featured,
            @Schema(description = "运行语义")
            String semantics,
            @Schema(description = "同一逻辑日是否可多次运行")
            boolean repeatable,
            @Schema(description = "前置作业")
            List<String> upstreams,
            @Schema(description = "下游作业")
            List<String> downstreams,
            @Schema(description = "管道租约键；不参与互斥时为 null")
            String lockKey,
            @Schema(description = "同逻辑日前置是否都已成功过")
            boolean dependencyReady,
            @Schema(description = "被阻断原因；可提交时为空")
            List<String> blockedReasons,
            @Schema(description = "该逻辑日是否成功过")
            boolean succeeded,
            @Schema(description = "该逻辑日最新一条运行；没有则为 null")
            BatchRun latestRun,
            @Schema(description = "是否配置了就绪门")
            boolean readinessRequired,
            @Schema(description = "就绪门对应的数据源名；未配置时为 null")
            String readinessSource,
            @Schema(description = "是否配置了发布质量闸门")
            boolean qualityGate) {
    }

    /** 一条依赖边。 */
    @Schema(description = "依赖边")
    public record EdgeView(
            @Schema(description = "前置作业")
            String from,
            @Schema(description = "下游作业")
            String to) {
    }

    /**
     * 一道闸门或管道租约的汇总状态。
     *
     * <p>{@code status} 取值：{@code OK} / {@code BLOCKED} / {@code OFF} / {@code BUSY} /
     * {@code IDLE} / {@code STALE} / {@code CONFIGURED} / {@code UNKNOWN}。</p>
     */
    @Schema(description = "闸门汇总")
    public record GateView(
            @Schema(description = "闸门键")
            String key,
            @Schema(description = "展示名")
            String label,
            @Schema(description = "状态")
            String status,
            @Schema(description = "说明")
            String detail) {
    }
}
