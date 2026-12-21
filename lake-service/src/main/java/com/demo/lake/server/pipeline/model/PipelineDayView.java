package com.demo.lake.server.pipeline.model;

import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CompletionView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.LatencyView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ReconciliationView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.WarningView;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/** GET /api/pipeline/days/{date} 的单日详情；只给文本，不触发作业。 */
@Schema(name = "PipelineDayView",
        description = "单日抽屉：四层完整字段 + 运行/DQ/入湖批次/库存扫描/写入痕迹 + 一条可复制的后续命令（只读，每次现查不进缓存）")
public record PipelineDayView(
        @Schema(description = "业务日 dt（UTC 日标签）")
        LocalDate date,
        @Schema(description = "逻辑源名，如 orders")
        String source,
        @Schema(description = "四层完整字段，顺序 LANDING→ODS→DWD→ADS；与日历同一天同一口径"
                + "（对账事件窗口往后看穿 9 天：7 天看穿 + 2 天缓冲、排他上界 D+9，避免把搬日算成漏处理）")
        List<CellView> cells,
        @Schema(description = "端到端耗时：首次到达 → 首次完成；口径见 completion.basis")
        LatencyView latency,
        @Schema(description = "该 logical_date 的运行明细；durationMs 只在这里出现，不能按它算某层耗时")
        List<PipelineRunView> runs,
        @Schema(description = "该日的质量检查明细：每个检查项只留最近一次观测，所以条数等于日历的 dq.checks")
        List<PipelineDqCheckView> dq,
        @Schema(description = "按业务日 dt=D 归集、按 run_id+source_dt 分组的入湖明细（一个 run 对本业务日的写入一行）；"
                + "包含来自前一天/后续投递的早到与迟到批次，行数加上未归属行（source_dt 为空）等于 ODS 业务日事件数 bizRows")
        List<PipelineBronzeBatchView> bronzeBatches,
        @Schema(description = "bronze 中 source_dt IS NULL 的迁移前历史行数：不并进任何一天，也不计入上面的入湖量；"
                + "入湖账读不到时为 null（不是 0）")
        Long unattributedBronzeRows,
        @Schema(description = "一句话结论 + 可复制的命令文本；只给文本，页面不触发作业。有层 UNKNOWN 时不给回填命令")
        String nextAction,
        @Schema(description = "完成时刻及口径（FIRST_DONE / EARLIEST_WRITE / LAST_WRITE）")
        CompletionView completion,
        @Schema(description = "该日的全部库存扫描行（append-only，一次扫描一行）；页面按 arrivedMs 聚成到达批次")
        List<PipelineLandingScanView> landingScans,
        @Schema(description = "DWD/ADS 的写入记录：账本里的每次实际写入（带 run_id，首次完成 / 重写）优先，"
                + "账本未覆盖的留存时刻再补最早留存写入 / 最近写入（推断，无 run_id）；"
                + "格上的「写入 ×N 次」与「首末」必须能在这张表里逐条对上")
        List<PipelineLayerWriteView> layerWrites,
        @Schema(description = "未来日期（按 UTC 今天判）；与日历同口径，抽屉独立打开时也能判断")
        boolean future,
        @Schema(description = "应到未到：与日历同口径，按单日详情自己的库存新鲜度判定")
        boolean overdue,
        @Schema(description = "跨层对账：按单日抽屉的 7 天看穿 + 2 天缓冲窗口（右端排他上界 D+9）计算，"
                + "与 cells 同一份口径；查询失败或该日窗口内没有事件归属时为 null")
        ReconciliationView reconcile,
        @Schema(description = "本次单日查询的降级原因（复用的 9 条日历查询 + 4 条自有查询）；"
                + "页面据此区分「确实没有记录」与「查询失败没读到」")
        List<WarningView> warnings,
        @Schema(description = "有新数据但 readiness-scan 未覆盖该日时的提醒；没有则 null")
        PipelineCalendarView.ScanReminderView scanReminder) {

    /** 单日运行明细；durationMs 只在这里出现，不能按 logical_date 冒充某层完成耗时。 */
    @Schema(description = "一条运行记录；logical_date 是运行日，不是被写的那一天")
    public record PipelineRunView(
            @Schema(description = "运行 ID，可与 ops.batch_runs / 日志对齐")
            String runId,
            @Schema(description = "作业名，如 ingest / transform / quality")
            String job,
            @Schema(description = "终态 SUCCEEDED / FAILED / SKIPPED …（ops.batch_runs 只落终态）")
            String status,
            @Schema(description = "进程退出码；用于区分 RETRYABLE（3）等分级")
            Integer exitCode,
            @Schema(description = "失败分级（RETRYABLE / FATAL …）；成功时为 null")
            String failureClass,
            @Schema(description = "作业耗时（毫秒）；一次运行可能覆盖多天，不能拿来当某一天的耗时")
            Long durationMs,
            @Schema(description = "开始时刻（epoch 毫秒）")
            Long startedMs,
            @Schema(description = "结束时刻（epoch 毫秒）")
            Long finishedMs,
            @Schema(description = "失败摘要或关键输出")
            String message) {
    }

    /** 单日 DQ 明细；observed / threshold 为越大越差的实测与阈值。 */
    @Schema(description = "一条质量检查（每项只保留最近一次观测）")
    public record PipelineDqCheckView(
            @Schema(description = "检查项名，如 silver_unique")
            String check,
            @Schema(description = "ERROR / WARN")
            String severity,
            @Schema(description = "实测值，越大越差；读不到时为 null")
            Double observed,
            @Schema(description = "允许上限")
            Double threshold,
            @Schema(description = "observed <= threshold；任一侧为 null 时为 false（不把「没读到」当通过）")
            boolean passed,
            @Schema(description = "失败证据：重复订单号 / 异常行示例")
            String detail,
            @Schema(description = "产生这条检查的运行 ID（日常 quality 的运行记录挂在运行日，可能不在上面的 runs[] 里）")
            String runId) {
    }

    /** bronze 按业务日归集、按 run_id+source_dt 分组的入湖明细；不提供文件级清单。 */
    @Schema(description = "一次 ingest 对本业务日的入湖量（按 event_time 所属业务日归集）："
            + "bronze 是纯追加，重投不覆盖，所以这是完整记录")
    public record PipelineBronzeBatchView(
            @Schema(description = "写入这批的 ingest run_id")
            String runId,
            @Schema(description = "这批的投递日 source_dt（落地区目录日期）；早于业务日 = 早到，晚于业务日 = 迟到")
            LocalDate sourceDt,
            @Schema(description = "这批写进本业务日的行数")
            long rows,
            @Schema(description = "这批最早的行时刻（ISO-8601）")
            String firstIngest,
            @Schema(description = "这批最晚的行时刻；同一 run 内必然与 firstIngest 相同（CURRENT_TIMESTAMP 在一条 SQL 内是常量）")
            String lastIngest) {
    }

    /**
     * 一次库存扫描观测。
     *
     * @param repeat 与前面某行是同一批文件（{@code arrived_ms} 相同），只是又扫了一遍；
     *               真重投是 {@code repeat=false} 且 {@code arrivedMs} 变了
     */
    @Schema(description = "一次库存扫描（一次扫描一行）：到达事实的原始证据，页面按 arrivedMs 聚成批次")
    public record PipelineLandingScanView(
            @Schema(description = "扫描时刻（epoch 毫秒）；抽屉按它排序")
            Long checkedMs,
            @Schema(description = "这次扫描看到的到达时刻（_SUCCESS 的 mtime，缺失时取最新 parquet 的 mtime）")
            Long arrivedMs,
            @Schema(description = "这次扫描看到的 parquet 文件数（递归）；读失败时为 0")
            Long files,
            @Schema(description = "字节数之和（到达量）；读失败时为 null，不冒充「上游无数据」")
            Long bytes,
            @Schema(description = "这次扫描是否就绪；读失败时为 false")
            Boolean ready,
            @Schema(description = "未就绪原因：落地分区不存在 / 文件数不足 / 读取落地区失败")
            String reason,
            @Schema(description = "写这一行的 readiness-scan 批次（是扫描作业，不是投递方）")
            String runId,
            @Schema(description = "与前面某行同一批文件（arrivedMs 相同）只是又扫了一遍；真重投为 false")
            boolean repeat) {
    }

    /**
     * 一层的写入记录。
     *
     * @param basis {@code FIRST_DONE}（账本首条首次完成）/ {@code REWRITE}（账本里后来的真实写入，
     *              带 {@code runId}）/ {@code EARLIEST_WRITE}（无账本时由 silver 旧行
     *              {@code min(updated_at)} 推断）/ {@code LAST_WRITE}（无账本时 {@code max(updated_at)}）
     */
    @Schema(description = "一层的一次可见写入：账本事件带 run_id（首次完成 / 重写），推断行无 run_id")
    public record PipelineLayerWriteView(
            @Schema(description = "层 DWD / ADS")
            String layer,
            @Schema(description = "FIRST_DONE 首次完成 / REWRITE 账本里的重写 / EARLIEST_WRITE 最早留存写入（推断）/ "
                    + "LAST_WRITE 最近写入（推断）")
            String basis,
            @Schema(description = "该口径对应的时刻（epoch 毫秒）")
            Long atMs,
            @Schema(description = "写入该层的运行 ID（账本事件）；推断行为 null")
            String runId) {

        /** 账本里的重写/重算/回填事件：是真实写入但不冒充首次完成 */
        public static final String REWRITE = "REWRITE";
    }
}
