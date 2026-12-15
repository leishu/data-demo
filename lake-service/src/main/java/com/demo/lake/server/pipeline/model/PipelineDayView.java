package com.demo.lake.server.pipeline.model;

import java.time.LocalDate;
import java.util.List;

import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CompletionView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.LatencyView;

/** GET /api/pipeline/days/{date} 的单日详情；只给文本，不触发作业。 */
public record PipelineDayView(
        LocalDate date,
        String source,
        List<CellView> cells,
        LatencyView latency,
        List<PipelineRunView> runs,
        List<PipelineDqCheckView> dq,
        List<PipelineBronzeBatchView> bronzeBatches,
        /** bronze 中 `source_dt IS NULL` 的迁移前历史行数：不并进任何一天，抽屉单独列出；读不到入湖账时为 null */
        Long unattributedBronzeRows,
        String nextAction,
        CompletionView completion,
        /** LANDING 的库存扫描原始行（一次扫描一行）；页面按 `arrivedMs` 聚成到达批次，`runId` 属扫描作业 */
        List<PipelineLandingScanView> landingScans,
        /** DWD/ADS 的写入痕迹：首次完成（或 DWD 最早留存写入）+ 最近写入 */
        List<PipelineLayerWriteView> layerWrites) {

    /** 单日运行明细；durationMs 只在这里出现，不能按 logical_date 冒充某层完成耗时。 */
    public record PipelineRunView(
            String runId,
            String job,
            String status,
            Integer exitCode,
            String failureClass,
            Long durationMs,
            Long startedMs,
            Long finishedMs,
            String message) {
    }

    /** 单日 DQ 明细；observed / threshold 为越大越差的实测与阈值。 */
    public record PipelineDqCheckView(
            String check,
            String severity,
            Double observed,
            Double threshold,
            boolean passed,
            String detail,
            String runId) {
    }

    /** bronze 按 run_id 分组的入湖明细；不提供文件级清单。 */
    public record PipelineBronzeBatchView(
            String runId,
            long rows,
            String firstIngest,
            String lastIngest) {
    }

    /**
     * 一次库存扫描观测。
     *
     * @param repeat 与前面某行是同一批文件（{@code arrived_ms} 相同），只是又扫了一遍；
     *               真重投是 {@code repeat=false} 且 {@code arrivedMs} 变了
     */
    public record PipelineLandingScanView(
            Long checkedMs,
            Long arrivedMs,
            Long files,
            Long bytes,
            Boolean ready,
            String reason,
            String runId,
            boolean repeat) {
    }

    /**
     * 一层的写入痕迹。
     *
     * @param basis {@code FIRST_DONE}（有记账）/ {@code EARLIEST_WRITE}（DWD 无记账时
     *              silver 旧行的 {@code min(updated_at)} 推断）/ {@code LAST_WRITE}（{@code max(updated_at)}）
     */
    public record PipelineLayerWriteView(
            String layer,
            String basis,
            Long atMs,
            String runId) {
    }
}
