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
        String nextAction,
        CompletionView completion) {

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
}
