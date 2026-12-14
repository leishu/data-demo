package com.demo.lake.server.pipeline.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

/** GET /api/pipeline/calendar 的只读响应；每格状态见 PipelineStatus。 */
public record PipelineCalendarView(
        String source,
        LocalDate from,
        LocalDate to,
        String generatedAt,
        PipelineView view,
        List<WarningView> warnings,
        KpiView kpi,
        List<DayView> days,
        CalendarView calendar) {

    /**
     * 月历排版（P2）：把 `days[]` 按周一到周日对齐成网格。
     *
     * <p>它的唯一职责是**重排**，不做任何计算——格上的状态、到达量、失败信号都来自 `days[]`，
     * 与矩阵同一份事实。{@code weeks} 的每一行固定 7 格，窗口外的那几天是 {@code null}
     * （不是 {@code NO_DATA}：没有查过的日期不能画成「确实没有」）。</p>
     *
     * @param gridStart 第一格的日期（窗口起点所在周的周一）
     * @param gridEnd   最后一格的日期（窗口终点所在周的周日）
     */
    public record CalendarView(
            LocalDate gridStart,
            LocalDate gridEnd,
            List<List<CalendarDayView>> weeks) {
    }

    /**
     * 月历上的一天：只带「一眼要不要点进去」需要的信号。
     *
     * <p>完整字段在 `days[]` 与 {@code GET /api/pipeline/days/{date}}：月历格不放四层明细，
     * 那会把一张月历变成 31 张明细卡。</p>
     */
    public record CalendarDayView(
            LocalDate date,
            PipelineStatus status,
            boolean future,
            boolean overdue,
            Long arrivedBytes,
            Long arrivedFiles,
            Long ingestRows,
            boolean runFailed,
            String dqStatus,
            Boolean stale) {
    }
    /** 单个 warning 对应哪一层、稳定错误码与可读说明。 */
    public record WarningView(
            String layer,
            String code,
            String message) {
    }

    /** 四个 KPI 组；today 与 range 作用域不同，不能互相引用。 */
    public record KpiView(
            TodayKpiView today,
            RangeKpiView range,
            long running,
            ScanView scan,
            List<ArrivalKpiView> arrivalDays) {

        /** 旧调用方保留四参构造；BIZ_DATE 输出 arrivalDays=[]。 */
        public KpiView(
                TodayKpiView today,
                RangeKpiView range,
                long running,
                ScanView scan) {
            this(today, range, running, scan, List.of());
        }
    }

    /** ARRIVAL_DATE：按 arrived_ms 的 UTC 日期聚合；days[] 仍按业务日。 */
    public record ArrivalKpiView(
            LocalDate date,
            long arrivedBytes,
            long arrivedFiles,
            int coveredBizDates) {
    }

    /** 今日到达：按 arrived_ms 归集，不按业务日 logical_date 收窄。 */
    public record TodayKpiView(
            long arrivedBytes,
            long arrivedFiles,
            int coveredBizDates,
            Double deltaPctVsYesterday,
            String deltaBasis) {
    }

    /** 区间内按业务日 dt 归集的五个闭合计数 + 失败/到期日数。 */
    public record RangeKpiView(
            int bizDates,
            int done,
            int partial,
            int missing,
            int noData,
            int unknown,
            int failedRunDays,
            int overdue) {
    }

    /** readiness-scan 库存新鲜度。 */
    public record ScanView(
            String lastScannedAt,
            boolean stale) {
    }

    /** 一个业务日；cells 固定 LANDING/ODS/DWD/ADS 顺序。 */
    public record DayView(
            LocalDate date,
            boolean future,
            boolean expected,
            boolean overdue,
            List<CellView> cells,
            LatencyView latency,
            RunSignalView run,
            DqSignalView dq,
            ReconciliationView reconcile) {

        /** 兼容早期 P0-4 读取名；契约输出键是 reconcile。 */
        public ReconciliationView reconciliation() {
            return reconcile;
        }
    }

    /** 各层共用响应字段；不适用的字段为 null，不伪造零。 */
    public record CellView(
            PipelineLayer layer,
            PipelineStatus status,
            String reason,
            Long files,
            Long bytes,
            Boolean ready,
            Long arrivedMs,
            String arrivalBasis,
            String checkedAt,
            Boolean stale,
            Long ingestRows,
            Long batches,
            Long bizRows,
            Long distinctOrders,
            String lastRunId,
            Long lastIngestMs,
            Long rows,
            Long orderCnt,
            BigDecimal gmv,
            Long lastUpdatedMs) {

        /** 未知格不把“没读到”渲染成“确实没有”。 */
        public static CellView unknown(PipelineLayer layer) {
            return new CellView(layer, PipelineStatus.UNKNOWN, null,
                    null, null, null, null, null, null, null,
                    null, null, null, null, null, null,
                    null, null, null, null);
        }

        /** 已知查询成功但本层确实没有数据。 */
        public static CellView noData(PipelineLayer layer) {
            boolean landing = layer == PipelineLayer.LANDING;
            boolean ods = layer == PipelineLayer.ODS;
            boolean ads = layer == PipelineLayer.ADS;
            return new CellView(layer, PipelineStatus.NO_DATA, null,
                    landing ? 0L : null,
                    landing ? 0L : null,
                    landing ? false : null,
                    null, null, null, landing ? false : null,
                    ods ? 0L : null,
                    ods ? 0L : null,
                    ods ? 0L : null,
                    ods ? 0L : null,
                    null,
                    null,
                    ads || layer == PipelineLayer.DWD ? 0L : null,
                    ads ? 0L : null,
                    ads ? BigDecimal.ZERO : null,
                    null);
        }
    }

    /** 到达 → DWD / ADS 的数据派生耗时，不用 batch_runs.durationMs。 */
    public record LatencyView(
            Long arriveToDwdMs,
            Long arriveToAdsMs) {
    }

    /** 该日运行记录信号；不覆盖数据状态。 */
    public record RunSignalView(
            int count,
            boolean failed,
            String lastStatus,
            Long lastFinishedMs) {
    }

    /** 该日质量检查信号；全表口径 logical_date=NULL 不并入任何一天。 */
    public record DqSignalView(
            String status,
            int checks,
            int failed) {
    }

    /** §4.4 对账：五个派生差额 + 两条恒等式残差 + 取消计数。 */
    public record ReconciliationView(
            long expected,
            long dupEvents,
            long movedOut,
            long cancelled,
            long lateMissing,
            long staleMissing,
            long staleRows,
            long goldOrderCntDelta,
            BigDecimal goldGmvDelta) {
    }
}
