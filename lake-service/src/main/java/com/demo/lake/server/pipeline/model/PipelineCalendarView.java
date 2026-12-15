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

    /**
     * ARRIVAL_DATE：按 arrived_ms 的**展示时区日期**（默认北京时间）聚合；days[] 仍按业务日。
     *
     * <p>到达日看的是「哪天到的」，跟页面显示的时刻同一个日界；业务日仍是 UTC 日标签。</p>
     */
    public record ArrivalKpiView(
            LocalDate date,
            long arrivedBytes,
            long arrivedFiles,
            int coveredBizDates) {
    }

    /**
     * 今日到达：按 arrived_ms 归集，不按业务日 logical_date 收窄。
     *
     * <p>「今日」的日界是展示时区的 00:00（默认北京时间），与 {@link ArrivalKpiView} 同口径，
     * 不是 UTC 日界——否则北京时间 00:00–08:00 会把「今天」算成昨天。</p>
     */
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
            /**
             * 这一天 bronze 事件来源的投递日（`source_dt`）旁注；正常与业务日 `date` 一致，
             * 对不齐时页面标黄。该日没有事件或对账查询不可用时为 null。
             */
            LocalDate sourceDt,
            boolean future,
            boolean expected,
            boolean overdue,
            List<CellView> cells,
            LatencyView latency,
            RunSignalView run,
            DqSignalView dq,
            ReconciliationView reconcile,
            CompletionView completion) {

        /** 兼容早期 P0-4 读取名；契约输出键是 reconcile。 */
        public ReconciliationView reconciliation() {
            return reconcile;
        }
    }

    /**
     * 这一天的「完成」：优先取首次完成记账（{@code ops.layer_progress}），没有记账时退回最近写入。
     *
     * <p>{@code basis} 必须原样传到页面上：<b>「首次完成」和「最近写入」是两个不同的承诺</b>，
     * 前者能回答「这天几点跑完、端到端用了多久」，后者只能回答「最后一次有人写它是几点」。
     * 把两者渲染成同一列同一句话，就是之前那张「整列都是 12-14 10:38」的看板在撒谎的方式。</p>
     *
     * <p>{@code layer} 是取到值的层：ADS 有记账就用 ADS，只有 DWD 就退回 DWD（与 cells 的降级顺序一致）。</p>
     */
    public record CompletionView(
            Long doneMs,
            String layer,
            String basis) {

        /** 首次完成记账（`ops.layer_progress` 里这一天的首条记录） */
        public static final String FIRST_DONE = "FIRST_DONE";
        /** DWD 没有记账时，由 silver 留存旧行的 `min(updated_at)` 推断的最早写入（弱于记账，不冒充首次完成） */
        public static final String EARLIEST_WRITE = "EARLIEST_WRITE";
        /** 没有记账，退回 `max(updated_at)`：含后来重算的时间 */
        public static final String LAST_WRITE = "LAST_WRITE";

        /** 这一天什么都读不到：不编一个时刻，也不谎称「最近写入」。 */
        public static CompletionView unknown() {
            return new CompletionView(null, null, null);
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
            Long lastUpdatedMs,
            /**
             * DWD/ADS 的落库时刻是哪种口径：{@code FIRST_DONE} 首次完成记账 /
             * {@code LAST_WRITE} 最近写入（含后来重算）。页面必须标出来，否则
             * 「写入 12-14 10:38」会被读成「这天 10:38 跑完」。
             */
            String lastWriteBasis,
            /**
             * 本层「第一次留下痕迹」的时刻：LANDING 首次到达、ODS 首次入湖、
             * DWD/ADS 首次完成；DWD 没有记账时若 silver 留存旧行则给出最早留存写入
             * （basis 标 EARLIEST_WRITE）。绝不拿最近写入冒充首次。
             */
            Long firstTimeMs,
            /** 本层「最近一次」的时刻：到达 / 入湖 / 写入，含重投与重算。 */
            Long lastTimeMs,
            /**
             * 可数的次数：LANDING = 看到过几批不同文件（按 arrived_ms 去重）、ODS = 入了几批、
             * DWD = silver 里留存的不同 updated_at 个数（MERGE 只更新变化行，是写入次数的下限）、
             * ADS = gold 能看到的写入时刻个数（首次完成记账与最近覆盖写不同为 2，相同/无记账为 1；
             * 中间次数被 INSERT OVERWRITE 抹掉，所以也只是下限）。
             */
            Integer rounds) {

        /** 未知格不把“没读到”渲染成“确实没有”。 */
        public static CellView unknown(PipelineLayer layer) {
            return new CellView(layer, PipelineStatus.UNKNOWN, null,
                    null, null, null, null, null, null, null,
                    null, null, null, null, null, null,
                    null, null, null, null, null,
                    null, null, null);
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
                    null,
                    null,
                    null, null, null);
        }
    }

    /**
     * 到达 → DWD / ADS 的数据派生耗时，不用 batch_runs.durationMs。
     *
     * <p>终点优先取 {@link DayView#completion()} 的首次完成记账；没有记账时退回最近写入（含重算时间）。</p>
     */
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
