package com.demo.lake.server.pipeline.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

/** POST /api/pipeline/calendar 的只读响应；每格状态见 PipelineStatus。 */
@Schema(name = "PipelineCalendarView",
        description = "到达与处理监控：业务日 × 四层的矩阵、KPI、对账与月历排版（只读，9 条查询派生，不落表）")
public record PipelineCalendarView(
        @Schema(description = "逻辑源名，如 orders；缺省取 lake.batch.ingest-source 的目录名")
        String source,
        @Schema(description = "查询起始业务日（UTC 日标签，YYYY-MM-DD）")
        LocalDate from,
        @Schema(description = "查询结束业务日（UTC 日标签）；缺省是展示时区的今天")
        LocalDate to,
        @Schema(description = "响应生成时刻（ISO-8601 绝对时刻；页面按北京时间渲染）")
        String generatedAt,
        @Schema(description = "生效的渲染视图 MATRIX / CALENDAR（生效值，不是请求原样回显：省略时按调用方角色取默认）")
        PipelineView view,
        @Schema(description = "本次没读到的层；空数组表示四层全部成功。QUERY_FAILED / QUERY_CANCELLED 的结果不进缓存")
        List<WarningView> warnings,
        @Schema(description = "KPI：today 按到达日归集、range 按业务日归集，两个作用域不能互相引用")
        KpiView kpi,
        @Schema(description = "逐业务日一行，按日期升序；cells 固定 LANDING→ODS→DWD→ADS 顺序")
        List<DayView> days,
        @Schema(description = "月历排版：days[] 的按周重排，窗口外为 null（不是 NO_DATA）")
        CalendarView calendar,
        @Schema(description = "有新数据但没有 readiness-scan 库存覆盖的业务日；判断数据是否到达依赖库存扫描，"
                + "页面要据此提醒先执行 readiness-scan 任务")
        List<ScanReminderView> scanReminders) {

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
    @Schema(description = "月历网格：周一对齐、周日收尾，窗口外格子为 null")
    public record CalendarView(
            @Schema(description = "第一格的日期（窗口起点所在周的周一）")
            LocalDate gridStart,
            @Schema(description = "最后一格的日期（窗口终点所在周的周日）")
            LocalDate gridEnd,
            @Schema(description = "每行固定 7 格（周一→周日），窗口外为 null——「这次没查」不能画成「确实没有」")
            List<List<CalendarDayView>> weeks) {
    }

    /**
     * 月历上的一天：只带「一眼要不要点进去」需要的信号。
     *
     * <p>完整字段在 `days[]` 与 {@code GET /api/pipeline/days/{date}}：月历格不放四层明细，
     * 那会把一张月历变成 31 张明细卡。</p>
     */
    @Schema(description = "月历格：只有状态色与三个角标，不含四层明细")
    public record CalendarDayView(
            @Schema(description = "业务日")
            LocalDate date,
            @Schema(description = "日级整体状态（四层的归约，与 kpi.range 同一套口径）")
            PipelineStatus status,
            @Schema(description = "未来日期：按 UTC 今天判（业务日 D 覆盖北京时间 D 08:00 → D+1 08:00）")
            boolean future,
            @Schema(description = "应到未到：到了期限 LANDING 仍不满足，且库存未过期")
            boolean overdue,
            @Schema(description = "该日落地目录的字节数（到达量，重投不变）；无库存行或读取失败时为 null")
            Long arrivedBytes,
            @Schema(description = "该日落地目录的 parquet 文件数（递归统计）；无库存行或读取失败时为 null")
            Long arrivedFiles,
            @Schema(description = "按 source_dt 的入湖行数；入湖账读不到时为 null")
            Long ingestRows,
            @Schema(description = "该日是否有失败的运行（信号，不覆盖数据状态）")
            boolean runFailed,
            @Schema(description = "DQ 信号 PASS / WARN / ERROR / NOT_CHECKED")
            String dqStatus,
            @Schema(description = "库存是否已过期（checked_ms 超过 2 × readiness-ttl-minutes）")
            Boolean stale) {
    }

    /**
     * 有新数据但缺少 readiness-scan 库存覆盖时的提醒。
     *
     * <p>页面的 LANDING 格完全由 {@code ops.data_readiness} 的 INVENTORY 行物化：没有扫描行时
     * 只能是 UNKNOWN（未扫描），但 bronze/silver/gold 里已有数据本身就是「数据到了」的证据。
     * 这时不能只把格子画成未知让运维猜，必须明确提醒先执行 readiness-scan 任务。</p>
     *
     * <p>两类触发：{@link #NOT_SCANNED} 该日完全没有 INVENTORY 行（或没有扫描时刻）；
     * {@link #NEW_DATA_AFTER_SCAN} 最近一次扫描早于该日入湖（新数据还没被扫到）。</p>
     */
    @Schema(description = "有新数据但 readiness-scan 未覆盖该日时的提醒；请先执行 readiness-scan 任务")
    public record ScanReminderView(
            @Schema(description = "业务日 dt（UTC 日标签）")
            LocalDate date,
            @Schema(description = "NOT_SCANNED（没有 INVENTORY 行或缺少扫描时刻）/ NEW_DATA_AFTER_SCAN（入湖晚于最近一次扫描）")
            String reason,
            @Schema(description = "最近一次库存扫描时刻（ISO-8601）；没有扫描行时为 null")
            String checkedAt,
            @Schema(description = "新数据证据时刻（epoch 毫秒）：目前取最近一次入湖时刻；无法比较时为 null")
            Long dataMs,
            @Schema(description = "已观测到的新数据量证据（如 bronze 入湖 1200 行、silver 1170 行）")
            String evidence,
            @Schema(description = "给用户看的提醒文本：判断数据是否到达依赖库存扫描，请先执行 readiness-scan 任务")
            String message) {

        /** 该日完全没有可用的 INVENTORY 行（未扫描或缺少扫描时刻）。 */
        public static final String NOT_SCANNED = "NOT_SCANNED";
        /** 该日有 INVENTORY 行，但最近一次扫描早于新数据入湖。 */
        public static final String NEW_DATA_AFTER_SCAN = "NEW_DATA_AFTER_SCAN";
    }

    /** 单个 warning 对应哪一层、稳定错误码与可读说明。 */
    @Schema(description = "本次查询里某一层的降级原因；页面顶部要显式列出，不能只写 console")
    public record WarningView(
            @Schema(description = "层 LANDING / ODS / DWD / ADS / RECONCILE / KPI / RUN / DQ / PROGRESS")
            String layer,
            @Schema(description = "QUERY_FAILED（读取失败）或 QUERY_CANCELLED（请求被取消，前端 10s 后补查）")
            String code,
            @Schema(description = "可读说明；不含 SQL 与凭据")
            String message) {
    }

    /** 四个 KPI 组；today 与 range 作用域不同，不能互相引用。 */
    @Schema(description = "四张 KPI 卡 + 运行中数量 + 库存新鲜度 + 到达日归集")
    public record KpiView(
            @Schema(description = "今日到达：按 arrived_ms 归集（展示时区日界），不按业务日收窄")
            TodayKpiView today,
            @Schema(description = "区间聚合：按业务日 dt 归集，五计数闭合等于 bizDates")
            RangeKpiView range,
            @Schema(description = "此刻在跑的作业数（服务状态库的 QUEUED+RUNNING，不来自湖表）")
            long running,
            @Schema(description = "本次查询窗口内库存的扫描新鲜度（不是全表最新扫描时间）")
            ScanView scan,
            @Schema(description = "按到达日（展示时区）归集的到达量；仅 axis=ARRIVAL_DATE 时非空，BIZ_DATE 输出 []")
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
    @Schema(description = "到达日归集：同一批 cells 的另一种分组，不改 days[] 与任何 KPI")
    public record ArrivalKpiView(
            @Schema(description = "到达日（展示时区日期，默认北京时间）")
            LocalDate date,
            @Schema(description = "这一天到达的业务日目录字节数之和（目录当前大小，不是新增字节）")
            long arrivedBytes,
            @Schema(description = "这一天到达的文件数之和")
            long arrivedFiles,
            @Schema(description = "这一天到达覆盖了几个业务日（>1 说明有迟到批次）")
            int coveredBizDates) {
    }

    /**
     * 今日到达：按 arrived_ms 归集，不按业务日 logical_date 收窄。
     *
     * <p>「今日」的日界是展示时区的 00:00（默认北京时间），与 {@link ArrivalKpiView} 同口径，
     * 不是 UTC 日界——否则北京时间 00:00–08:00 会把「今天」算成昨天。</p>
     */
    @Schema(description = "今日到达（展示时区日界）：查历史区间时仍返回今天真实值，不能从窗口结果里算")
    public record TodayKpiView(
            @Schema(description = "今日到达的字节数之和（目录当前大小，重投不重复计数；与存储账单不对齐是正常的）")
            long arrivedBytes,
            @Schema(description = "今日到达的文件数之和")
            long arrivedFiles,
            @Schema(description = "今日到达覆盖了几个业务日；长期是 1，跳到 2 以上说明有迟到批次")
            int coveredBizDates,
            @Schema(description = "字节环比昨日百分比；昨日为 0 时为 null。只对 bytes 算——ingestRows 重投会翻倍")
            Double deltaPctVsYesterday,
            @Schema(description = "环比基准，固定 BYTES")
            String deltaBasis) {
    }

    /** 区间内按业务日 dt 归集的五个闭合计数 + 失败/到期日数。 */
    @Schema(description = "区间聚合（按业务日）：五个计数必须闭合等于 bizDates")
    public record RangeKpiView(
            @Schema(description = "区间内的业务日数 = days.length")
            int bizDates,
            @Schema(description = "四层全 OK 的日数")
            int done,
            @Schema(description = "无 MISSING 但有 PARTIAL 的日数")
            int partial,
            @Schema(description = "任一层 MISSING 的日数")
            int missing,
            @Schema(description = "四层全 NO_DATA 的日数")
            int noData,
            @Schema(description = "含 UNKNOWN 且不属以上（未扫描 / 读不到）的日数")
            int unknown,
            @Schema(description = "有失败运行的日数（信号，不覆盖数据状态）")
            int failedRunDays,
            @Schema(description = "应到未到的日数（到期且 LANDING 不满足；库存过期时不判）")
            int overdue) {
    }

    /** readiness-scan 库存新鲜度。 */
    @Schema(description = "库存新鲜度：只回答「这个查询窗口的库存是哪批扫的」")
    public record ScanView(
            @Schema(description = "窗口内 INVENTORY 行的最新 checked_ms（ISO-8601）；窗口内没有库存行时为 null")
            String lastScannedAt,
            @Schema(description = "是否过期：最新 checked_ms 超过 2 × readiness-ttl-minutes（默认 6 小时）")
            boolean stale) {
    }

    /** 一个业务日；cells 固定 LANDING/ODS/DWD/ADS 顺序。 */
    @Schema(description = "一个业务日的四层状态与信号；日级标记不与 cells[].status 混用")
    public record DayView(
            @Schema(description = "业务日 dt（UTC 日标签）")
            LocalDate date,
            @Schema(description = "这一天 bronze 事件占比最高的投递日 source_dt：正常等于 date，对不齐时页面标黄；"
                    + "该日无事件或对账查询不可用时为 null")
            LocalDate sourceDt,
            @Schema(description = "未来日期（按 UTC 今天判）；各层查询成功且无行时返回 NO_DATA 计入 kpi.range，并由前端灰掉")
            boolean future,
            @Schema(description = "期限已过（D+1 arrival-deadline-hour UTC）；-1 时恒为 false")
            boolean expected,
            @Schema(description = "应到未到：expected 且库存未过期，且 LANDING 为 NO_DATA/MISSING 或 ready!=true")
            boolean overdue,
            @Schema(description = "固定 LANDING→ODS→DWD→ADS 四格；不适用的字段为 null")
            List<CellView> cells,
            @Schema(description = "耗时：累计（到达 → 各层）+ 分段（ODS→DWD、DWD→ADS）；终点优先取首次完成记账")
            LatencyView latency,
            @Schema(description = "运行记录信号（旁证）：run 的 logical_date 是运行日，不是被写的那一天")
            RunSignalView run,
            @Schema(description = "质量信号（旁证）：每项只算最近一次观测")
            DqSignalView dq,
            @Schema(description = "跨层对账；查询失败或该日窗口内没有事件归属时为 null（不给全 0 对象）")
            ReconciliationView reconcile,
            @Schema(description = "这一天的完成时刻及口径（首次完成 / 最早留存写入 / 最近写入）")
            CompletionView completion) {

        /** 兼容早期 P0-4 读取名；契约输出键是 reconcile。 */
        public ReconciliationView reconciliation() {
            return reconcile;
        }
    }

    /**
     * 这一天的「完成」：优先取写入账本（{@code ops.layer_writes}）里的首次完成，没有记账时退回最近写入。
     *
     * <p>{@code basis} 必须原样传到页面上：<b>「首次完成」和「最近写入」是两个不同的承诺</b>，
     * 前者能回答「这天几点跑完、端到端用了多久」，后者只能回答「最后一次有人写它是几点」。
     * 把两者渲染成同一列同一句话，就是之前那张「整列都是 12-14 10:38」的看板在撒谎的方式。</p>
     *
     * <p>{@code layer} 是取到值的层：ADS 有记账就用 ADS，只有 DWD 就退回 DWD（与 cells 的降级顺序一致）。</p>
     */
    @Schema(description = "完成时刻与口径：FIRST_DONE / EARLIEST_WRITE / LAST_WRITE，页面必须按 basis 换词")
    public record CompletionView(
            @Schema(description = "完成时刻（epoch 毫秒，绝对时刻）；读不到时为 null，不编时刻")
            Long doneMs,
            @Schema(description = "取到值的层 ADS / DWD；都读不到时为 null")
            String layer,
            @Schema(description = "FIRST_DONE 首次完成记账 / EARLIEST_WRITE 最早留存写入（仅 DWD 可推断）/ LAST_WRITE 最近写入；"
                    + "null 表示这一天什么都读不到")
            String basis) {

        /** 首次完成记账（`ops.layer_writes` 里这一天的首条 first_done=true 记录） */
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
    @Schema(description = "一层的当日事实；不适用本层的字段一律 null——「没读到」不能渲染成「确实没有」")
    public record CellView(
            @Schema(description = "层 LANDING / ODS / DWD / ADS")
            PipelineLayer layer,
            @Schema(description = "本层状态 UNKNOWN / NO_DATA / MISSING / PARTIAL / OK（判定优先级见 §4.3）")
            PipelineStatus status,
            @Schema(description = "LANDING 未就绪或读取失败的原因（如「落地分区不存在」「读取落地区失败: …」）；"
                    + "读取失败由原库存行 ready=false 且 bytes IS NULL 判定，按写入契约此时本字段以「读取落地区失败」开头；"
                    + "UNKNOWN 且非空表示读取失败（前端据此区分），null 表示未扫描/查询失败")
            String reason,
            @Schema(description = "LANDING：落地区该目录下 parquet 文件数（递归；与 ingest 读取口径一致）；"
                    + "无库存行或读取失败时为 null，不伪造 0")
            Long files,
            @Schema(description = "LANDING：这些文件的字节数之和（到达量，重投不变）；无库存行或读取失败时为 null")
            Long bytes,
            @Schema(description = "LANDING：目录存在且文件数达到 platform.readiness.min-files；"
                    + "无库存行或读取失败时为 null")
            Boolean ready,
            @Schema(description = "LANDING：最近一次库存扫描看到的到达时刻（_SUCCESS 的 mtime，缺失时取最新 parquet 的 mtime）")
            Long arrivedMs,
            @Schema(description = "LANDING：arrivedMs 取自什么 SUCCESS_MARKER / FILE_MTIME；FILE_MTIME 时页面标「参考」")
            String arrivalBasis,
            @Schema(description = "LANDING：这条库存的扫描时刻（ISO-8601 绝对时刻）")
            String checkedAt,
            @Schema(description = "LANDING：库存是否过期（checked_ms 超过 2 × readiness-ttl-minutes）")
            Boolean stale,
            @Schema(description = "ODS：按 source_dt 的入湖行数（投递量，重投会翻倍，不能做环比）")
            Long ingestRows,
            @Schema(description = "ODS：count(DISTINCT run_id)，>1 即重投过")
            Long batches,
            @Schema(description = "ODS：按 event_time 的业务日行数；对账查询读不到时为 null")
            Long bizRows,
            @Schema(description = "ODS：业务日口径的去重订单数；对账查询读不到时为 null")
            Long distinctOrders,
            @Schema(description = "ODS：最后一次写这一天的 ingest 运行 ID")
            String lastRunId,
            @Schema(description = "ODS：最后一次入湖时刻（epoch 毫秒）")
            Long lastIngestMs,
            @Schema(description = "DWD/ADS：本层当日行数；本层查询（silver/gold）读不到时为 null，"
                    + "仅对账失败时照常保留")
            Long rows,
            @Schema(description = "ADS：sum(order_cnt)，等于 DWD 行数减 CANCELLED；gold 查询读不到时为 null")
            Long orderCnt,
            @Schema(description = "ADS：sum(gmv)，与 silver 非取消金额之和留 0.01 容差；gold 查询读不到时为 null")
            BigDecimal gmv,
            @Schema(description = "DWD/ADS：口径对应的时刻——有记账是首次完成，DWD 无记账是最早留存写入，"
                    + "ADS 无记账是最近写入；silver/gold 对账任一缺失时仍保留已读到的写入事实")
            Long lastUpdatedMs,
            @Schema(description = "DWD/ADS：lastUpdatedMs 的口径 FIRST_DONE / EARLIEST_WRITE / LAST_WRITE")
            String lastWriteBasis,
            @Schema(description = "本层「第一次留下痕迹」的时刻：LANDING 首次到达、ODS 首次入湖、DWD/ADS 首次完成；"
                    + "DWD 无记账时若有旧行可推断则给最早留存写入（basis=EARLIEST_WRITE）")
            Long firstTimeMs,
            @Schema(description = "本层「最近一次」的时刻：到达 / 入湖 / 写入，含重投与重算")
            Long lastTimeMs,
            @Schema(description = "可数的次数（下限）：LANDING 看到过几批不同文件（按 arrived_ms 去重）、ODS 入了几批、"
                    + "DWD 取留存不同 updated_at 数与账本事件数的较大值、ADS 取账本事件数加不在同一秒窗内的"
                    + "最近覆盖写；不同来源不按精确时刻取并集")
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
     * 到达 → 各层写入的耗时，不用 batch_runs.durationMs。
     *
     * <p>累计口径（{@code arriveTo*}）起点是<b>首次到达</b>（不是最近一次到达），终点优先取首次完成记账；
     * 分段口径（{@code odsToDwdMs} / {@code dwdToAdsMs}）是相邻两层写入时刻之差，三段相加即端到端
     * （到达 → ADS 写入）。任一端缺失或终点早于起点时给 null，不给负数。</p>
     */
    @Schema(description = "耗时：累计口径（首次到达 → 各层完成）+ 分段口径（ODS→DWD、DWD→ADS），口径见 completion.basis")
    public record LatencyView(
            @Schema(description = "首次到达 → ODS 首批入湖（毫秒）；入湖账读不到或首批入湖早于到达时为 null")
            Long arriveToOdsMs,
            @Schema(description = "首次到达 → DWD 完成（毫秒）；最早留存写入早于到达时取到达后的第一笔写入，读不到或到达后无写入时为 null")
            Long arriveToDwdMs,
            @Schema(description = "首次到达 → ADS 完成（毫秒）；ADS 没有时退回 DWD 的时刻")
            Long arriveToAdsMs,
            @Schema(description = "ODS 首批入湖 → DWD 完成（毫秒）；任一端缺失或 DWD 早于入湖时为 null")
            Long odsToDwdMs,
            @Schema(description = "DWD 完成 → ADS 完成（毫秒）；任一端缺失或 ADS 早于 DWD 时为 null")
            Long dwdToAdsMs) {
    }

    /** 该日运行记录信号；不覆盖数据状态。 */
    @Schema(description = "运行记录信号（旁证）：ops.batch_runs 只落终态，logical_date 是运行日而非被写日")
    public record RunSignalView(
            @Schema(description = "该 logical_date 的运行条数（含 init / maintain 等非写链路作业）")
            int count,
            @Schema(description = "是否有非 SUCCEEDED 的运行；只是角标，不覆盖数据状态")
            boolean failed,
            @Schema(description = "最后一次开始的运行的状态；无运行时为 null")
            String lastStatus,
            @Schema(description = "最后一次开始的运行的结束时刻（epoch 毫秒）")
            Long lastFinishedMs) {
    }

    /** 该日质量检查信号；全表口径 logical_date=NULL 不并入任何一天。 */
    @Schema(description = "质量信号：每项只算最近一次观测，checks 是检查项数不是行数")
    public record DqSignalView(
            @Schema(description = "PASS / WARN（有失败项但全是 WARN）/ ERROR（有 ERROR 失败项）/ NOT_CHECKED（该日没有检查行）")
            String status,
            @Schema(description = "检查项数（同一项多轮运行只算一项）")
            int checks,
            @Schema(description = "失败项数（同上，按项计）")
            int failed) {
    }

    /** §4.4 对账：五个派生差额 + 两条恒等式残差 + 取消计数。 */
    @Schema(description = "跨层对账：两条恒等式残差为红、staleMissing 为红，其余是灰色解释项")
    public record ReconciliationView(
            @Schema(description = "E：最新事件落在本日的订单数")
            long expected,
            @Schema(description = "B_biz - O：同日同订单的多条事件（灰色，不参与配色）")
            long dupEvents,
            @Schema(description = "跨日搬出与搬行（正常 upsert，灰色）：本日有事件但最新事件在别日，"
                    + "以及最新事件搬入本日但 silver 行仍停在相邻日（crossDayMove）")
            long movedOut,
            @Schema(description = "本日 silver 里 CANCELLED 的行数")
            long cancelled,
            @Schema(description = "最新事件在本日、但到得比上次处理晚（正常迟到；超过宽限期才转黄）")
            long lateMissing,
            @Schema(description = "最新事件在本日、且到得不晚却没进 silver（silver 里也没有该订单的任何日期行）："
                    + "该处理却没处理，红色；跨日搬行计入 movedOut，不在此列")
            long staleMissing,
            @Schema(description = "silver 有行但该订单最新事件已不在本日（下次 transform 自动消失，灰色）")
            long staleRows,
            @Schema(description = "恒等式 1 残差：G_cnt - (S - S_cancel)，非 0 为红")
            long goldOrderCntDelta,
            @Schema(description = "恒等式 2 残差：G_gmv - S_gmv，绝对值超过 0.01 为红")
            BigDecimal goldGmvDelta) {
    }
}
