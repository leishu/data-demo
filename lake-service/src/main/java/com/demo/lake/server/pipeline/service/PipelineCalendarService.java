package com.demo.lake.server.pipeline.service;

import com.demo.lake.common.catalog.IngestSql;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.pipeline.PipelineLimits;
import com.demo.lake.server.batch.service.ReadinessService;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.pipeline.model.PipelineAxis;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CalendarDayView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CompletionView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DqSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.KpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.LatencyView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RangeKpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ReconciliationView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RunSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanReminderView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.TodayKpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.WarningView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineBronzeBatchView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineDqCheckView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineLandingScanView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineLayerWriteView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineRunView;
import com.demo.lake.server.pipeline.model.PipelineLayer;
import com.demo.lake.server.pipeline.model.PipelineQueryKind;
import com.demo.lake.server.pipeline.model.PipelineStatus;
import com.demo.lake.server.pipeline.model.PipelineView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Date;
import java.time.Clock;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/** P0-3：从 LANDING/ODS/DWD/ADS + RUN/DQ 派生日期 × 层矩阵；只读、短 TTL、单飞。 */
@Service
@Slf4j
public class PipelineCalendarService {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final BigDecimal GMV_TOLERANCE = BigDecimal.valueOf(0.01);
    private static final String NOT_CHECKED = "NOT_CHECKED";
    /**
     * 跨来源写入时刻的匹配窗：同一次写入在 silver/gold 的 {@code updated_at}（Trino 毫秒换算）
     * 与账本 {@code written_ms}（Spark 侧）之间可能差 1ms/跨秒；不设窗按精确值取并集会一次变两次。
     * 同窗内的两个时刻按同一次写入对待——写入次数是下限，宁少不多。
     */
    private static final long WRITE_MOMENT_MATCH_WINDOW_MS = 1_000L;
    /** 缓存条目上限：区间/源都是用户可选的，不设上限就是一条只增不减的内存 */
    private static final int CACHE_MAX_ENTRIES = 32;
    /**
     * 单日抽屉往前多看几天。
     *
     * <p>对账的 {@code E(D)} 是「订单的<b>最新事件</b>落在 D」（§4.4）。单日窗口里「当天最新」会被当成
     * 「全局最新」，把次日以后被新事件搬走的订单误算成 {@code lateMissing}：同一天就是抽屉报
     * {@code PARTIAL} + 一条回填命令、而矩阵报 {@code OK}（§6.2 的抽屉与 §6.1 的表关于同一天自相矛盾）。
     * 一周的「右侧看穿」足够覆盖正常的搬日与退款（迟到宽限默认 D+2 当天仍灰、D+3 起转黄），
     * 成本与 14 天矩阵同量级。</p>
     */
    private static final int DRAWER_LOOKAHEAD_DAYS = 7;
    /**
     * 对账事件窗口相对展示窗口末日的看穿天数（排他上界）：D+7 看穿 + 2 天缓冲。
     * 矩阵与单日抽屉必须用同一个常量，否则同一天会出现矩阵 PARTIAL、抽屉 OK。
     */
    private static final int RECONCILE_LOOKAHEAD_DAYS = DRAWER_LOOKAHEAD_DAYS + 2;
    /**
     * 展示时区（默认北京时间，UTC+8）：只用于「人看的今天」和「哪天到的」这类按日界切分的地方，
     * 即缺省窗口的 {@code to}、{@code kpi.today} 的日界、{@code kpi.arrivalDays} 的归集日。
     *
     * <p><b>不改数据契约</b>：湖表分区 {@code dt}/{@code source_dt}、业务日、到期期限仍是 UTC
     * （{@code platform.spark.timezone=UTC}、{@code arrival-deadline-hour} 按 UTC 小时配）。
     * 取值来自 {@link PlatformConfig#displayZone()}（默认 {@code Asia/Shanghai}），全仓只有那一个定义。
     * 「业务日 D」覆盖北京时间 D 08:00 → D+1 08:00，所以 {@code future} 仍按 UTC 今天判：
     * 北京 08:00 前，北京时间今天这一天的业务日事实上还没开始，标「未来」比标「未扫描」诚实
     * （后者会被计入「有缺口」，每天凌晨造一次假告警）。见 {@code PIPELINE_CALENDAR_DESIGN.md} §12.10。</p>
     *
     * <p>前端不再自己硬编码偏移量：{@code GET /api/config} 的 {@code display.offsetMinutes}
     * 就是这里算出来的值（{@code TIME_SEMANTICS.md} 规则 6），两边不会再各自漂。</p>
     */
    private final ZoneId displayZone;

    /**
     * 落地库存：每天取「最近一次扫描」那一行给当前事实（文件数/字节/是否就绪），
     * 同时把「这批文件被看到过几次、最早一次是哪批」聚合出来。
     *
     * <p>{@code ops.data_readiness} 是纯 append：每次扫描一行，同一业务日的同一批文件会反复出现。
     * 只取 rn=1 只能回答「最后看到的文件是什么时候的」，回答不了「这批数据到底到过几次」——
     * 而重投正是要看的现象。{@code arrival_count} 按 {@code arrived_ms} 去重计数：同一批文件
     * 被扫多次 {@code arrived_ms} 不变，真重投（文件 mtime 变了）才 +1。</p>
     */
    private static final String LANDING_SQL = """
            WITH filtered AS (
              SELECT logical_date, ready, reason, file_count, bytes, arrived_ms, arrival_basis,
                     checked_ms, run_id
              FROM %s
              WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date BETWEEN ? AND ?
            ),
            ranked AS (
              SELECT *, row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
              FROM filtered
            ),
            agg AS (
              SELECT logical_date,
                     min(arrived_ms) AS first_arrived_ms,
                     count(DISTINCT arrived_ms) AS arrival_count
              FROM filtered
              WHERE arrived_ms IS NOT NULL
              GROUP BY logical_date
            )
            SELECT r.logical_date, r.ready, r.reason, r.file_count, r.bytes, r.arrived_ms,
                   r.arrival_basis, r.checked_ms, r.run_id,
                   a.first_arrived_ms, a.arrival_count
            FROM ranked r
            LEFT JOIN agg a ON a.logical_date = r.logical_date
            WHERE r.rn = 1
            ORDER BY r.logical_date
            """;

    /**
     * KPI 今日/昨日到达：按 {@code arrived_ms} 归集，<b>不按 {@code logical_date} 收窄</b>——
     * 今天到的可能是历史业务日，所以这条查询会扫整张库存表（按业务日取最新扫描行后再过滤到达时刻）。
     * 表规模靠 {@code retention} 按 {@code checked_ms} 保留最近 30 天控制（§5.6 / §6.4）。
     */
    private static final String TODAY_ARRIVED_SQL = """
            WITH latest AS (
              SELECT logical_date, bytes, file_count, arrived_ms,
                     row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
              FROM %s
              WHERE source = ? AND check_kind = 'INVENTORY'
            ),
            inventory AS (
              SELECT logical_date, bytes, file_count, arrived_ms FROM latest WHERE rn = 1
            )
            SELECT 'today' AS period,
                   coalesce(sum(bytes), 0) AS arrived_bytes,
                   coalesce(sum(file_count), 0) AS arrived_files,
                   count(DISTINCT logical_date) AS covered_biz_dates
            FROM inventory
            WHERE arrived_ms >= ? AND arrived_ms < ?
            UNION ALL
            SELECT 'yesterday' AS period,
                   coalesce(sum(bytes), 0) AS arrived_bytes,
                   coalesce(sum(file_count), 0) AS arrived_files,
                   count(DISTINCT logical_date) AS covered_biz_dates
            FROM inventory
            WHERE arrived_ms >= ? AND arrived_ms < ?
            ORDER BY period
            """;

    /**
     * 入湖账按投递日（{@code source_dt}）汇总；窗口内的行按日期进矩阵，{@code source_dt IS NULL}
     * 的历史行不能被 BETWEEN 过滤掉——它在抽屉里单独列为「未归属 N 行」，不并进任何一天（§12.9）。
     */
    private static final String ODS_SOURCE_DT_SQL = """
            SELECT source_dt AS dt,
                   row_cnt AS ingest_rows,
                   batch_cnt AS batches,
                   CAST(floor(to_unixtime(first_ingest) * 1000) AS BIGINT) AS first_ingest_ms,
                   CAST(floor(to_unixtime(last_ingest) * 1000) AS BIGINT) AS last_ingest_ms,
                   last_run_id
            FROM (%s) AS accounting
            WHERE source_dt IS NULL OR source_dt BETWEEN ? AND ?
            ORDER BY source_dt NULLS LAST
            """;

    /**
     * 业务日口径 + 跨层对账 + 该业务日的事件来源投递日（{@code source_dt} 旁注，§7.2）。
     *
     * <p>{@code source_dt} 取本日事件里<b>占比最高</b>的那个投递日（众数），不是 {@code min}：
     * 每一天都会混进几条「早到」事件（落在前一天的投递目录里），真实夹具上是每天 4–8 条，
     * 而 {@code min} 会稳定取到 {@code D-1}，让页面每一天都标黄——正好是这条旁注要避免的噪声。
     * 众数在「整批数据来自另一天的投递目录」（真正对不齐）时仍会翻到那一天，信号不丢。</p>
     *
     * <p>并列时取<b>最早的投递日</b>（{@code row_number() OVER (PARTITION BY dt ORDER BY n DESC, source_dt ASC)}
     * 取 {@code rn = 1}）：原来的 {@code max_by(source_dt, n)} 在计数并列时结果不确定，
     * 同一天两次请求可能给不同的 {@code sourceDt}，旁注会随机标黄。</p>
     *
     * <p>{@code source_dt IS NOT NULL}：迁移前的历史行没有投递日，不参与众数统计，
     * 避免无投递日的历史行混进分组里。</p>
     *
     * <p><b>先按 {@code dt} 聚合再 LEFT JOIN</b>：如果直接拿 {@code biz LEFT JOIN joined} 再
     * {@code sum(CASE ...)}，某业务日的订单最新事件全部落在别的日期时 {@code joined} 没有匹配行，
     * LEFT JOIN 补出的全 NULL 扩展行会被 CASE 当成「未进 silver」计成 {@code late_missing=1}。
     * 聚合子查询 + {@code coalesce} 让「当天没有最新事件可对」明确落到 0。</p>
     *
     * <p><b>跨日搬行不算残差</b>：silver 按 {@code order_id} 全局 upsert，同一订单只有一行。
     * 当最新事件因跨零点退款/取消从 D-1 搬到 D、而 silver 行还停在 {@code dt=D-1} 时，
     * silver 里没有 {@code dt=D} 的行（{@code silver_order IS NULL}），但按 {@code order_id}
     * 查 silver 任意日是有行的（{@code silver_any IS NOT NULL}）。这是正常的跨日搬行，
     * 下一次包含两日的 daily transform 会自动把它搬过来，不该判「该处理却没处理」的红色
     * {@code stale_missing}。因此 {@code late_missing}/{@code stale_missing} 都要求
     * {@code silver_any IS NULL}（silver 里根本没有这个订单），跨日搬行单独计为
     * {@code cross_day_move}，并在 {@link #reconciliation} 里并入灰色 {@code movedOut}。</p>
     */
    private static final String RECONCILE_SQL = """
            WITH ev AS (
              SELECT order_id, event_time, ingest_time, source_dt, CAST(event_time AS DATE) AS dt
              FROM %s
              WHERE event_time >= CAST(? AS TIMESTAMP) AND event_time < CAST(? AS TIMESTAMP)
            ),
            ranked AS (
              SELECT order_id, dt, ingest_time,
                     row_number() OVER (PARTITION BY order_id ORDER BY event_time DESC, ingest_time DESC) AS rn
              FROM ev
            ),
            latest AS (SELECT order_id, dt, ingest_time FROM ranked WHERE rn = 1),
            biz  AS (
              SELECT dt, count(*) AS biz_rows, count(DISTINCT order_id) AS distinct_orders
              FROM ev
              WHERE dt BETWEEN ? AND ?
              GROUP BY dt
            ),
            delivered AS (
              SELECT dt, source_dt, count(*) AS n
              FROM ev
              WHERE source_dt IS NOT NULL
              GROUP BY dt, source_dt
            ),
            dominant_ranked AS (
              SELECT dt, source_dt,
                     row_number() OVER (PARTITION BY dt ORDER BY n DESC, source_dt ASC) AS rn
              FROM delivered
            ),
            dominant AS (
              SELECT dt, source_dt FROM dominant_ranked WHERE rn = 1
            ),
            joined AS (
              SELECT l.dt, l.order_id, l.ingest_time, t.last_processed,
                     s.order_id AS silver_order, sa.order_id AS silver_any
              FROM latest l
              LEFT JOIN %s s ON s.order_id = l.order_id AND s.dt = l.dt
              LEFT JOIN (SELECT DISTINCT order_id FROM %s) sa ON sa.order_id = l.order_id
              LEFT JOIN (
                SELECT dt, max(updated_at) AS last_processed FROM %s
                WHERE dt BETWEEN ? AND ? GROUP BY dt
              ) t ON t.dt = l.dt
            ),
            joined_agg AS (
              SELECT dt,
                     count(order_id) AS expected,
                     count(silver_order) AS in_silver_same_day,
                     sum(CASE WHEN silver_order IS NULL AND silver_any IS NULL
                               AND (last_processed IS NULL OR ingest_time > last_processed)
                              THEN 1 ELSE 0 END) AS late_missing,
                     sum(CASE WHEN silver_order IS NULL AND silver_any IS NULL
                               AND last_processed IS NOT NULL AND ingest_time <= last_processed
                              THEN 1 ELSE 0 END) AS stale_missing,
                     sum(CASE WHEN silver_order IS NULL AND silver_any IS NOT NULL
                              THEN 1 ELSE 0 END) AS cross_day_move
              FROM joined
              GROUP BY dt
            )
            SELECT b.dt, b.biz_rows, b.distinct_orders,
                   coalesce(j.expected, 0) AS expected,
                   coalesce(j.in_silver_same_day, 0) AS in_silver_same_day,
                   coalesce(j.late_missing, 0) AS late_missing,
                   coalesce(j.stale_missing, 0) AS stale_missing,
                   d.source_dt,
                   coalesce(j.cross_day_move, 0) AS cross_day_move
            FROM biz b
            LEFT JOIN joined_agg j ON j.dt = b.dt
            LEFT JOIN dominant d ON d.dt = b.dt
            ORDER BY 1
            """;

    private static final String SILVER_SQL = """
            SELECT dt,
                   count(*) AS row_cnt,
                   sum(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
                   sum(CASE WHEN status <> 'CANCELLED' THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END) AS silver_gmv,
                   CAST(floor(to_unixtime(max(updated_at)) * 1000) AS BIGINT) AS last_updated_ms,
                   CAST(floor(to_unixtime(min(updated_at)) * 1000) AS BIGINT) AS first_updated_ms,
                   count(DISTINCT updated_at) AS write_rounds
            FROM %s
            WHERE dt BETWEEN ? AND ?
            GROUP BY dt
            ORDER BY dt
            """;

    private static final String GOLD_SQL = """
            SELECT dt,
                   count(*) AS row_cnt,
                   sum(order_cnt) AS order_cnt,
                   sum(gmv) AS gmv,
                   CAST(floor(to_unixtime(max(updated_at)) * 1000) AS BIGINT) AS last_updated_ms
            FROM %s
            WHERE dt BETWEEN ? AND ?
            GROUP BY dt
            ORDER BY dt
            """;

    private static final String RUNS_SQL = """
            SELECT logical_date, run_id, job, status, exit_code, failure_class,
                   started_ms, finished_ms, duration_ms, message
            FROM %s
            WHERE logical_date BETWEEN ? AND ?
            ORDER BY started_ms
            """;

    private static final String DQ_SQL = """
            SELECT logical_date, run_id, "check", severity, observed, threshold, detail, checked_ms
            FROM %s
            WHERE logical_date BETWEEN ? AND ?
            ORDER BY checked_ms
            """;

    /**
     * 写入账本：一行一次实际写入 (业务日, 层, 运行)，带 {@code first_done} 标记。
     * 没有事件的历史日（账本启用之前就已处理完、之后也没再写过）退回 {@code updated_at} 推断，
     * 并如实标注；首次完成优先取 {@code first_done=true} 的最早事件（§4.7 / §7.2）。
     */
    private static final String PROGRESS_SQL = """
            SELECT logical_date, layer, first_done, written_ms, run_id
            FROM %s
            WHERE logical_date BETWEEN ? AND ?
            ORDER BY logical_date, written_ms, run_id
            """;

    /**
     * 单日的全部库存扫描行。{@code ops.data_readiness} 是 append-only：每次扫描一行，
     * 所以这里就是「这批数据被看到过几次、每次看到多少文件」的原始记录。
     *
     * <p>与 {@code LANDING_SQL} 只取 {@code rn=1} 相反，这张表要的就是全部行——
     * 重投在库存侧的唯一证据就是同一 {@code logical_date} 出现多个不同的 {@code arrived_ms}。</p>
     *
     * <p><b>行身份是扫描，不是到达</b>：{@code run_id} 是写下这一行的 readiness-scan 批次，
     * {@code arrived_ms} 只是那次扫描读到的 {@code _SUCCESS}/parquet mtime。同一批文件被扫 N 次
     * 就是 N 行；两次扫描之间的重投会被新 mtime 顶掉，表里没有中间态。所以接口给原始扫描行，
     * 页面按 {@code arrivedMs} 聚成「到达批次」——同一批多次扫描只算一批。任何调用方都不要把
     * 行数当成到达次数：它是「不同 arrived_ms 个数」的下限。</p>
     */
    private static final String LANDING_SCANS_SQL = """
            SELECT checked_ms, arrived_ms, file_count, bytes, ready, reason, run_id
            FROM %s
            WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date = ?
            ORDER BY checked_ms, run_id
            """;

    /**
     * 按 {@code run_id, source_dt} 分组的**本业务日**入湖明细：一个 run 对本业务日的写入就是一行。
     *
     * <p>过滤按业务日 {@code event_time ∈ [D, D+1)}，不是按投递日 {@code source_dt = D}：
     * 本业务日的 bronze 事件可能来自多个投递目录（前一天早到、当天主批、后续投递的迟到事件）。
     * 只查 {@code source_dt = D} 会把后续批次带进来的迟到事件藏掉，页面只剩「1 批」，
     * 对不上跨层对账里的 {@code lateMissing}。{@code source_dt IS NULL} 的迁移前历史行不归属
     * 任何一天，仍单独由 {@code unattributedBronzeRows} 给出，不并进本表。</p>
     *
     * <p>{@code min/max(ingest_time)} 在同一个 run 内<b>必然相等</b>：{@code IngestJob} 一次运行
     * 只发一条 {@code INSERT INTO bronze ... SELECT ..., CURRENT_TIMESTAMP()}，Spark 的
     * {@code current_timestamp()} 在整条 query 内取同一个 query-start 时刻。所以这两列不是
     * 「这批写了多久」，页面只显示一个「入湖时刻」；重投的轮数由 {@code run_id} 的个数给出。</p>
     */
    private static final String BRONZE_BATCHES_SQL = """
            SELECT run_id,
                   source_dt,
                   count(*) AS row_cnt,
                   CAST(floor(to_unixtime(min(ingest_time)) * 1000) AS BIGINT) AS first_ingest_ms,
                   CAST(floor(to_unixtime(max(ingest_time)) * 1000) AS BIGINT) AS last_ingest_ms
            FROM %s
            WHERE event_time >= CAST(? AS TIMESTAMP) AND event_time < CAST(? AS TIMESTAMP)
              AND source_dt IS NOT NULL
            GROUP BY run_id, source_dt
            ORDER BY min(ingest_time), run_id
            """;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final RunStateStore runStateStore;
    private final Clock clock;

    private final ConcurrentHashMap<CacheKey, CacheEntry> cache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<CacheKey, CompletableFuture<PipelineCalendarView>> inFlight =
            new ConcurrentHashMap<>();
    /** 作业结束触发失效；在途加载完成时若代数变了就不能写回缓存（避免把旧库存盖回新结果）。 */
    private final AtomicLong cacheGeneration = new AtomicLong();

    @Autowired
    public PipelineCalendarService(
            QueryService queryService,
            PlatformConfig platformConfig,
            LakeProperties properties,
            RunStateStore runStateStore) {
        this(queryService, platformConfig, properties, runStateStore, Clock.systemUTC());
    }

    PipelineCalendarService(
            QueryService queryService,
            PlatformConfig platformConfig,
            LakeProperties properties,
            RunStateStore runStateStore,
            Clock clock) {
        this.queryService = queryService;
        this.platformConfig = platformConfig;
        this.properties = properties;
        this.runStateStore = runStateStore;
        this.clock = clock;
        this.displayZone = platformConfig.displayZone();
    }

    /** 查询区间；from/to/source/axis 均可省略，默认近 14 个业务日、矩阵视图。 */
    public PipelineCalendarView calendar(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String axisRaw) {
        return calendar(fromRaw, toRaw, sourceRaw, axisRaw, null, List.of());
    }

    /**
     * 查询区间 + 渲染视图；{@code view} 省略时按调用方角色取默认（{@link PipelineView#defaultFor}）。
     *
     * <p>视图只决定两件事：窗口缺省值与 `days[]` 的排版。矩阵默认近 14 个业务日，
     * 月历默认「今天所在的整月」——月历首屏如果不是完整一个月，看到的是跨月的两周碎片，
     * 既不像月历也不能回答「这个月哪天有缺口」。显式给了 from/to 时两视图都照用。</p>
     *
     * <p>缺省的「今天」取展示时区（{@link #displayZone}）：页面把时刻画成北京时间，
     * 日期控件里却写着昨天的日期，是最容易被当成「时区还没改」的那种错。</p>
     */
    public PipelineCalendarView calendar(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String axisRaw,
            String viewRaw,
            List<String> roles) {
        LocalDate today = todayInDisplayZone();
        PipelineView view = view(viewRaw, roles);
        LocalDate to;
        LocalDate from;
        if (view == PipelineView.CALENDAR && fromRaw == null && toRaw == null) {
            from = today.withDayOfMonth(1);
            to = today.withDayOfMonth(today.lengthOfMonth());
        } else {
            to = toRaw == null ? today : toRaw;
            from = fromRaw == null
                    ? (view == PipelineView.CALENDAR ? to.withDayOfMonth(1) : to.minusDays(13))
                    : fromRaw;
        }
        validateRange(from, to);
        String source = source(sourceRaw);
        PipelineAxis axis = axis(axisRaw);
        CacheKey key = new CacheKey(source, from, to, axis, view);
        return cached(key);
    }

    /**
     * 绕过缓存直接读一次当前事实（供告警评估使用）。
     *
     * <p>与 {@link #calendar} 的窗口/角色默认规则完全一致，但不读也不写进程内缓存；
     * 手动「立即评估」与后台周期评估必须看到刚恢复/刚出现的事实，不能接受 120s 缓存延迟。</p>
     */
    public PipelineCalendarView calendarFresh(
            LocalDate fromRaw,
            LocalDate toRaw,
            String sourceRaw,
            String axisRaw,
            String viewRaw,
            List<String> roles) {
        LocalDate today = todayInDisplayZone();
        PipelineView view = view(viewRaw, roles);
        LocalDate to;
        LocalDate from;
        if (view == PipelineView.CALENDAR && fromRaw == null && toRaw == null) {
            from = today.withDayOfMonth(1);
            to = today.withDayOfMonth(today.lengthOfMonth());
        } else {
            to = toRaw == null ? today : toRaw;
            from = fromRaw == null
                    ? (view == PipelineView.CALENDAR ? to.withDayOfMonth(1) : to.minusDays(13))
                    : fromRaw;
        }
        validateRange(from, to);
        String source = source(sourceRaw);
        PipelineAxis axis = axis(axisRaw);
        return load(new CacheKey(source, from, to, axis, view)).view();
    }

    /** 单日详情；返回四层、RUN/DQ、bronze 批次和一条可复制的后续命令。 */
    public PipelineDayView day(
            LocalDate dateRaw,
            String sourceRaw) {
        LocalDate date = dateRaw;
        String source = source(sourceRaw);
        // §6.2 / §6.4：抽屉不进缓存，每次现查。这里直接 load 而不走 cached：既不读也不写缓存，
        // 也不与矩阵的 in-flight 合并，否则新鲜度仍被 120s TTL 绑住。
        // 单日抽屉的展示窗口就是那一天；对账事件窗口的看穿由 load() 统一按
        // {@link #RECONCILE_LOOKAHEAD_DAYS} 从窗口末日往后推，与矩阵同口径。
        CacheKey key = new CacheKey(source, date, date, PipelineAxis.BIZ_DATE, PipelineView.MATRIX);
        LoadedCalendar loaded = load(key);
        PipelineCalendarView calendar = loaded.view();
        DayView day = calendar.days().stream()
                .filter(candidate -> candidate.date().equals(date))
                .findFirst()
                .orElseThrow();
        List<WarningView> warnings = new ArrayList<>(calendar.warnings());
        List<PipelineRunView> runs = queryRuns(date, warnings).rows().stream()
                .map(PipelineCalendarService::toRunView)
                .toList();
        QueryOutcome dqOutcome = queryDq(date, warnings);
        // 与日历的 dq.checks 同口径：每项只留最近一次观测，否则抽屉列出 12 行而摘要说 6 项
        List<PipelineDqCheckView> dq = latestDqRows(dqOutcome.rows()).stream()
                .map(PipelineCalendarService::toDqCheckView)
                .toList();
        QueryOutcome bronzeBatches = queryBronzeBatches(date, warnings);
        List<PipelineBronzeBatchView> batches = bronzeBatches.rows().stream()
                .map(PipelineCalendarService::toBronzeBatchView)
                .toList();
        List<PipelineLandingScanView> landingScans =
                toLandingScans(queryLandingScans(date, source, warnings).rows());
        // 复用 load() 里已经查过的 PROGRESS 行（key 就是单日），不再重复查一次 PROGRESS_SQL
        List<PipelineLayerWriteView> layerWrites = toLayerWrites(
                day, loaded.progressByDate().getOrDefault(date, List.of()));
        ScanReminderView scanReminder = calendar.scanReminders().stream()
                .filter(candidate -> candidate.date().equals(date))
                .findFirst()
                .orElse(null);
        return new PipelineDayView(
                date,
                source,
                day.cells(),
                day.latency(),
                runs,
                dq,
                batches,
                loaded.unattributedBronzeRows(),
                nextAction(date, day, scanReminder),
                day.completion(),
                landingScans,
                layerWrites,
                day.future(),
                day.overdue(),
                day.reconcile(),
                warnings.stream().distinct().toList(),
                scanReminder);
    }

    private PipelineCalendarView cached(CacheKey key) {
        long nowNanos = System.nanoTime();
        CacheEntry hit = cache.get(key);
        if (hit != null && hit.isFresh(nowNanos, cacheTtlNanos())) {
            return hit.value();
        }
        CompletableFuture<PipelineCalendarView> proposed = new CompletableFuture<>();
        CompletableFuture<PipelineCalendarView> inProgress = inFlight.putIfAbsent(key, proposed);
        if (inProgress != null) {
            return await(inProgress);
        }
        try {
            long generation = cacheGeneration.get();
            CacheEntry checked = cache.get(key);
            if (checked != null && checked.isFresh(System.nanoTime(), cacheTtlNanos())) {
                proposed.complete(checked.value());
                return checked.value();
            }
            PipelineCalendarView loaded = load(key).view();
            long cachedAtNanos = System.nanoTime();
            if (generation == cacheGeneration.get() && cacheable(loaded)) {
                pruneCache(cachedAtNanos, cacheTtlNanos());
                cache.put(key, new CacheEntry(cachedAtNanos, loaded));
            }
            proposed.complete(loaded);
            return loaded;
        } catch (RuntimeException e) {
            proposed.completeExceptionally(e);
            throw e;
        } finally {
            inFlight.remove(key, proposed);
        }
    }

    /**
     * 作业结束（尤其 readiness-scan / ingest / transform）后清空日历缓存，让下一次请求立刻看到新数据。
     *
     * <p>缓存 TTL 默认 120s，而页面 60s 轮询一次；如果作业完成时只等 TTL 自然过期，
     * 「刚跑完库存扫描」的页面会继续命中旧结果，提醒文案还会指着已经补齐的日期催用户再扫一遍。
     * 同时清掉 in-flight 并推进代数：旧的在途查询仍会返回给等待它的调用方，但结果不能再写回缓存。</p>
     *
     * <p>清的是<b>本实例</b>的内存缓存；多实例部署下其他实例不会被通知，最坏仍会读到 TTL 内
     * （默认 120s）的旧结果，要立刻全局可见需等 TTL 或引入跨实例失效广播（本设计未做）。</p>
     */
    public void invalidate() {
        cacheGeneration.incrementAndGet();
        cache.clear();
        inFlight.clear();
    }

    /**
     * 只缓存「九条查询全成功」的结果。
     *
     * <p>单层读失败时这份结果仍然会返回给页面——四层互不阻断，能看到几层是几层，
     * 失败层按 {@link CellView#unknown} 渲染成「—」。但它<b>不能进缓存</b>：
     * 缓存 TTL 是分钟级，一次瞬时失败（Trino 取消、连接被掐、请求被浏览器 abort 打断的
     * JDBC 查询）会被钉住整整一个 TTL，页面在这段时间里反复刷新都命中同一份残结果——
     * 用户看到的是「ODS 那一列突然整列没有批次、而点开单日抽屉又是好的」，且怎么刷都不恢复。
     * 失败的结果属于「这一次没读到」，不是「这一层没有数据」，不值得复用它。</p>
     */
    private static boolean cacheable(PipelineCalendarView view) {
        return view.warnings().stream().noneMatch(PipelineCalendarService::layerMissing);
    }

    /** 这一层这次没读到（失败或被取消）：页面按 unknown 画，结果也不能被复用。 */
    private static boolean layerMissing(WarningView warning) {
        return "QUERY_FAILED".equals(warning.code()) || "QUERY_CANCELLED".equals(warning.code());
    }

    /**
     * 缓存条目是有上限的：key 含用户可任选的 {@code from/to/source/axis}，
     * 不设上限时每次换区间都留一份结果，进程跑久了就是一条只增不减的内存。
     *
     * <p>只在「要腾位置」时才遍历：先清掉已经过期的，仍然不够就丢掉最早写入的一条
     * （这不是 LRU——监控页的访问模式是少数几组固定区间，按写入时间丢足够）。</p>
     */
    private void pruneCache(
            long nowNanos,
            long ttlNanos) {
        if (cache.size() < CACHE_MAX_ENTRIES) {
            return;
        }
        cache.entrySet().removeIf(entry -> !entry.getValue().isFresh(nowNanos, ttlNanos));
        while (cache.size() >= CACHE_MAX_ENTRIES) {
            CacheKey oldestKey = null;
            long oldestNanos = Long.MAX_VALUE;
            for (Map.Entry<CacheKey, CacheEntry> entry : cache.entrySet()) {
                if (entry.getValue().cachedAtNanos() < oldestNanos) {
                    oldestNanos = entry.getValue().cachedAtNanos();
                    oldestKey = entry.getKey();
                }
            }
            if (oldestKey == null) {
                return;
            }
            cache.remove(oldestKey);
        }
    }

    private static PipelineCalendarView await(CompletableFuture<PipelineCalendarView> inProgress) {
        try {
            return inProgress.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw e;
        }
    }

    private LoadedCalendar load(CacheKey key) {
        Instant now = clock.instant();
        long staleAfterMs = readinessTtlMinutes() * 60_000L;
        // §4.3 / §4.5：库存「新鲜」的判据是 checked_ms 落在 2 × readiness-ttl 之内（默认 6 小时），
        // LANDING 格的 STALE 标记与 kpi.scan.stale 必须用同一条线，否则「库存过期」有两种说法
        long staleCutoffMs = now.toEpochMilli() - staleAfterMs * 2;
        List<WarningView> warnings = new ArrayList<>();
        // 对账事件窗口右端：展示窗口末日统一往后看穿 {@link #RECONCILE_LOOKAHEAD_DAYS} 天（§4.4）。
        // 这里是<b>排他</b>上界；矩阵与单日抽屉共用同一常量，避免同一天两个视图一个 PARTIAL 一个 OK。
        LocalDate queryTo = key.to().plusDays(RECONCILE_LOOKAHEAD_DAYS);

        // 固定 9 条查询；单层失败不阻断其它层，四层全部失败才 503。
        // 第 9 条（首次完成记账）是纯口径查询：读不到只让「完成时间」退回最近写入，不改任何状态。
        QueryOutcome landing = query(
                PipelineQueryKind.LANDING,
                String.format(LANDING_SQL, opsTable(LakeTables.DATA_READINESS)),
                List.of(key.source(), Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome todayArrived = query(
                PipelineQueryKind.KPI,
                String.format(TODAY_ARRIVED_SQL, opsTable(LakeTables.DATA_READINESS)),
                todayArrivedParams(key.source()),
                warnings);
        QueryOutcome odsSourceDt = query(
                PipelineQueryKind.ODS,
                String.format(ODS_SOURCE_DT_SQL, IngestSql.bronzeSourceDtAccounting(platformConfig)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome reconcile = query(
                PipelineQueryKind.RECONCILE,
                reconcileSql(),
                reconcileParams(key.from(), key.to(), queryTo),
                warnings);
        QueryOutcome silver = query(
                PipelineQueryKind.DWD,
                String.format(SILVER_SQL, databaseTable(LakeTables.SILVER_ORDERS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome gold = query(
                PipelineQueryKind.ADS,
                String.format(GOLD_SQL, databaseTable(LakeTables.GOLD_DAILY_REVENUE)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome runs = query(
                PipelineQueryKind.RUN,
                String.format(RUNS_SQL, opsTable(LakeTables.BATCH_RUNS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome dq = query(
                PipelineQueryKind.DQ,
                String.format(DQ_SQL, opsTable(LakeTables.DQ_RESULTS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome progress = query(
                PipelineQueryKind.PROGRESS,
                String.format(PROGRESS_SQL, opsTable(LakeTables.LAYER_WRITES)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);

        Map<LocalDate, List<String>> landingByDate = byDate(landing.rows());
        Map<LocalDate, List<String>> odsSourceDtByDate = byDate(odsSourceDt.rows());
        // source_dt 为 NULL 的迁移前历史行不归任何一天，抽屉单列（§12.9）；入湖账读不到时为 null
        Long unattributedBronzeRows = unattributedBronzeRows(odsSourceDt);
        Map<LocalDate, List<String>> reconcileByDate = byDate(reconcile.rows());
        Map<LocalDate, List<String>> silverByDate = byDate(silver.rows());
        Map<LocalDate, List<String>> goldByDate = byDate(gold.rows());
        Map<LocalDate, List<List<String>>> runsByDate = groupByDate(runs.rows());
        Map<LocalDate, List<List<String>>> dqByDate = groupByDate(dq.rows());
        Map<LocalDate, List<List<String>>> progressByDate = groupByDate(progress.rows());

        // 「这一天开始了没有」按 UTC 日判（业务日就是 UTC 日标签）：北京 08:00 前，
        // 北京时间的今天其实还没开始，标 future 比标「未扫描」诚实。展示时刻另按 displayZone。
        LocalDate utcToday = LocalDate.now(clock.withZone(ZoneOffset.UTC));
        int arrivalDeadlineHour = arrivalDeadlineHour();
        int reconcileGraceDays = reconcileGraceDays();
        List<DayView> days = new ArrayList<>();
        List<ScanReminderView> scanReminders = new ArrayList<>();
        int windowDays = (int) (key.to().toEpochDay() - key.from().toEpochDay() + 1);
        for (int i = 0; i < windowDays; i++) {
            LocalDate date = key.from().plusDays(i);
            boolean future = date.isAfter(utcToday);
            List<String> landingRow = landingByDate.get(date);
            List<String> odsRow = odsSourceDtByDate.get(date);
            List<String> reconcileRow = reconcileByDate.get(date);
            List<String> silverRow = silverByDate.get(date);
            List<String> goldRow = goldByDate.get(date);
            LocalDate sourceDt = reconcile.available() && reconcileRow != null
                    ? parseOutputDate(text(reconcileRow, 7))
                    : null;
            List<List<String>> dayRuns = runsByDate.getOrDefault(date, List.of());
            List<List<String>> dayDq = dqByDate.getOrDefault(date, List.of());
            List<List<String>> dayProgress = progressByDate.getOrDefault(date, List.of());

            // 写入账本先汇总：DWD/ADS 格的时间列要用它判断「首次完成」还是「最近写入」，也要算次数
            LayerWriteSummary dwdWrites = layerWriteSummary(dayProgress, "DWD");
            LayerWriteSummary adsWrites = layerWriteSummary(dayProgress, "ADS");

            CellView landingCell = landingCell(landing.available(), landingRow, staleCutoffMs);
            CellView odsCell = odsCell(odsSourceDt.available(), reconcile.available(), odsRow, reconcileRow,
                    landingCell.files() != null && landingCell.files() > 0);
            CellView dwdCell = dwdCell(reconcile.available(), silver.available(), reconcileRow, silverRow,
                    date, utcToday, reconcileGraceDays, dwdWrites, odsCell.status(), odsCell.lastTimeMs());
            CellView adsCell = adsCell(reconcile.available(), silver.available(), gold.available(),
                    reconcileRow, silverRow, goldRow, adsWrites, odsCell.status(), dwdCell.status());
            List<CellView> cells = List.of(landingCell, odsCell, dwdCell, adsCell);
            if (future && landing.available() && odsSourceDt.available() && reconcile.available()
                    && silver.available() && gold.available() && landingRow == null && odsRow == null
                    && reconcileRow == null && silverRow == null && goldRow == null) {
                // 只有“未来 + 成功查询 + 无行”才把 UNKNOWN 归为 NO_DATA；已读到的事实不覆盖。
                cells = futureNoDataCells();
            }
            // 跨层对账只在「对账查询成功，且这一天窗口内真有事件」时才有数字。
            // 查询失败或该日无行时给 null：前端据此说「没有对账数据」。
            // 给一个全零对象是最坏的选择——0 残差看起来像「已经对过账且干净」，
            // 而实际上一个字都没读到（§3 原则 3：不可解释的数字不上页面）。
            ReconciliationView reconciliation = reconcile.available() && reconcileRow != null
                    ? reconciliation(reconcileRow, silverRow, goldRow)
                    : null;
            RunSignalView run = runSignal(dayRuns);
            DqSignalView dqSignal = dqSignal(dayDq);
            CompletionView completion = completion(
                    dwdCell, adsCell, dwdWrites.firstDoneMs(), adsWrites.firstDoneMs());
            LatencyView latency = latency(
                    landingCell, odsCell, dwdCell, adsCell, dwdWrites, adsWrites);
            boolean inventoryFresh = landingCell.checkedAt() != null
                    && !landingCell.stale();
            // UNKNOWN（未扫描 / 读取失败 / 查询失败）不是「上游没到」：读不到不能催上游，
            // 更不能把单目录读取失败标成 overdue（§4.5）。只有已知结论才参与判定。
            PipelineStatus landingStatus = cells.getFirst().status();
            boolean landingNeedsAttention = landingStatus != PipelineStatus.UNKNOWN
                    && (landingStatus == PipelineStatus.NO_DATA
                        || landingStatus == PipelineStatus.MISSING
                        || landingCell.ready() != Boolean.TRUE);
            boolean expected = expected(date, now, arrivalDeadlineHour);
            boolean overdue = expected && inventoryFresh && landingNeedsAttention;
            ScanReminderView scanReminder = scanReminderFor(
                    date, landing.available(), landingRow, odsCell, dwdCell, adsCell);
            if (scanReminder != null) {
                scanReminders.add(scanReminder);
            }
            days.add(new DayView(
                    date,
                    sourceDt,
                    future,
                    expected,
                    overdue,
                    cells,
                    latency,
                    run,
                    dqSignal,
                    reconciliation,
                    completion));
        }

        // §6.3：只有四层的查询全部失败才 503。ODS 有两条事实源（入湖账 + 对账），任一成功
        // 就仍有可解释的数字；不能用「对账失败」把已经读到的 silver/gold 或入湖批次一起判死。
        boolean landingAvailable = landing.available();
        boolean odsAvailable = odsSourceDt.available() || reconcile.available();
        boolean dwdAvailable = silver.available();
        boolean adsAvailable = gold.available();
        if (!landingAvailable && !odsAvailable && !dwdAvailable && !adsAvailable) {
            throw new ApiException(ErrorCode.QUERY_ENGINE_UNAVAILABLE, "管道日历四层均无法读取", Map.of());
        }

        KpiView kpi = kpi(days, todayArrived, runStateStoreCounts(), scan(landing, staleCutoffMs), key.axis());
        PipelineCalendarView view = new PipelineCalendarView(
                key.source(),
                key.from(),
                key.to(),
                now.toString(),
                key.view(),
                List.copyOf(warnings),
                kpi,
                List.copyOf(days),
                calendarView(days, key.from(), key.to()),
                List.copyOf(scanReminders));
        return new LoadedCalendar(view, unattributedBronzeRows, Map.copyOf(progressByDate));
    }

    /** 入湖账里 {@code source_dt IS NULL} 的历史行数；入湖账读不到时返回 null（不伪造成 0）。 */
    private static Long unattributedBronzeRows(QueryOutcome odsSourceDt) {
        if (!odsSourceDt.available()) {
            return null;
        }
        long rows = 0;
        for (List<String> row : odsSourceDt.rows()) {
            String sourceDt = text(row, 0);
            if (sourceDt == null || sourceDt.isBlank()) {
                rows += longValue(row, 1);
            }
        }
        return rows;
    }

    /**
     * 把 `days[]` 重排成周一到周日的月网格（P2 月历视图）。
     *
     * <p>不新增任何查询、也不重算任何口径：格上的状态、到达量、失败信号全部取自 `days[]`，
     * 与矩阵同源。窗口外的那几天放 {@code null}——「没查过」不能画成「无数据」，
     * 前端据此留空格而不是画一个灰格。</p>
     */
    private static CalendarView calendarView(
            List<DayView> days,
            LocalDate from,
            LocalDate to) {
        Map<LocalDate, DayView> byDate = new LinkedHashMap<>();
        for (DayView day : days) {
            byDate.put(day.date(), day);
        }
        LocalDate gridStart = from.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
        LocalDate gridEnd = to.with(TemporalAdjusters.nextOrSame(DayOfWeek.SUNDAY));
        List<List<CalendarDayView>> weeks = new ArrayList<>();
        LocalDate cursor = gridStart;
        while (!cursor.isAfter(gridEnd)) {
            List<CalendarDayView> week = new ArrayList<>(7);
            for (int i = 0; i < 7; i++, cursor = cursor.plusDays(1)) {
                DayView day = byDate.get(cursor);
                // 允许 null：窗口外的格子不是「无数据」，是「这次查询没覆盖」
                week.add(day == null ? null : calendarDay(day));
            }
            weeks.add(java.util.Collections.unmodifiableList(week));
        }
        return new CalendarView(gridStart, gridEnd, List.copyOf(weeks));
    }

    private static CalendarDayView calendarDay(DayView day) {
        CellView landing = day.cells().getFirst();
        CellView ods = day.cells().get(1);
        return new CalendarDayView(
                day.date(),
                PipelineStatus.overall(day.cells().stream().map(CellView::status).toList()),
                day.future(),
                day.overdue(),
                landing.bytes(),
                landing.files(),
                ods.ingestRows(),
                day.run().failed(),
                day.dq().status(),
                landing.stale());
    }

    private static List<CellView> futureNoDataCells() {
        return List.of(CellView.noData(PipelineLayer.LANDING), CellView.noData(PipelineLayer.ODS),
                CellView.noData(PipelineLayer.DWD), CellView.noData(PipelineLayer.ADS));
    }

    /**
     * 「今日到达」的日界：按**展示时区**的今天 00:00 起算。
     *
     * <p>卡片上写的是「今日」，看页面的人在哪个时区就按哪个时区切；用 UTC 日界的话，
     * 北京时间 00:00–08:00 这 8 小时会把「今天」算成昨天，早上第一眼看过去是错的。
     * 顺便保证与 {@link #arrivalDays(List)}（到达日归集）同一个日界，两个数字对得上。</p>
     */
    private List<Object> todayArrivedParams(String source) {
        LocalDate today = todayInDisplayZone();
        long todayStartMs = today.atStartOfDay(displayZone).toInstant().toEpochMilli();
        long todayEndMs = today.plusDays(1).atStartOfDay(displayZone).toInstant().toEpochMilli();
        long yesterdayStartMs = today.minusDays(1).atStartOfDay(displayZone).toInstant().toEpochMilli();
        return List.of(source, todayStartMs, todayEndMs, yesterdayStartMs, todayStartMs);
    }

    private LocalDate todayInDisplayZone() {
        return LocalDate.now(clock.withZone(displayZone));
    }

    /**
     * 对账事件窗口的参数：必须是 {@link LocalDateTime}，<b>不能用 {@code java.sql.Timestamp}</b>。
     *
     * <p>{@code Timestamp} 是一个「时刻」，Trino JDBC 在 {@code setObject} 里用
     * {@code Timestamp.toLocalDateTime()}（JVM 默认时区）把它转成 SQL 字面量：在 +08:00 的机器上
     * {@code 2026-12-11T00:00Z} 会被写成 {@code TIMESTAMP '2026-12-11 08:00:00'}，整个对账窗口平移
     * 8 小时——业务日桶只剩 16 小时（00:00–08:00 UTC 的事件被排除），抽屉（单日窗口=永远是首日）
     * 的 {@code bizRows / distinctOrders / expected} 集体偏小、与矩阵同一天对不上，而且换一台
     * 时区不同的机器结果就变。{@code LocalDateTime} 没有时区，JDBC 原样发送，才是设计里
     * 「UTC 墙钟」的本意（会话时区在 Spark 与 Trino 侧都是 UTC，§12.10）。</p>
     */
    private List<Object> reconcileParams(
            LocalDate from,
            LocalDate to,
            LocalDate queryTo) {
        LocalDateTime eventStart = from.atStartOfDay();
        LocalDateTime eventEnd = queryTo.atStartOfDay();
        return List.of(
                eventStart,
                eventEnd,
                Date.valueOf(from),
                Date.valueOf(to),
                Date.valueOf(from),
                Date.valueOf(to));
    }

    private String reconcileSql() {
        return String.format(RECONCILE_SQL,
                databaseTable(LakeTables.BRONZE_ORDERS),
                databaseTable(LakeTables.SILVER_ORDERS),
                databaseTable(LakeTables.SILVER_ORDERS),
                databaseTable(LakeTables.SILVER_ORDERS));
    }

    private static CellView landingCell(
            boolean queryAvailable,
            List<String> row,
            long staleCutoffMs) {
        if (!queryAvailable) {
            return CellView.unknown(PipelineLayer.LANDING);
        }
        if (row == null) {
            // 窗口内没有 INVENTORY 行 = 「未扫描」，不是「0 个文件」：未知必须是未知，
            // files/bytes/ready 一律留 null，不伪造零（否则前端分不清「没扫过」和「上游真没投」）
            return CellView.unknown(PipelineLayer.LANDING);
        }
        boolean ready = booleanValue(row);
        Long bytes = nullableLong(row, 4);
        Long checkedMs = nullableLong(row, 7);
        // 读取落地区失败（§5.6）：readiness-scan 写 ready=false、bytes=NULL、file_count=0 占位。
        // bytes=NULL 是关键区分——目录确实不存在/为空时 bytes=0，不能把读取失败冒充成「上游无数据」。
        // 分类只看这两个值，不解析 reason；下面返回的格把 files/bytes/ready 置空（§4.3），
        // 前端只能靠 reason 非空区分「读取失败 / 未扫描」，所以写入契约必须同时保留 reason 前缀。
        boolean readFailed = !ready && bytes == null;
        if (readFailed) {
            boolean stale = checkedMs != null && checkedMs < staleCutoffMs;
            return new CellView(
                    PipelineLayer.LANDING,
                    PipelineStatus.landing(true, false, 0, false),
                    text(row, 2),
                    null, null, null, null, null,
                    checkedMs == null ? null : Instant.ofEpochMilli(checkedMs).toString(),
                    stale,
                    null, null, null, null, null, null, null, null, null, null, null,
                    null, null, null);
        }
        long files = longValue(row, 3);
        PipelineStatus status = PipelineStatus.landing(true, true, files, ready);
        Long arrivedMs = nullableLong(row, 5);
        Long firstArrivedMs = nullableLong(row, 9);
        Long arrivalCount = nullableLong(row, 10);
        boolean stale = checkedMs != null && checkedMs < staleCutoffMs;
        return new CellView(
                PipelineLayer.LANDING,
                status,
                text(row, 2),
                files,
                longValue(row, 4),
                ready,
                arrivedMs,
                text(row, 6),
                checkedMs == null ? null : Instant.ofEpochMilli(checkedMs).toString(),
                stale,
                null, null, null, null, null, null, null, null, null, null, null,
                firstArrivedMs == null ? arrivedMs : firstArrivedMs,
                arrivedMs,
                arrivalCount == null ? null : arrivalCount.intValue());
    }

    /**
     * ODS 格：入湖行数/批次数来自 bronze 入湖账，业务日口径（bizRows/distinctOrders）来自对账查询。
     *
     * <p>两者的可用性必须分开：对账只是<b>另一个口径</b>，它读不到时「这一天入了几批」照样有答案。
     * 早先这里要求两个查询都成功才给数，于是一次对账查询失败（Trino 超时、请求被 abort 打断的
     * JDBC 中断）就能让「文件/批次」列整列变成横线——文件数在、批次却全没了，
     * 而点开单日抽屉又一切正常（抽屉每次现查）。读不到的是业务日口径，不是批次。</p>
     */
    private static CellView odsCell(
            boolean sourceAvailable,
            boolean reconcileAvailable,
            List<String> sourceRow,
            List<String> reconcileRow,
            boolean landingHasData) {
        if (!sourceAvailable) {
            // 入湖账本身读不到：连「入了多少行」都不知道，整格未知
            return CellView.unknown(PipelineLayer.ODS);
        }
        long ingestRows = sourceRow == null ? 0 : longValue(sourceRow, 1);
        long batches = sourceRow == null ? 0 : longValue(sourceRow, 2);
        Long firstIngestMs = sourceRow == null ? null : nullableLong(sourceRow, 3);
        Long lastIngestMs = sourceRow == null ? null : nullableLong(sourceRow, 4);
        String lastRunId = sourceRow == null ? null : text(sourceRow, 5);
        // null = 「这个口径这次没读到」，与「业务日确实是 0 行」区分开，前端渲染成 —
        Long bizRows = reconcileAvailable
                ? (reconcileRow == null ? 0L : longValue(reconcileRow, 1))
                : null;
        Long distinctOrders = reconcileAvailable
                ? (reconcileRow == null ? 0L : longValue(reconcileRow, 2))
                : null;
        // 状态判定的主证据是「这一天的落地批次有没有入湖」：落地已有文件但按 source_dt 的
        // 入湖账还是 0 行，说明这批数据到了还没处理；此时即便 bronze 里有别的投递日迟到进来
        // 的业务日事件（bizRows>0），也不能把 ODS 标成正常（否则「已到达未处理」的今天会显示完成）。
        // 只有对账口径读不到时才降级 UNKNOWN；已拿到的入湖行数/批次照常给，不跟着一起变横线
        PipelineStatus status;
        if (bizRows == null) {
            status = PipelineStatus.UNKNOWN;
        } else if (landingHasData && ingestRows == 0) {
            status = PipelineStatus.MISSING;
        } else {
            status = PipelineStatus.downstream(bizRows > 0 ? bizRows : ingestRows,
                    landingHasData || ingestRows > 0, false);
        }
        return new CellView(
                PipelineLayer.ODS,
                status,
                null,
                null, null, null, null, null, null, null,
                ingestRows,
                batches,
                bizRows,
                distinctOrders,
                lastRunId,
                lastIngestMs,
                null, null, null, null, null,
                firstIngestMs == null ? lastIngestMs : firstIngestMs,
                lastIngestMs,
                (int) batches);
    }

    /**
     * DWD 格：本日行数 + 对账残差判状态。
     *
     * <p>{@code ownIngestMs} 是本日<b>投递批次</b>（{@code source_dt = D}）最近一次入湖时刻。
     * 入湖晚于本日 silver 最近一次写入（{@code max(updated_at)} 或账本最近写入），<b>且对账里确实
     * 还有本日最新事件未进 silver（{@code lateMissing > 0}）</b>时，说明这一批已经进 bronze
     * 但 transform 还没跑——典型是「今天已入湖、DWD 还是昨天的」。此时哪怕 silver 里还有几条上一轮
     * 写进来的零散行（迟到/早到事件），也不能标正常：有行封顶 {@code PARTIAL}，0 行走 {@code MISSING}。
     * 只看本日投递批次且要求 {@code lateMissing > 0}：历史日重投一批重复/已处理事件时（入湖晚于
     * 上次写入，但 silver 已含全部应有订单），{@code lateMissing=0}，不能把已处理完的日子长期标黄。</p>
     */
    private static CellView dwdCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            LocalDate date,
            LocalDate today,
            int reconcileGraceDays,
            LayerWriteSummary writes,
            PipelineStatus odsStatus,
            Long ownIngestMs) {
        // 本层事实（silver + 独立账本）与依赖口径（对账）分开判：silver 读不到 → 行数未知，
        // 但账本事件仍是已读到的写入事实；只有对账读不到 → 行数/写入时刻/次数照常保留，
        // 状态降 UNKNOWN（与 ODS 的「口径缺了不能乐观，已有事实不消失」同一策略）。
        Long rows = silverAvailable
                ? (silverRow == null ? 0L : longValue(silverRow, 1))
                : null;
        Long rawLastWriteMs = silverAvailable && silverRow != null ? nullableLong(silverRow, 4) : null;
        Long rawEarliestWriteMs = silverAvailable && silverRow != null ? nullableLong(silverRow, 5) : null;
        Long rawRounds = silverAvailable && silverRow != null ? nullableLong(silverRow, 6) : null;
        Long firstDoneMs = writes.firstDoneMs();
        Long ledgerEarliestMs = writes.earliestMs();
        Long ledgerLatestMs = writes.latestMs();
        // silver 走 MERGE，只更新有变化的行：没被迟到数据碰过的旧行保留首次写入时的
        // updated_at，所以 min(updated_at) 就是这一天现存最早的一次写入。
        // 只有一种 updated_at 时 min == max，也照实标最早留存写入（可能只写过一次），
        // 不再写成「最近写入」——那会让同一天四层里 DWD 的标签跟 ADS 的首次完成对不上。
        // 它仍弱于账本（更早的行若全被后续更新覆盖就推不准），所以单独标 EARLIEST_WRITE，
        // 不冒充 FIRST_DONE；ADS 是 INSERT OVERWRITE 全量刷新，min == max，用不上这条。
        Long lastTimeMs = maxNullable(rawLastWriteMs, ledgerLatestMs);
        boolean inferEarliest = firstDoneMs == null && rawEarliestWriteMs != null;
        Long shownMs;
        String basis;
        Long firstTimeMs;
        if (firstDoneMs != null) {
            shownMs = firstDoneMs;
            basis = CompletionView.FIRST_DONE;
            // 首 = 本层最早留下的写入时刻：silver MERGE 保留未被更新过的旧行 / 账本保留重写事件，
            // 所以最早时刻可能早于首次完成账本行（12-15 的行 12-14 就写进来过）。
            firstTimeMs = minNullable(firstDoneMs, rawEarliestWriteMs, ledgerEarliestMs);
        } else if (inferEarliest) {
            shownMs = rawEarliestWriteMs;
            basis = CompletionView.EARLIEST_WRITE;
            firstTimeMs = minNullable(rawEarliestWriteMs, ledgerEarliestMs);
        } else {
            shownMs = rawLastWriteMs != null ? rawLastWriteMs : ledgerLatestMs;
            basis = shownMs == null ? null : CompletionView.LAST_WRITE;
            firstTimeMs = ledgerEarliestMs;
        }
        Integer rounds = writeRounds(PipelineLayer.DWD, rawEarliestWriteMs, rawLastWriteMs,
                rawRounds, writes);
        PipelineStatus status;
        if (!reconcileAvailable || !silverAvailable) {
            status = PipelineStatus.UNKNOWN;
        } else {
            long rowCount = rows == null ? 0 : rows;
            long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1);
            long staleMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 6);
            long lateMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 5);
            boolean lateMissingEscalated = lateMissing > 0
                    && lateMissingEscalated(date, today, reconcileGraceDays);
            Long lastProcessedMs = maxNullable(rawLastWriteMs, ledgerLatestMs);
            boolean ingestedAfterProcess = ownIngestMs != null
                    && bizRows > 0
                    && lateMissing > 0
                    && (lastProcessedMs == null || ownIngestMs > lastProcessedMs);
            status = capByUpstream(
                    PipelineStatus.downstream(rowCount, bizRows > 0,
                            staleMissing > 0 || lateMissingEscalated || (ingestedAfterProcess && rowCount > 0)),
                    odsStatus,
                    rowCount);
        }
        return new CellView(
                PipelineLayer.DWD,
                status,
                null,
                null, null, null, null, null, null, null,
                null, null, null, null, null, null,
                rows,
                null, null,
                shownMs,
                basis,
                firstTimeMs,
                lastTimeMs,
                rounds);
    }

    private static CellView adsCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            boolean goldAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            List<String> goldRow,
            LayerWriteSummary writes,
            PipelineStatus odsStatus,
            PipelineStatus dwdStatus) {
        // 同 DWD：gold 查询成功就给本层行数/金额/写入时刻（再加上独立账本），
        // 状态仍要求对账 + silver + gold 都可用才能下结论；缺任一项只降状态，不丢已读到的事实。
        Long rows = goldAvailable ? (goldRow == null ? 0L : longValue(goldRow, 1)) : null;
        Long orderCnt = goldAvailable ? (goldRow == null ? 0L : longValue(goldRow, 2)) : null;
        BigDecimal gmv = goldAvailable
                ? (goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow))
                : null;
        Long rawLastWriteMs = goldAvailable && goldRow != null ? nullableLong(goldRow, 4) : null;
        Long firstDoneMs = writes.firstDoneMs();
        Long ledgerEarliestMs = writes.earliestMs();
        Long ledgerLatestMs = writes.latestMs();
        Long lastTimeMs = maxNullable(rawLastWriteMs, ledgerLatestMs);
        Long shownMs = firstDoneMs != null
                ? firstDoneMs
                : (rawLastWriteMs != null ? rawLastWriteMs : ledgerLatestMs);
        String basis = firstDoneMs != null
                ? CompletionView.FIRST_DONE
                : (shownMs == null ? null : CompletionView.LAST_WRITE);
        // ADS 是 INSERT OVERWRITE 覆盖写，表里只剩最近一次的 updated_at；账本补回了历次写入事件。
        // 首 = 首次完成（有账本行时）或最早一条账本写入；没有账本时仍只有 max(updated_at)，给不出首。
        Long firstTimeMs = firstDoneMs != null ? firstDoneMs : ledgerEarliestMs;
        Integer rounds = writeRounds(PipelineLayer.ADS, null, rawLastWriteMs, null, writes);
        PipelineStatus status;
        if (!reconcileAvailable || !silverAvailable || !goldAvailable) {
            status = PipelineStatus.UNKNOWN;
        } else {
            ReconciliationView reconciliation = reconciliation(reconcileRow, silverRow, goldRow);
            long goldRows = rows == null ? 0 : rows;
            long silverRows = silverRow == null ? 0 : longValue(silverRow, 1);
            boolean identity1Residual = reconciliation.goldOrderCntDelta() != 0;
            boolean identity2Residual = reconciliation.goldGmvDelta().abs().compareTo(GMV_TOLERANCE) > 0;
            boolean upstreamBroken = isUpstreamDefect(odsStatus) || isUpstreamDefect(dwdStatus);
            status = PipelineStatus.downstream(goldRows, silverRows > 0, identity1Residual || identity2Residual);
            if (upstreamBroken) {
                status = goldRows > 0 ? PipelineStatus.PARTIAL : PipelineStatus.MISSING;
            }
        }
        return new CellView(
                PipelineLayer.ADS,
                status,
                null,
                null, null, null, null, null, null, null,
                null, null, null, null, null, null,
                rows,
                orderCnt,
                gmv,
                shownMs,
                basis,
                firstTimeMs,
                lastTimeMs,
                rounds);
    }

    /**
     * 可观测写入次数（下限）。
     *
     * <p>不同来源的时刻<b>不取并集</b>：silver/gold 的 {@code updated_at} 经 Trino 毫秒换算与
     * Spark 写进账本的 {@code written_ms} 对同一次写入可能差 1ms/跨秒；按精确值把两路时刻拼起来
     * 会把同一次写成两次。统一按层取各自可观测到的次数：</p>
     * <ul>
     *   <li>DWD：silver 留存的不同 {@code updated_at} 数（{@code count(DISTINCT updated_at)}，
     *       缺该列时退回 min/max 两个时刻）与账本事件去重时刻数取较大值；</li>
     *   <li>ADS：账本事件去重时刻数；gold 的 {@code max(updated_at)} 若不与任何账本事件落在
     *       同一个 1 秒匹配窗内，说明还有一笔账本没覆盖的覆盖写，再 +1；没有账本事件时
     *       只有最近写入就记 1。</li>
     * </ul>
     * <p>同一来源内也按匹配窗去重（同一次写入的毫秒误差不重复计数）；n 只是下限。</p>
     */
    private static Integer writeRounds(
            PipelineLayer layer,
            Long rawEarliestMs,
            Long rawLastMs,
            Long rawDistinctRounds,
            LayerWriteSummary writes) {
        List<Long> ledgerMoments = new ArrayList<>();
        for (LayerWriteEvent event : writes.events()) {
            addMoment(ledgerMoments, event.writtenMs());
        }
        if (layer == PipelineLayer.DWD) {
            List<Long> rawMoments = new ArrayList<>();
            addMoment(rawMoments, rawEarliestMs);
            addMoment(rawMoments, rawLastMs);
            int rawCount = rawMoments.size();
            if (rawDistinctRounds != null) {
                rawCount = Math.max(rawCount, rawDistinctRounds.intValue());
            }
            if (rawDistinctRounds == null && rawMoments.isEmpty() && ledgerMoments.isEmpty()) {
                return null;
            }
            return Math.max(rawCount, ledgerMoments.size());
        }
        if (ledgerMoments.isEmpty()) {
            return rawLastMs == null ? null : 1;
        }
        int rounds = ledgerMoments.size();
        if (rawLastMs != null && !matchesMoment(ledgerMoments, rawLastMs)) {
            rounds++;
        }
        return rounds;
    }

    private static void addMoment(
            List<Long> moments,
            Long candidate) {
        if (candidate == null) {
            return;
        }
        if (!matchesMoment(moments, candidate)) {
            moments.add(candidate);
        }
    }

    private static boolean matchesMoment(
            List<Long> moments,
            long candidate) {
        for (Long moment : moments) {
            if (sameMoment(moment, candidate)) {
                return true;
            }
        }
        return false;
    }

    private static boolean sameMoment(
            Long left,
            Long right) {
        return left != null && right != null
                && Math.abs(left - right) < WRITE_MOMENT_MATCH_WINDOW_MS;
    }

    private static Long minNullable(Long... values) {
        Long min = null;
        for (Long value : values) {
            if (value != null && (min == null || value < min)) {
                min = value;
            }
        }
        return min;
    }

    private static Long maxNullable(Long... values) {
        Long max = null;
        for (Long value : values) {
            if (value != null && (max == null || value > max)) {
                max = value;
            }
        }
        return max;
    }

    /**
     * 下游层不能比上游更健康：上游已经断链或有缺口时，哪怕本层还剩几行
     * （典型：上一批投递里迟到进来的事件落到了今天的分区），也只能算部分，不能标正常。
     * 上游读不到（UNKNOWN）不算缺陷——那是「这次没读到」，不是数据缺失，四层互不阻断。
     */
    private static boolean isUpstreamDefect(PipelineStatus status) {
        return status == PipelineStatus.MISSING || status == PipelineStatus.PARTIAL;
    }

    /** 上游有缺口时给本层封顶：有行 → PARTIAL，0 行 → MISSING（不是 NO_DATA：上游明明有量）。 */
    private static PipelineStatus capByUpstream(
            PipelineStatus own,
            PipelineStatus upstream,
            long ownRows) {
        if (!isUpstreamDefect(upstream)) {
            return own;
        }
        return ownRows > 0 ? PipelineStatus.PARTIAL : PipelineStatus.MISSING;
    }

    private static ReconciliationView reconciliation(
            List<String> reconcileRow,
            List<String> silverRow,
            List<String> goldRow) {
        long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1);
        long distinctOrders = reconcileRow == null ? 0 : longValue(reconcileRow, 2);
        long expected = reconcileRow == null ? 0 : longValue(reconcileRow, 3);
        long inSilverSameDay = reconcileRow == null ? 0 : longValue(reconcileRow, 4);
        long lateMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 5);
        long staleMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 6);
        long crossDayMove = reconcileRow == null ? 0 : longValue(reconcileRow, 8);
        long silverRows = silverRow == null ? 0 : longValue(silverRow, 1);
        long cancelled = silverRow == null ? 0 : longValue(silverRow, 2);
        BigDecimal silverGmv = silverRow == null ? BigDecimal.ZERO : decimalValue(silverRow);
        long goldOrderCnt = goldRow == null ? 0 : longValue(goldRow, 2);
        BigDecimal goldGmv = goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow);
        long nonCancelled = silverRows - cancelled;
        // 跨日搬行从 stale/late missing 中剔除后并入 movedOut，保持
        // B_biz = S - staleRows + missing + movedOut + dupEvents 恒等：
        // expected = inSilverSameDay + lateMissing + staleMissing + crossDayMove，
        // 故 movedOut = distinctOrders - expected + crossDayMove。
        return new ReconciliationView(
                expected,
                bizRows - distinctOrders,
                distinctOrders - expected + crossDayMove,
                cancelled,
                lateMissing,
                staleMissing,
                silverRows - inSilverSameDay,
                goldOrderCnt - nonCancelled,
                goldGmv.subtract(silverGmv));
    }

    /**
     * 纯函数：宽限期边界按「D + reconcile-grace-days 当天仍灰，下一天起才转黄」。
     *
     * <p>默认 {@code reconcile-grace-days=2}：D+2 当天仍算宽限期内（灰），D+3 起
     * {@code lateMissing} 才升级为黄（{@code PARTIAL}）；配置 0 时 D 当天灰、D+1 起黄；
     * 负值按 0 处理。</p>
     */
    public static boolean lateMissingEscalated(
            LocalDate date,
            LocalDate today,
            int reconcileGraceDays) {
        int graceDays = Math.max(0, reconcileGraceDays);
        return today.isAfter(date.plusDays(graceDays));
    }

    /**
     * §4.5：D+1 arrival-deadline-hour(UTC)；-1 关闭；库存过期由调用方另行把关。
     *
     * <p>期限本身是**绝对时刻**（配置项按 UTC 小时给，默认 06:00 UTC = 北京时间 14:00），
     * 不受展示时区影响：换算成北京时间只发生在页面上，判定一律用 UTC。</p>
     */
    public static boolean expected(
            LocalDate date,
            Instant now,
            int arrivalDeadlineHour) {
        if (arrivalDeadlineHour == -1) {
            return false;
        }
        if (arrivalDeadlineHour < -1 || arrivalDeadlineHour > 23) {
            throw new IllegalArgumentException("arrival-deadline-hour 必须为 -1 或 0–23: " + arrivalDeadlineHour);
        }
        Instant deadline = date.plusDays(1)
                .atTime(arrivalDeadlineHour, 0)
                .toInstant(ZoneOffset.UTC);
        return !now.isBefore(deadline);
    }

    /**
     * 这一天的「完成」：首次完成记账优先，没有记账退回最近写入。
     *
     * <p>层级顺序与 cells 的降级顺序一致（ADS 有就说 ADS，否则 DWD）：
     * 页面上的「完成」指的是数据流到的最远一层，不是任意一层。</p>
     */
    private static CompletionView completion(
            CellView dwd,
            CellView ads,
            Long dwdFirstDoneMs,
            Long adsFirstDoneMs) {
        if (adsFirstDoneMs != null) {
            return new CompletionView(adsFirstDoneMs, "ADS", CompletionView.FIRST_DONE);
        }
        if (dwdFirstDoneMs != null) {
            return new CompletionView(dwdFirstDoneMs, "DWD", CompletionView.FIRST_DONE);
        }
        if (ads.lastUpdatedMs() != null) {
            return new CompletionView(ads.lastUpdatedMs(), "ADS", CompletionView.LAST_WRITE);
        }
        if (dwd.lastWriteBasis() != null && CompletionView.EARLIEST_WRITE.equals(dwd.lastWriteBasis())
                && dwd.firstTimeMs() != null) {
            return new CompletionView(dwd.firstTimeMs(), "DWD", CompletionView.EARLIEST_WRITE);
        }
        if (dwd.lastUpdatedMs() != null) {
            return new CompletionView(dwd.lastUpdatedMs(), "DWD", CompletionView.LAST_WRITE);
        }
        return CompletionView.unknown();
    }

    /** 一条账本事件：某次运行在 writtenMs 写完了某业务日的某层。 */
    private record LayerWriteEvent(
            String layer,
            boolean firstDone,
            long writtenMs,
            String runId) {
    }

    /** 某业务日某层的账本汇总（按写入时刻升序）。 */
    private record LayerWriteSummary(
            List<LayerWriteEvent> events,
            Long firstDoneMs,
            String firstDoneRunId,
            Long earliestMs,
            Long latestMs) {

        static LayerWriteSummary empty() {
            return new LayerWriteSummary(List.of(), null, null, null, null);
        }
    }

    /** 账本行：[logical_date, layer, first_done, written_ms, run_id]。 */
    private static LayerWriteSummary layerWriteSummary(
            List<List<String>> progressRows,
            String layer) {
        List<LayerWriteEvent> events = new ArrayList<>();
        for (List<String> row : progressRows) {
            if (!layer.equals(text(row, 1))) {
                continue;
            }
            Long writtenMs = nullableLong(row, 3);
            if (writtenMs == null) {
                continue;
            }
            events.add(new LayerWriteEvent(
                    layer,
                    Boolean.TRUE.equals(booleanValueAt(row, 2)),
                    writtenMs,
                    text(row, 4)));
        }
        if (events.isEmpty()) {
            return LayerWriteSummary.empty();
        }
        events.sort(java.util.Comparator
                .comparingLong(LayerWriteEvent::writtenMs)
                .thenComparing(event -> event.runId() == null ? "" : event.runId()));
        Long firstDoneMs = null;
        String firstDoneRunId = null;
        for (LayerWriteEvent event : events) {
            if (event.firstDone()) {
                firstDoneMs = event.writtenMs();
                firstDoneRunId = event.runId();
                break;
            }
        }
        return new LayerWriteSummary(
                List.copyOf(events),
                firstDoneMs,
                firstDoneRunId,
                events.getFirst().writtenMs(),
                events.getLast().writtenMs());
    }

    /**
     * 各层耗时：累计口径（到达 → ODS/DWD/ADS）与分段口径（ODS→DWD、DWD→ADS）。
     *
     * <p>累计口径起点取<b>首次到达</b>（没有首次时退回 {@code arrivedMs}），终点优先取首次完成记账；
     * 分段口径取相邻两层完成时刻之差，三段首尾相接、相加即端到端（到达 → ADS 写入）。</p>
     *
     * <p>同一天重投过时 {@code arrivedMs} 会变成最近一次到达的时刻；拿它算延迟会把
     * 「首日到达、隔天才处理」的账算成「最近一次重投后 29 分钟就处理完了」。
     * 延迟的口径是「数据最早什么时候到、什么时候处理完」，所以起点必须是首次到达——
     * 与页面上「到达时间」列展示的口径一致。最近一次到达只用于到达时间列的副行/今日到达归集。</p>
     *
     * <p>终点优先取首次完成记账。没有首次完成时，若最早留存写入早于首次到达（silver 里上一轮
     * 处理留下的零散行，例如 12-18 在 12-17 就写过 3 条），不能拿它当这一批的完成时刻——
     * 那会算出负延迟然后整段变成「不可算」。此时取<b>到达之后的第一笔写入</b>（账本事件或
     * {@code max(updated_at)}），把「到达 → 这批处理完」如实算出来；只有到达之后确实没有任何
     * 写入（数据是更早一轮处理的）才返回 null。</p>
     */
    private static LatencyView latency(
            CellView landing,
            CellView ods,
            CellView dwd,
            CellView ads,
            LayerWriteSummary dwdWrites,
            LayerWriteSummary adsWrites) {
        Long arrivedMs = landing.firstTimeMs() == null ? landing.arrivedMs() : landing.firstTimeMs();
        Long odsDoneMs = odsLatencyDoneMs(ods, arrivedMs);
        Long dwdStartMs = odsDoneMs != null ? odsDoneMs : arrivedMs;
        Long dwdDoneMs = latencyDoneMs(dwdWrites, dwd, dwdStartMs);
        Long adsStartMs = dwdDoneMs != null ? dwdDoneMs : dwdStartMs;
        Long adsDoneMs = latencyDoneMs(adsWrites, ads, adsStartMs);
        Long arriveToOdsMs = durationBetween(arrivedMs, odsDoneMs);
        Long arriveToDwdMs = durationBetween(arrivedMs, dwdDoneMs);
        Long adsOrDwdDoneMs = adsDoneMs == null ? dwdDoneMs : adsDoneMs;
        Long arriveToAdsMs = durationBetween(arrivedMs, adsOrDwdDoneMs);
        Long odsToDwdMs = durationBetween(odsDoneMs, dwdDoneMs);
        Long dwdToAdsMs = durationBetween(dwdDoneMs, adsDoneMs);
        return new LatencyView(arriveToOdsMs, arriveToDwdMs, arriveToAdsMs, odsToDwdMs, dwdToAdsMs);
    }

    /**
     * ODS 的完成时刻：本日投递批次的首批入湖时刻；首批早于到达（前一天写下的早到行）时取到达之后的
     * 最近入湖时刻（重投），仍早于到达就退回首批（由 {@link #durationSinceArrival} 判为不可算）。
     *
     * <p>入湖账只有首批/末批两个时刻，没有逐笔事件，所以只能在这两者里选；这与 DWD 用账本事件
     * 选「到达后第一笔」是同一原则：延迟的终点必须是这一批数据到达之后发生的事。</p>
     */
    private static Long odsLatencyDoneMs(
            CellView ods,
            Long arrivedMs) {
        Long firstIngestMs = ods.firstTimeMs() != null ? ods.firstTimeMs() : ods.lastIngestMs();
        if (firstIngestMs != null && (arrivedMs == null || firstIngestMs >= arrivedMs)) {
            return firstIngestMs;
        }
        Long lastIngestMs = ods.lastTimeMs() != null ? ods.lastTimeMs() : ods.lastIngestMs();
        if (lastIngestMs != null && (arrivedMs == null || lastIngestMs >= arrivedMs)) {
            return lastIngestMs;
        }
        return firstIngestMs != null ? firstIngestMs : lastIngestMs;
    }

    /**
     * 某层的「完成时刻」：首次完成记账 → 到达之后的最早写入 → 最早留存写入（可能早于到达）。
     *
     * <p>中间那一步是给「业务日当天早到的零散行在前一天就被写过」准备的：首 = 最早留存写入，
     * 但它不是这一批数据的完成时刻，拿它算延迟只会得到负数。</p>
     */
    private static Long latencyDoneMs(
            LayerWriteSummary writes,
            CellView cell,
            Long arrivedMs) {
        if (writes.firstDoneMs() != null) {
            return writes.firstDoneMs();
        }
        Long firstTimeMs = cell.firstTimeMs();
        if (firstTimeMs != null && (arrivedMs == null || firstTimeMs >= arrivedMs)) {
            return firstTimeMs;
        }
        if (arrivedMs != null) {
            for (LayerWriteEvent event : writes.events()) {
                if (event.writtenMs() >= arrivedMs) {
                    return event.writtenMs();
                }
            }
        }
        Long lastTimeMs = cell.lastTimeMs() != null ? cell.lastTimeMs() : cell.lastUpdatedMs();
        if (lastTimeMs != null && (arrivedMs == null || lastTimeMs >= arrivedMs)) {
            return lastTimeMs;
        }
        return firstTimeMs != null ? firstTimeMs : cell.lastUpdatedMs();
    }

    private static Long durationBetween(
            Long startMs,
            Long doneMs) {
        if (startMs == null || doneMs == null) {
            return null;
        }
        // 结束早于开始 = 这两个时刻不是同一批数据的故事（典型：上游重投，文件 mtime 比处理时刻还新）。
        // 负数会被读成"负的延迟"，比留空更误导；这类情况在 run 明细里能看出是重投。
        if (doneMs < startMs) {
            return null;
        }
        return doneMs - startMs;
    }

    private static RunSignalView runSignal(List<List<String>> rows) {
        if (rows.isEmpty()) {
            return new RunSignalView(0, false, null, null);
        }
        boolean failed = rows.stream().anyMatch(row -> !"SUCCEEDED".equals(text(row, 3)));
        List<String> last = rows.stream()
                .max(Comparator.comparingLong(row -> longValue(row, 6)))
                .orElse(rows.getLast());
        return new RunSignalView(
                rows.size(),
                failed,
                text(last, 3),
                nullableLong(last, 7));
    }

    private static DqSignalView dqSignal(List<List<String>> rows) {
        if (rows.isEmpty()) {
            return new DqSignalView(NOT_CHECKED, 0, 0);
        }
        List<List<String>> latest = latestDqRows(rows);
        int failed = 0;
        boolean failedError = false;
        boolean failedWarn = false;
        for (List<String> row : latest) {
            boolean passed = dqPassed(row);
            if (!passed) {
                failed++;
                if ("ERROR".equalsIgnoreCase(text(row, 3))) {
                    failedError = true;
                } else {
                    failedWarn = true;
                }
            }
        }
        String status = failedError ? "ERROR" : failedWarn ? "WARN" : "PASS";
        return new DqSignalView(status, latest.size(), failed);
    }

    /**
     * 每个检查项只保留<b>最近一次</b>观测。
     *
     * <p>日常 {@code quality} 每跑一轮就给窗口内的每一天追加一组结果（§4.2），所以同一天同一个
     * 检查项会有多行。契约里 {@code dq.checks / dq.failed} 问的是「<b>检查项</b>数与失败项数」
     * （§6.1），不是行数：不去重的话一次重跑就把 6 项翻成 12 项、1 项失败翻成 2 项，页面上
     * 「共 12 项，失败 2 项」与抽屉里只有 6 个检查名互相矛盾。取最近一次也更诚实：重跑之后
     * 已经修好的项不该继续显示为失败。</p>
     */
    private static List<List<String>> latestDqRows(List<List<String>> rows) {
        Map<String, List<String>> latestByCheck = new java.util.TreeMap<>();
        for (List<String> row : rows) {
            String check = text(row, 2);
            if (check == null) {
                continue;
            }
            List<String> previous = latestByCheck.get(check);
            if (previous == null) {
                latestByCheck.put(check, row);
                continue;
            }
            Long current = nullableLong(row, 7);
            Long before = nullableLong(previous, 7);
            if (current != null && (before == null || current >= before)) {
                latestByCheck.put(check, row);
            }
        }
        return List.copyOf(latestByCheck.values());
    }

    private static boolean dqPassed(List<String> row) {
        Double observed = nullableDouble(row, 4);
        Double threshold = nullableDouble(row, 5);
        return observed != null && threshold != null && observed <= threshold;
    }

    private static PipelineDqCheckView toDqCheckView(List<String> row) {
        Double observed = nullableDouble(row, 4);
        Double threshold = nullableDouble(row, 5);
        boolean passed = observed != null && threshold != null && observed <= threshold;
        return new PipelineDqCheckView(
                text(row, 2),
                text(row, 3),
                observed,
                threshold,
                passed,
                text(row, 6),
                text(row, 1));
    }

    private KpiView kpi(
            List<DayView> days,
            QueryOutcome todayArrived,
            RunningCounts runningCounts,
            ScanView scan,
            PipelineAxis axis) {
        int done = 0;
        int partial = 0;
        int missing = 0;
        int noData = 0;
        int unknown = 0;
        int failedRunDays = 0;
        int overdue = 0;
        for (DayView day : days) {
            PipelineStatus overall = PipelineStatus.overall(
                    day.cells().stream().map(CellView::status).toList());
            if (overall == PipelineStatus.OK) {
                done++;
            } else if (overall == PipelineStatus.PARTIAL) {
                partial++;
            } else if (overall == PipelineStatus.MISSING) {
                missing++;
            } else if (overall == PipelineStatus.NO_DATA) {
                noData++;
            } else {
                unknown++;
            }
            if (day.run().failed()) {
                failedRunDays++;
            }
            if (day.overdue()) {
                overdue++;
            }
        }
        int bizDates = days.size();
        // assert 计数闭合：五个状态与 days 必须一一对应。
        if (done + partial + missing + noData + unknown != bizDates) {
            throw new IllegalStateException("kpi.range 计数未闭合");
        }
        return new KpiView(
                todayKpi(todayArrived),
                new RangeKpiView(bizDates, done, partial, missing, noData, unknown, failedRunDays, overdue),
                runningCounts.queued() + runningCounts.running(),
                scan,
                axis == PipelineAxis.ARRIVAL_DATE ? arrivalDays(days) : List.of());
    }

    /**
     * ARRIVAL_DATE：只重排已返回的 days，按 arrived_ms 的**展示时区日期**聚合到达量；不改 days[]。
     *
     * <p>「哪天到的」是时刻问题，跟页面显示的时刻用同一个日界（{@link #displayZone}）：
     * 若这里按 UTC 日、页面按北京时间显示，北京时间 00:00–08:00 到的批次会挂在前一日的柱子上，
     * 柱子的 tooltip 却写着第二天的时刻——两处口径必须一致。</p>
     */
    private List<PipelineCalendarView.ArrivalKpiView> arrivalDays(List<DayView> days) {
        Map<LocalDate, List<DayView>> daysByArrivalDate = new java.util.TreeMap<>();
        for (DayView day : days) {
            if (day.cells().isEmpty() || day.cells().getFirst().arrivedMs() == null) {
                continue;
            }
            Long arrivedMs = day.cells().getFirst().arrivedMs();
            LocalDate arrivalDate = Instant.ofEpochMilli(arrivedMs).atZone(displayZone).toLocalDate();
            daysByArrivalDate.computeIfAbsent(arrivalDate, ignored -> new ArrayList<>()).add(day);
        }
        List<PipelineCalendarView.ArrivalKpiView> out = new ArrayList<>();
        for (Map.Entry<LocalDate, List<DayView>> group : daysByArrivalDate.entrySet()) {
            long arrivedBytes = 0;
            long arrivedFiles = 0;
            for (DayView day : group.getValue()) {
                CellView landing = day.cells().getFirst();
                arrivedBytes += landing.bytes() == null ? 0 : landing.bytes();
                arrivedFiles += landing.files() == null ? 0 : landing.files();
            }
            out.add(new PipelineCalendarView.ArrivalKpiView(
                    group.getKey(),
                    arrivedBytes,
                    arrivedFiles,
                    group.getValue().size()));
        }
        return List.copyOf(out);
    }

    private static TodayKpiView todayKpi(QueryOutcome todayArrived) {
        List<String> today = periodRow(todayArrived, "today");
        List<String> yesterday = periodRow(todayArrived, "yesterday");
        long arrivedBytes = today == null ? 0 : longValue(today, 1);
        long arrivedFiles = today == null ? 0 : longValue(today, 2);
        int coveredBizDates = today == null ? 0 : (int) longValue(today, 3);
        long previousArrivedBytes = yesterday == null ? 0 : longValue(yesterday, 1);
        Double deltaPctVsYesterday = null;
        if (previousArrivedBytes > 0) {
            deltaPctVsYesterday = (arrivedBytes - previousArrivedBytes) * 100.0 / previousArrivedBytes;
        }
        return new TodayKpiView(
                arrivedBytes,
                arrivedFiles,
                coveredBizDates,
                deltaPctVsYesterday,
                "BYTES");
    }

    private static List<String> periodRow(QueryOutcome outcome, String period) {
        if (!outcome.available()) {
            return null;
        }
        for (List<String> row : outcome.rows()) {
            if (period.equals(text(row, 0))) {
                return row;
            }
        }
        return null;
    }

    /**
     * 库存新鲜度：只取<b>本次查询窗口内</b> LANDING 行的 {@code checked_ms} 最大值，不是全表最新。
     *
     * <p>作用域必须跟着窗口走：一次扫描写整窗，读侧也只该拿「这个窗口的库存是哪批来的」。
     * 代价是查很久以前的窗口时，那批行可能已被 retention 按 {@code checked_ms} 清掉，这里会
     * 回 {@code 未扫描}——那是诚实的（该窗口确实没有库存了），不代表扫描没跑过；页面的
     * 「最后更新」与全局状态仍在，别把它读成故障。</p>
     */
    private static ScanView scan(
            QueryOutcome landing,
            long staleCutoffMs) {
        if (!landing.available()) {
            return new ScanView(null, true);
        }
        Long lastScannedMs = null;
        for (List<String> row : landing.rows()) {
            Long checkedMs = nullableLong(row, 7);
            if (checkedMs != null && (lastScannedMs == null || checkedMs > lastScannedMs)) {
                lastScannedMs = checkedMs;
            }
        }
        boolean stale = lastScannedMs == null || lastScannedMs < staleCutoffMs;
        return new ScanView(lastScannedMs == null ? null : Instant.ofEpochMilli(lastScannedMs).toString(), stale);
    }

    private RunningCounts runStateStoreCounts() {
        if (runStateStore == null) {
            return new RunningCounts(0, 0);
        }
        try {
            return new RunningCounts(runStateStore.queuedCount(), runStateStore.runningCount());
        } catch (RuntimeException e) {
            log.warn("读取运行中作业数失败: {}", e.getMessage());
            return new RunningCounts(0, 0);
        }
    }

    private QueryOutcome queryRuns(
            LocalDate date,
            List<WarningView> warnings) {
        // runs 不按 source 过滤；ops.batch_runs 不携带 source。
        return query(
                PipelineQueryKind.RUN,
                String.format(RUNS_SQL, opsTable(LakeTables.BATCH_RUNS)),
                List.of(Date.valueOf(date), Date.valueOf(date)),
                warnings);
    }

    private QueryOutcome queryDq(
            LocalDate date,
            List<WarningView> warnings) {
        return query(
                PipelineQueryKind.DQ,
                String.format(DQ_SQL, opsTable(LakeTables.DQ_RESULTS)),
                List.of(Date.valueOf(date), Date.valueOf(date)),
                warnings);
    }

    private QueryOutcome queryBronzeBatches(
            LocalDate date,
            List<WarningView> warnings) {
        return query(
                PipelineQueryKind.ODS,
                String.format(BRONZE_BATCHES_SQL, databaseTable(LakeTables.BRONZE_ORDERS)),
                List.of(date.atStartOfDay(), date.plusDays(1).atStartOfDay()),
                warnings);
    }

    private QueryOutcome queryLandingScans(
            LocalDate date,
            String source,
            List<WarningView> warnings) {
        return query(
                PipelineQueryKind.LANDING,
                String.format(LANDING_SCANS_SQL, opsTable(LakeTables.DATA_READINESS)),
                List.of(source, Date.valueOf(date)),
                warnings);
    }

    /**
     * 库存扫描行 → 视图。{@code repeat=true} 表示这一行与前面某行是同一批文件（{@code arrived_ms} 相同），
     * 只是又扫了一遍——前端据此把「复扫」与「真重投」区分开，否则一天扫十次会被读成到了十批。
     */
    private static List<PipelineLandingScanView> toLandingScans(List<List<String>> rows) {
        List<PipelineLandingScanView> scans = new ArrayList<>(rows.size());
        java.util.Set<Long> seen = new java.util.HashSet<>();
        for (List<String> row : rows) {
            Long arrivedMs = nullableLong(row, 1);
            boolean repeat = arrivedMs != null && !seen.add(arrivedMs);
            scans.add(new PipelineLandingScanView(
                    nullableLong(row, 0),
                    arrivedMs,
                    nullableLong(row, 2),
                    nullableLong(row, 3),
                    booleanValueAt(row, 4),
                    text(row, 5),
                    text(row, 6),
                    repeat));
        }
        return scans;
    }

    /**
     * DWD/ADS 的写入记录：优先列账本里的每次真实写入（带 run_id；首次完成 / 重写），
     * 账本没覆盖到的留存时刻再如实补成推断行（最早留存写入 / 最近写入，runId=null）。
     *
     * <p>一张子表必须能解释格上的「写入 ×N 次」与「首末」：格上给几个时刻，这里就列几条
     * （同刻去重）——账本事件优先占位，节点上的首末口径如果不在账本里再补推断行。
     * 这样 2026-12-16 这类被重写过的日子至少能关联到实际写过它的运行，而账本启用前
     * 无法反推的运行仍诚实留空，不编一个 run。</p>
     */
    private static List<PipelineLayerWriteView> toLayerWrites(
            DayView day,
            List<List<String>> progressRows) {
        List<PipelineLayerWriteView> writes = new ArrayList<>();
        for (CellView cell : day.cells()) {
            if (cell.layer() != PipelineLayer.DWD && cell.layer() != PipelineLayer.ADS) {
                continue;
            }
            String layer = cell.layer().name();
            LayerWriteSummary summary = layerWriteSummary(progressRows, layer);
            String basis = cell.lastWriteBasis();
            Long basisMs = cell.lastUpdatedMs();
            Long first = cell.firstTimeMs();
            Long last = cell.lastTimeMs();
            List<Long> seen = new ArrayList<>();
            for (LayerWriteEvent event : summary.events()) {
                if (matchesMoment(seen, event.writtenMs())) {
                    continue;
                }
                seen.add(event.writtenMs());
                writes.add(new PipelineLayerWriteView(
                        layer,
                        event.firstDone() ? CompletionView.FIRST_DONE : PipelineLayerWriteView.REWRITE,
                        event.writtenMs(),
                        event.runId()));
            }
            if (first != null && !sameMoment(first, basisMs) && !matchesMoment(seen, first)) {
                // 比首次完成更早的旧行痕迹：DWD 的 MERGE 会保留没被更新过的行，只可能是「最早留存写入」
                seen.add(first);
                writes.add(new PipelineLayerWriteView(layer, CompletionView.EARLIEST_WRITE, first, null));
            }
            if (basisMs != null && !matchesMoment(seen, basisMs)) {
                seen.add(basisMs);
                String rowBasis = basis == null ? CompletionView.FIRST_DONE : basis;
                writes.add(new PipelineLayerWriteView(
                        layer,
                        rowBasis,
                        basisMs,
                        CompletionView.FIRST_DONE.equals(rowBasis) ? summary.firstDoneRunId() : null));
            }
            if (last != null && !matchesMoment(seen, last)) {
                seen.add(last);
                writes.add(new PipelineLayerWriteView(layer, CompletionView.LAST_WRITE, last, null));
            }
        }
        writes.sort(java.util.Comparator
                .comparing(PipelineLayerWriteView::atMs)
                .thenComparing(PipelineLayerWriteView::layer));
        return writes;
    }

    private static PipelineRunView toRunView(List<String> row) {
        return new PipelineRunView(
                text(row, 1),
                text(row, 2),
                text(row, 3),
                nullableInteger(row),
                text(row, 5),
                nullableLong(row, 8),
                nullableLong(row, 6),
                nullableLong(row, 7),
                text(row, 9));
    }

    private static PipelineBronzeBatchView toBronzeBatchView(List<String> row) {
        Long firstIngestMs = nullableLong(row, 3);
        Long lastIngestMs = nullableLong(row, 4);
        return new PipelineBronzeBatchView(
                text(row, 0),
                parseOutputDate(text(row, 1)),
                longValue(row, 2),
                firstIngestMs == null ? null : Instant.ofEpochMilli(firstIngestMs).toString(),
                lastIngestMs == null ? null : Instant.ofEpochMilli(lastIngestMs).toString());
    }

    /**
     * 有新数据但缺少 readiness-scan 库存覆盖时的提醒。
     *
     * <p>LANDING 格完全由 INVENTORY 行物化；库存查询本身失败（landingAvailable=false）时
     * 不提醒——那是「这次没读到」，不是「没执行扫描」。只有查询成功、且 bronze/silver/gold
     * 任一有行（说明数据确实到了），而该日没有可用的 INVENTORY 行时，或者有扫描但入湖晚于
     * 最近一次扫描时，才提醒用户先执行 readiness-scan。</p>
     */
    private static ScanReminderView scanReminderFor(
            LocalDate date,
            boolean landingAvailable,
            List<String> landingRow,
            CellView odsCell,
            CellView dwdCell,
            CellView adsCell) {
        if (!landingAvailable) {
            return null;
        }
        String evidence = dataEvidence(odsCell, dwdCell, adsCell);
        if (evidence == null) {
            return null;
        }
        if (landingRow == null) {
            return new ScanReminderView(
                    date,
                    ScanReminderView.NOT_SCANNED,
                    null,
                    null,
                    evidence,
                    "该日已有新数据（" + evidence + "），但还没有执行 readiness-scan（没有库存记录）；"
                            + "判断数据是否到达依赖库存扫描，请先执行 readiness-scan 任务。");
        }
        Long checkedMs = nullableLong(landingRow, 7);
        if (checkedMs == null) {
            return new ScanReminderView(
                    date,
                    ScanReminderView.NOT_SCANNED,
                    null,
                    null,
                    evidence,
                    "该日已有新数据（" + evidence + "），但库存记录缺少扫描时刻（readiness-scan 未完整执行）；"
                            + "请先执行 readiness-scan 任务刷新库存。");
        }
        Long ingestMs = odsCell.lastTimeMs();
        if (ingestMs != null && ingestMs > checkedMs) {
            return new ScanReminderView(
                    date,
                    ScanReminderView.NEW_DATA_AFTER_SCAN,
                    Instant.ofEpochMilli(checkedMs).toString(),
                    ingestMs,
                    evidence,
                    "该日已有新数据（" + evidence + "），但最近一次 readiness-scan 扫描早于入湖时刻；"
                            + "请先执行 readiness-scan 任务刷新库存后再判断到达状态。");
        }
        return null;
    }

    /** 已读到的非零数据量证据；只有查询成功且字段非 null 才计入，读不到不能当「有新数据」。 */
    private static String dataEvidence(
            CellView odsCell,
            CellView dwdCell,
            CellView adsCell) {
        List<String> parts = new ArrayList<>();
        Long ingestRows = odsCell.ingestRows();
        if (ingestRows != null && ingestRows > 0) {
            Long batches = odsCell.batches();
            String batchNote = batches == null ? "" : "（" + batches + " 批）";
            parts.add("bronze 入湖 " + ingestRows + " 行" + batchNote);
        } else if (odsCell.bizRows() != null && odsCell.bizRows() > 0) {
            parts.add("bronze 业务日 " + odsCell.bizRows() + " 行");
        }
        if (dwdCell.rows() != null && dwdCell.rows() > 0) {
            parts.add("silver " + dwdCell.rows() + " 行");
        }
        if (adsCell.rows() != null && adsCell.rows() > 0) {
            parts.add("gold " + adsCell.rows() + " 行");
        }
        if (parts.isEmpty()) {
            return null;
        }
        return String.join("、", parts);
    }

    private static String nextAction(
            LocalDate date,
            DayView day,
            ScanReminderView scanReminder) {
        if (scanReminder != null) {
            return scanReminder.message() + "\nbin/dev-batch.sh --job readiness-scan";
        }
        List<PipelineStatus> states = day.cells().stream().map(CellView::status).toList();
        PipelineStatus overall = PipelineStatus.overall(states);
        if (overall == PipelineStatus.OK && !day.overdue()) {
            if (day.reconcile() == null) {
                // 「四层都有行」不等于「对过账」：没有对账口径时残差无从判断，
                // 这句话不能说成「对账无残差」，否则抽屉里「没有对账数据」与它自相矛盾。
                return "该日四层状态正常，但这一天没有可用的跨层对账（对账查询失败，"
                        + "或该日窗口内没有事件归属）：残差无从判断，别把「没有数字」当成「已经对平」。";
            }
            return "该日四层均已处理且对账无残差；无需操作。";
        }
        if (states.contains(PipelineStatus.UNKNOWN)) {
            // 读不到的层不能当「没处理」：查询失败/库存未扫描都归 UNKNOWN，
            // 这时候给一条回填命令等于让运维按猜测动手（§3 原则 3：不可解释的数字不上页面）
            return "该日有层读不到（见 warnings 与「库存扫描于」时间）：先确认是查询失败、库存未扫描，"
                    + "还是确实缺数据，再决定是否回填。";
        }
        boolean downstreamGap = day.cells().stream().skip(1)
                .anyMatch(cell -> cell.status() == PipelineStatus.MISSING
                        || cell.status() == PipelineStatus.PARTIAL);
        // 落地已就绪但 ODS 还是 MISSING = 还没 ingest，应先跑 ingest；
        // 否则会误导用户去跑没有源数据的 transform --backfill。
        boolean ingestPending = day.cells().get(1).status() == PipelineStatus.MISSING;
        boolean transformSide = downstreamGap && !ingestPending
                && day.cells().getFirst().ready() == Boolean.TRUE;
        String backfillJob = transformSide ? "transform" : "ingest";
        // 回填命令必须带 --backfill-key：BatchApp 在 --backfill 时走 RunIds.resolveBackfill，
        // 缺这个参数会直接失败。key 用「作业名-日期」，与服务端自动生成的键同一约定。
        String command = "bin/dev-batch.sh --job " + backfillJob + " --backfill --logical-date " + date
                + " --backfill-key " + backfillJob + "-" + date;
        return "该日存在缺口或残差；先核对根因，再复制执行（只给文本，不在页面触发）：\n" + command;
    }

    private QueryOutcome query(
            PipelineQueryKind layer,
            String sql,
            List<Object> params,
            List<WarningView> warnings) {
        try {
            QueryResult queryResult = queryService.executeQuiet(sql, null, params.toArray());
            List<List<String>> rows = queryResult.rows() == null ? List.of() : queryResult.rows();
            return new QueryOutcome(true, List.copyOf(rows));
        } catch (RuntimeException e) {
            if (cancelled(e)) {
                // 浏览器换窗口/刷新会让这次请求被取消，JDBC 随即中断。它不是「这一层读不到」，
                // 记 WARN 会把一次页面操作刷成一屏假故障；但对并发等在同一 key 上的调用方，
                // 这一层确实没有数——照旧给 unknown，只是换个 code（同样不写缓存）。
                log.debug("管道日历 {} 查询被取消: {}", layer, e.getMessage());
                warnings.add(new WarningView(layer.name(), "QUERY_CANCELLED", "请求已取消，本层这次没取到数；重新加载即可"));
                return new QueryOutcome(false, List.of());
            }
            String rawMessage = e.getMessage() == null ? e.toString() : e.getMessage();
            log.warn("管道日历 {} 查询失败: {}", layer, rawMessage);
            warnings.add(new WarningView(layer.name(), "QUERY_FAILED", "该层读取失败；请查看服务日志"));
            return new QueryOutcome(false, List.of());
        }
    }

    /** 取消是「调用方不要了」，不是数据/依赖出错：沿 cause 链看中断类异常，也看线程中断位。 */
    private static boolean cancelled(Throwable error) {
        if (Thread.currentThread().isInterrupted()) {
            return true;
        }
        for (Throwable cursor = error; cursor != null; cursor = cursor.getCause()) {
            if (cursor instanceof InterruptedException
                    || cursor instanceof java.io.InterruptedIOException
                    || cursor instanceof java.util.concurrent.CancellationException) {
                return true;
            }
            if (cursor.getCause() == cursor) {
                break;
            }
        }
        return false;
    }

    private String source(String sourceRaw) {
        if (sourceRaw != null && !sourceRaw.isBlank()) {
            return sourceRaw.trim();
        }
        String configured = ReadinessService.defaultSourceName(properties);
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        return "orders";
    }

    private static PipelineAxis axis(String axisRaw) {
        if (axisRaw == null || axisRaw.isBlank()) {
            return PipelineAxis.BIZ_DATE;
        }
        try {
            return PipelineAxis.valueOf(axisRaw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw badRequest("axis 只能取 BIZ_DATE 或 ARRIVAL_DATE: " + axisRaw);
        }
    }

    /** 视图：显式参数优先，省略时按角色默认（运维看矩阵、消费方看月历）。 */
    private static PipelineView view(String viewRaw, List<String> roles) {
        try {
            PipelineView explicit = PipelineView.parse(viewRaw);
            return explicit == null ? PipelineView.defaultFor(roles) : explicit;
        } catch (IllegalArgumentException e) {
            throw badRequest("view 只能取 MATRIX 或 CALENDAR: " + viewRaw);
        }
    }

    private static void validateRange(LocalDate from, LocalDate to) {
        if (from.isAfter(to)) {
            throw badRequest("from 不能晚于 to");
        }
        long span = to.toEpochDay() - from.toEpochDay() + 1;
        if (span > PipelineLimits.MAX_WINDOW_DAYS) {
            throw badRequest("查询跨度最多 " + PipelineLimits.MAX_WINDOW_DAYS + " 天；请分批查询，不截断结果");
        }
    }

    private static ApiException badRequest(String message) {
        return new ApiException(ErrorCode.CLIENT_BAD_REQUEST, message, Map.of());
    }

    private int readinessTtlMinutes() {
        return Math.max(0, properties.getBatch().getReadinessTtlMinutes());
    }

    private int arrivalDeadlineHour() {
        return platformConfig.getInt(
                "platform.pipeline.arrival-deadline-hour",
                properties.getPipeline().getArrivalDeadlineHour());
    }

    private int reconcileGraceDays() {
        int configured = platformConfig.getInt(
                "platform.pipeline.reconcile-grace-days",
                properties.getPipeline().getReconcileGraceDays());
        return Math.max(0, configured);
    }

    private long cacheTtlNanos() {
        return Duration.ofSeconds(Math.max(0, properties.getPipeline().getCacheSeconds())).toNanos();
    }

    private String opsTable(String tableName) {
        return identifier(platformConfig.catalogName()) + "." + LakeTables.OPS_SCHEMA + "." + tableName;
    }

    private String databaseTable(String tableName) {
        return identifier(platformConfig.catalogName()) + "." + identifier(platformConfig.database()) + "." + tableName;
    }

    private static String identifier(String raw) {
        if (raw == null || !IDENTIFIER.matcher(raw).matches()) {
            throw new IllegalStateException("非法数据库标识符: " + raw);
        }
        return raw;
    }

    private static Map<LocalDate, List<String>> byDate(List<List<String>> rows) {
        Map<LocalDate, List<String>> out = new LinkedHashMap<>();
        for (List<String> row : rows) {
            LocalDate date = parseOutputDate(text(row, 0));
            if (date != null) {
                out.putIfAbsent(date, row);
            }
        }
        return out;
    }

    private static Map<LocalDate, List<List<String>>> groupByDate(List<List<String>> rows) {
        Map<LocalDate, List<List<String>>> out = new LinkedHashMap<>();
        for (List<String> row : rows) {
            LocalDate date = parseOutputDate(text(row, 0));
            if (date != null) {
                out.computeIfAbsent(date, ignored -> new ArrayList<>()).add(row);
            }
        }
        return out;
    }

    private static LocalDate parseOutputDate(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String value = raw.trim();
        if (value.length() > 10 && value.charAt(10) == 'T') {
            value = value.substring(0, 10);
        } else if (value.length() > 10 && value.charAt(10) == ' ') {
            value = value.substring(0, 10);
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static String text(List<String> row, int index) {
        if (row == null || index >= row.size()) {
            return null;
        }
        return row.get(index);
    }

    private static long longValue(
            List<String> row,
            int index) {
        Long value = nullableLong(row, index);
        return value == null ? (long) 0 : value;
    }

    private static Long nullableLong(List<String> row, int index) {
        String value = text(row, index);
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            // Trino 可能把整数渲染成 decimal；BIGINT 输出异常时不把 unknown 当 0。
            try {
                return new BigDecimal(value.trim()).longValueExact();
            } catch (ArithmeticException | NumberFormatException numberFormatException) {
                return null;
            }
        }
    }

    private static Integer nullableInteger(List<String> row) {
        Long value = nullableLong(row, 4);
        return value == null ? null : value.intValue();
    }

    private static Double nullableDouble(List<String> row, int index) {
        String value = text(row, index);
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Double.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static BigDecimal decimalValue(
            List<String> row) {
        String value = text(row, 3);
        if (value == null || value.isBlank()) {
            return BigDecimal.ZERO;
        }
        try {
            return new BigDecimal(value.trim());
        } catch (NumberFormatException e) {
            return BigDecimal.ZERO;
        }
    }

    private static boolean booleanValue(List<String> row) {
        Boolean value = booleanValueAt(row, 1);
        return Boolean.TRUE.equals(value);
    }

    /** 三态布尔：null = 这一列没读到（不把「没读到」当成 false）。 */
    private static Boolean booleanValueAt(
            List<String> row,
            int index) {
        String value = text(row, index);
        if (value == null || value.isBlank()) {
            return null;
        }
        return "true".equalsIgnoreCase(value) || "1".equals(value);
    }

    private record QueryOutcome(boolean available, List<List<String>> rows) {
    }

    /** 一次 load 的产物：对外的矩阵视图 + 只给单日抽屉用的旁注事实（含已查出的进度账本行）。 */
    private record LoadedCalendar(
            PipelineCalendarView view,
            Long unattributedBronzeRows,
            Map<LocalDate, List<List<String>>> progressByDate) {
    }

    private record RunningCounts(int queued, int running) {
    }

    private record CacheKey(
            String source,
            LocalDate from,
            LocalDate to,
            PipelineAxis axis,
            PipelineView view) {
    }

    private record CacheEntry(long cachedAtNanos, PipelineCalendarView value) {
        boolean isFresh(long nowNanos, long ttlNanos) {
            return ttlNanos > 0 && nowNanos - cachedAtNanos < ttlNanos;
        }
    }
}
