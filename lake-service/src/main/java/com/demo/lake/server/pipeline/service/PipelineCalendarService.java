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
import java.util.regex.Pattern;

/** P0-3：从 LANDING/ODS/DWD/ADS + RUN/DQ 派生日期 × 层矩阵；只读、短 TTL、单飞。 */
@Service
@Slf4j
public class PipelineCalendarService {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final BigDecimal GMV_TOLERANCE = BigDecimal.valueOf(0.01);
    private static final String NOT_CHECKED = "NOT_CHECKED";
    /** 缓存条目上限：区间/源都是用户可选的，不设上限就是一条只增不减的内存 */
    private static final int CACHE_MAX_ENTRIES = 32;
    /**
     * 单日抽屉往前多看几天。
     *
     * <p>对账的 {@code E(D)} 是「订单的<b>最新事件</b>落在 D」（§4.4）。单日窗口里「当天最新」会被当成
     * 「全局最新」，把次日以后被新事件搬走的订单误算成 {@code lateMissing}：同一天就是抽屉报
     * {@code PARTIAL} + 一条回填命令、而矩阵报 {@code OK}（§6.2 的抽屉与 §6.1 的表关于同一天自相矛盾）。
     * 一周的「右侧看穿」足够覆盖正常的搬日与退款（迟到宽限默认 D+3），成本与 14 天矩阵同量级。</p>
     */
    private static final int DRAWER_LOOKAHEAD_DAYS = 7;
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
                   CAST(to_unixtime(first_ingest) * 1000 AS BIGINT) AS first_ingest_ms,
                   CAST(to_unixtime(last_ingest) * 1000 AS BIGINT) AS last_ingest_ms,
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
     * <p>{@code source_dt IS NOT NULL}：迁移前的历史行没有投递日，而 Trino 的 {@code max_by}
     * 遇到最大计数对应的 value 为 NULL 时整列返回 NULL，会把正常一天也标成「无投递日」。</p>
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
            dominant AS (
              SELECT dt, max_by(source_dt, n) AS source_dt FROM delivered GROUP BY dt
            ),
            joined AS (
              SELECT l.dt, l.order_id, l.ingest_time, t.last_processed, s.order_id AS silver_order
              FROM latest l
              LEFT JOIN %s s ON s.order_id = l.order_id AND s.dt = l.dt
              LEFT JOIN (
                SELECT dt, max(updated_at) AS last_processed FROM %s
                WHERE dt BETWEEN ? AND ? GROUP BY dt
              ) t ON t.dt = l.dt
            )
            SELECT b.dt, b.biz_rows, b.distinct_orders,
                   count(j.order_id) AS expected,
                   count(j.silver_order) AS in_silver_same_day,
                   sum(CASE WHEN j.silver_order IS NULL
                             AND (j.last_processed IS NULL OR j.ingest_time > j.last_processed)
                            THEN 1 ELSE 0 END) AS late_missing,
                   sum(CASE WHEN j.silver_order IS NULL
                             AND j.last_processed IS NOT NULL AND j.ingest_time <= j.last_processed
                            THEN 1 ELSE 0 END) AS stale_missing,
                   d.source_dt
            FROM biz b
            LEFT JOIN joined j ON j.dt = b.dt
            LEFT JOIN dominant d ON d.dt = b.dt
            GROUP BY b.dt, b.biz_rows, b.distinct_orders, d.source_dt
            ORDER BY 1
            """;

    private static final String SILVER_SQL = """
            SELECT dt,
                   count(*) AS row_cnt,
                   sum(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
                   sum(CASE WHEN status <> 'CANCELLED' THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END) AS silver_gmv,
                   CAST(to_unixtime(max(updated_at)) * 1000 AS BIGINT) AS last_updated_ms,
                   CAST(to_unixtime(min(updated_at)) * 1000 AS BIGINT) AS first_updated_ms,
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
                   CAST(to_unixtime(max(updated_at)) * 1000 AS BIGINT) AS last_updated_ms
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
     * 首次完成记账：一天最多两行（DWD / ADS）。没有行就是没有首条记录——启用记账之前就已处理完的日子
     * （永远补不回来），或该层那一轮根本没写过；调用方退回「最近写入」并如实标注（§4.7 / §7.2）。
     */
    private static final String PROGRESS_SQL = """
            SELECT logical_date, layer, first_done_ms, first_run_id
            FROM %s
            WHERE logical_date BETWEEN ? AND ?
            ORDER BY logical_date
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
     * 按 {@code run_id} 分组的入湖明细：一个 run 就是一批，行数直接用 {@code count(*)}。
     *
     * <p>{@code min/max(ingest_time)} 在同一个 run 内<b>必然相等</b>：{@code IngestJob} 一次运行
     * 只发一条 {@code INSERT INTO bronze ... SELECT ..., CURRENT_TIMESTAMP()}，Spark 的
     * {@code current_timestamp()} 在整条 query 内取同一个 query-start 时刻。所以这两列不是
     * 「这批写了多久」，页面只显示一个「入湖时刻」；重投的轮数由 {@code run_id} 的个数给出。</p>
     */
    private static final String BRONZE_BATCHES_SQL = """
            SELECT run_id,
                   count(*) AS row_cnt,
                   CAST(to_unixtime(min(ingest_time)) * 1000 AS BIGINT) AS first_ingest_ms,
                   CAST(to_unixtime(max(ingest_time)) * 1000 AS BIGINT) AS last_ingest_ms
            FROM %s
            WHERE source_dt = ?
            GROUP BY run_id
            ORDER BY min(ingest_time)
            """;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final RunStateStore runStateStore;
    private final Clock clock;

    private final ConcurrentHashMap<CacheKey, CacheEntry> cache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<CacheKey, CompletableFuture<PipelineCalendarView>> inFlight =
            new ConcurrentHashMap<>();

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

    /** 单日详情；返回四层、RUN/DQ、bronze 批次和一条可复制的后续命令。 */
    public PipelineDayView day(
            LocalDate dateRaw,
            String sourceRaw) {
        LocalDate date = dateRaw;
        String source = source(sourceRaw);
        // §6.2 / §6.4：抽屉不进缓存，每次现查。这里直接 load 而不走 cached：既不读也不写缓存，
        // 也不与矩阵的 in-flight 合并，否则新鲜度仍被 120s TTL 绑住。
        // 右端往后多看 {@link #DRAWER_LOOKAHEAD_DAYS} 天，否则单日窗口的对账 E(D) 会把搬走的订单
        // 算成漏处理，与矩阵同一天一个 OK 一个 PARTIAL。
        LocalDate windowTo = date.plusDays(DRAWER_LOOKAHEAD_DAYS);
        CacheKey key = new CacheKey(source, date, windowTo, PipelineAxis.BIZ_DATE, PipelineView.MATRIX);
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
        List<PipelineLayerWriteView> layerWrites =
                toLayerWrites(day, queryProgress(date, warnings).rows());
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
            CacheEntry checked = cache.get(key);
            if (checked != null && checked.isFresh(System.nanoTime(), cacheTtlNanos())) {
                proposed.complete(checked.value());
                return checked.value();
            }
            PipelineCalendarView loaded = load(key).view();
            long cachedAtNanos = System.nanoTime();
            if (cacheable(loaded)) {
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
        // 对账事件窗口右端：展示窗口「多一天」（§4.4）。这里是<b>排他</b>上界，所以要 to+2——
        // 传 to+1 只能覆盖到 to 当天 24:00，等于没有缓冲：次日把订单搬走的那些单会被算成
        // staleMissing（「该处理却没处理」），窗口最后一天必然报红（真实数据里 12-15 有 8 单在
        // 12-16 被搬走，矩阵因此 PARTIAL，而抽屉看穿一周却是 OK）。
        LocalDate queryTo = key.to().plusDays(2);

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
                String.format(PROGRESS_SQL, opsTable(LakeTables.LAYER_PROGRESS)),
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

            // 首次完成记账要先取：DWD/ADS 格的时间列要用它决定「首次完成」还是「最近写入」
            Long dwdFirstDoneMs = firstDone(dayProgress, "DWD");
            Long adsFirstDoneMs = firstDone(dayProgress, "ADS");

            CellView landingCell = landingCell(landing.available(), landingRow, staleCutoffMs);
            CellView odsCell = odsCell(odsSourceDt.available(), reconcile.available(), odsRow, reconcileRow,
                    landingCell.files() != null && landingCell.files() > 0);
            CellView dwdCell = dwdCell(reconcile.available(), silver.available(), reconcileRow, silverRow,
                    date, utcToday, reconcileGraceDays, dwdFirstDoneMs, odsCell.status());
            CellView adsCell = adsCell(reconcile.available(), silver.available(), gold.available(),
                    reconcileRow, silverRow, goldRow, adsFirstDoneMs, odsCell.status(), dwdCell.status());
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
            CompletionView completion = completion(dwdCell, adsCell, dwdFirstDoneMs, adsFirstDoneMs);
            LatencyView latency = latency(landingCell, dwdCell, adsCell, dwdFirstDoneMs, adsFirstDoneMs);
            boolean inventoryFresh = landingCell.checkedAt() != null
                    && !landingCell.stale();
            boolean landingNeedsAttention = cells.getFirst().status() == PipelineStatus.NO_DATA
                    || cells.getFirst().status() == PipelineStatus.MISSING
                    || landingCell.ready() != Boolean.TRUE;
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
        return new LoadedCalendar(view, unattributedBronzeRows);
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
        long files = longValue(row, 3);
        boolean ready = booleanValue(row);
        PipelineStatus status = PipelineStatus.landing(true, files, ready);
        Long checkedMs = nullableLong(row, 7);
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

    private static CellView dwdCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            LocalDate date,
            LocalDate today,
            int reconcileGraceDays,
            Long firstDoneMs,
            PipelineStatus odsStatus) {
        if (!reconcileAvailable || !silverAvailable) {
            return CellView.unknown(PipelineLayer.DWD);
        }
        long rows = silverRow == null ? 0 : longValue(silverRow, 1);
        long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1);
        long staleMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 6);
        long lateMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 5);
        boolean lateMissingEscalated = lateMissing > 0
                && lateMissingEscalated(date, today, reconcileGraceDays);
        PipelineStatus status = capByUpstream(
                PipelineStatus.downstream(rows, bizRows > 0, staleMissing > 0 || lateMissingEscalated),
                odsStatus,
                rows);
        Long lastWriteMs = silverRow == null ? null : nullableLong(silverRow, 4);
        Long earliestWriteMs = silverRow == null ? null : nullableLong(silverRow, 5);
        // 写入次数：silver 用 MERGE 只更新有变化的行，每次会改动的 run 留下一种 updated_at，
        // 所以不同 updated_at 的个数是「留存写入次数」的下限（完全没改动任何行的 run 不留痕）。
        // 数不出时给 null，不编一个 1；ADS 是 INSERT OVERWRITE 覆盖写，数不出（见 adsCell）。
        Long writeRounds = silverRow == null ? null : nullableLong(silverRow, 6);
        // silver 走 MERGE，只更新有变化的行：没被迟到数据碰过的旧行保留首次写入时的
        // updated_at，所以 min(updated_at) 就是这一天现存最早的一次写入。
        // 只有一种 updated_at 时 min == max，也照实标最早留存写入（可能只写过一次），
        // 不再写成「最近写入」——那会让同一天四层里 DWD 的标签跟 ADS 的首次完成对不上。
        // 它仍弱于记账（更早的行若全被后续更新覆盖就推不准），所以单独标 EARLIEST_WRITE，
        // 不冒充 FIRST_DONE；ADS 是 INSERT OVERWRITE 全量刷新，min == max，用不上这条。
        boolean inferEarliest = firstDoneMs == null && earliestWriteMs != null;
        Long shownMs;
        String basis;
        Long firstTimeMs;
        if (firstDoneMs != null) {
            shownMs = firstDoneMs;
            basis = CompletionView.FIRST_DONE;
            // 首 = 本层最早留下的写入时刻：silver MERGE 保留未被更新过的旧行，
            // 所以 min(updated_at) 可能早于首次完成记账（比如 12-15 的行 12-14 就写进来过），
            // 首末列与写入次数（distinct updated_at）必须用同一套留存痕迹，不能一个说 2 次一个只给一个时刻。
            firstTimeMs = earliestWriteMs != null ? Math.min(firstDoneMs, earliestWriteMs) : firstDoneMs;
        } else if (inferEarliest) {
            shownMs = earliestWriteMs;
            basis = CompletionView.EARLIEST_WRITE;
            firstTimeMs = earliestWriteMs;
        } else {
            shownMs = lastWriteMs;
            basis = lastWriteMs == null ? null : CompletionView.LAST_WRITE;
            firstTimeMs = null;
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
                lastWriteMs,
                writeRounds == null ? null : writeRounds.intValue());
    }

    private static CellView adsCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            boolean goldAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            List<String> goldRow,
            Long firstDoneMs,
            PipelineStatus odsStatus,
            PipelineStatus dwdStatus) {
        if (!reconcileAvailable || !silverAvailable || !goldAvailable) {
            return CellView.unknown(PipelineLayer.ADS);
        }
        ReconciliationView reconciliation = reconciliation(reconcileRow, silverRow, goldRow);
        long rows = goldRow == null ? 0 : longValue(goldRow, 1);
        long silverRows = silverRow == null ? 0 : longValue(silverRow, 1);
        boolean identity1Residual = reconciliation.goldOrderCntDelta() != 0;
        boolean identity2Residual = reconciliation.goldGmvDelta().abs().compareTo(GMV_TOLERANCE) > 0;
        boolean upstreamBroken = isUpstreamDefect(odsStatus) || isUpstreamDefect(dwdStatus);
        PipelineStatus status = PipelineStatus.downstream(rows, silverRows > 0, identity1Residual || identity2Residual);
        if (upstreamBroken) {
            status = rows > 0 ? PipelineStatus.PARTIAL : PipelineStatus.MISSING;
        }
        Long lastWriteMs = goldRow == null ? null : nullableLong(goldRow, 4);
        Long shownMs = firstDoneMs != null ? firstDoneMs : lastWriteMs;
        String basis = firstDoneMs != null
                ? CompletionView.FIRST_DONE
                : (lastWriteMs == null ? null : CompletionView.LAST_WRITE);
        BigDecimal gmv = goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow);
        long orderCnt = goldRow == null ? 0 : longValue(goldRow, 2);
        // ADS 是 INSERT OVERWRITE 覆盖写，表里只剩最近一次的 updated_at，中间历史没有；
        // 能看到的写入时刻只有「首次完成记账」与「最近写入」两个：不同就是 2 次，相同或没记账就是 1 次。
        // 这是可观测次数的下限，不能说成精确处理次数，但至少与首末列/其它层的 ×N 对齐。
        Integer adsRounds = lastWriteMs == null
                ? null
                : (firstDoneMs != null && !firstDoneMs.equals(lastWriteMs) ? 2 : 1);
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
                firstDoneMs,
                lastWriteMs,
                adsRounds);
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
        long silverRows = silverRow == null ? 0 : longValue(silverRow, 1);
        long cancelled = silverRow == null ? 0 : longValue(silverRow, 2);
        BigDecimal silverGmv = silverRow == null ? BigDecimal.ZERO : decimalValue(silverRow);
        long goldOrderCnt = goldRow == null ? 0 : longValue(goldRow, 2);
        BigDecimal goldGmv = goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow);
        long nonCancelled = silverRows - cancelled;
        return new ReconciliationView(
                expected,
                bizRows - distinctOrders,
                distinctOrders - expected,
                cancelled,
                lateMissing,
                staleMissing,
                silverRows - inSilverSameDay,
                goldOrderCnt - nonCancelled,
                goldGmv.subtract(silverGmv));
    }

    /** 纯函数：D + reconcile-grace-days 之内灰标，超过后 lateMissing 才转黄。 */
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

    /** 记账行：[logical_date, layer, first_done_ms]；同一天每个层至多一行。 */
    private static Long firstDone(
            List<List<String>> progressRows,
            String layer) {
        for (List<String> row : progressRows) {
            if (layer.equals(text(row, 1))) {
                return nullableLong(row, 2);
            }
        }
        return null;
    }

    /**
     * 到达 → DWD / ADS 的耗时，起点取<b>首次到达</b>（没有首次时退回 {@code arrivedMs}），
     * 终点优先取首次完成记账。
     *
     * <p>同一天重投过时 {@code arrivedMs} 会变成最近一次到达的时刻；拿它算延迟会把
     * 「首日到达、隔天才处理」的账算成「最近一次重投后 29 分钟就处理完了」。
     * 延迟的口径是「数据最早什么时候到、什么时候处理完」，所以起点必须是首次到达——
     * 与页面上「到达时间」列展示的口径一致。最近一次到达只用于到达时间列的副行/今日到达归集。</p>
     *
     * <p>{@code dwdFirstDoneMs} / {@code adsFirstDoneMs} 为 null 时退回该层的 {@code max(updated_at)}：
     * 这是「最近写入」，含后来重算的时间，所以字段值本身没错，只是口径更弱——由
     * {@link CompletionView#basis()} 告诉页面该写哪一个词。</p>
     */
    private static LatencyView latency(
            CellView landing,
            CellView dwd,
            CellView ads,
            Long dwdFirstDoneMs,
            Long adsFirstDoneMs) {
        Long arrivedMs = landing.firstTimeMs() == null ? landing.arrivedMs() : landing.firstTimeMs();
        Long dwdDoneMs = dwdFirstDoneMs != null
                ? dwdFirstDoneMs
                : (dwd.firstTimeMs() != null ? dwd.firstTimeMs() : dwd.lastUpdatedMs());
        Long adsDoneMs = adsFirstDoneMs == null ? ads.lastUpdatedMs() : adsFirstDoneMs;
        Long arriveToDwdMs = durationSinceArrival(arrivedMs, dwdDoneMs);
        Long adsOrDwdDoneMs = adsDoneMs == null ? dwdDoneMs : adsDoneMs;
        Long arriveToAdsMs = durationSinceArrival(arrivedMs, adsOrDwdDoneMs);
        return new LatencyView(arriveToDwdMs, arriveToAdsMs);
    }

    private static Long durationSinceArrival(
            Long arrivedMs,
            Long doneMs) {
        if (arrivedMs == null || doneMs == null) {
            return null;
        }
        // 结束早于开始 = 这两个时刻不是同一批数据的故事（典型：上游重投，文件 mtime 比处理时刻还新）。
        // 负数会被读成"负的延迟"，比留空更误导；这类情况在 run 明细里能看出是重投。
        if (doneMs < arrivedMs) {
            return null;
        }
        return doneMs - arrivedMs;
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
                List.of(Date.valueOf(date)),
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

    private QueryOutcome queryProgress(
            LocalDate date,
            List<WarningView> warnings) {
        return query(
                PipelineQueryKind.PROGRESS,
                String.format(PROGRESS_SQL, opsTable(LakeTables.LAYER_PROGRESS)),
                List.of(Date.valueOf(date), Date.valueOf(date)),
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
     * DWD/ADS 的写入痕迹：只可能有两类——首次完成记账与 {@code max(updated_at)}。
     * 覆盖写不留中间记录，这里如实只列这两条，不拿作业运行记录冒充「这一天的处理次数」。
     */
    private static List<PipelineLayerWriteView> toLayerWrites(
            DayView day,
            List<List<String>> progressRows) {
        java.util.Map<String, String> firstRunIds = new java.util.HashMap<>();
        for (List<String> row : progressRows) {
            String layer = text(row, 1);
            if (layer != null) {
                firstRunIds.putIfAbsent(layer, text(row, 3));
            }
        }
        List<PipelineLayerWriteView> writes = new ArrayList<>();
        for (CellView cell : day.cells()) {
            if (cell.layer() != PipelineLayer.DWD && cell.layer() != PipelineLayer.ADS) {
                continue;
            }
            String layer = cell.layer().name();
            String basis = cell.lastWriteBasis();
            Long basisMs = cell.lastUpdatedMs();
            Long first = cell.firstTimeMs();
            Long last = cell.lastTimeMs();
            // 一张子表必须能解释格上的「写入 ×N 次」与「首末」：格上给几个时刻，这里就列几条
            // （同刻去重）——1) 留存痕迹的最早一条、2) 口径对应的时刻、3) 最近一次。
            // 早先只用 lastUpdatedMs + lastTimeMs 两条，于是「首 12-14 / 最近 12-15」而
            // layerWrites 只有一条，读者会以为页面算错了（§7.2）。
            java.util.Set<Long> seen = new java.util.HashSet<>();
            if (first != null && !first.equals(basisMs) && seen.add(first)) {
                // 比首次完成更早的旧行痕迹：DWD 的 MERGE 会保留没被更新过的行，只可能是「最早留存写入」
                writes.add(new PipelineLayerWriteView(layer, CompletionView.EARLIEST_WRITE, first, null));
            }
            if (basisMs != null && seen.add(basisMs)) {
                String rowBasis = basis == null ? CompletionView.FIRST_DONE : basis;
                writes.add(new PipelineLayerWriteView(
                        layer,
                        rowBasis,
                        basisMs,
                        CompletionView.FIRST_DONE.equals(rowBasis) ? firstRunIds.get(layer) : null));
            }
            if (last != null && seen.add(last)) {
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
        Long firstIngestMs = nullableLong(row, 2);
        Long lastIngestMs = nullableLong(row, 3);
        return new PipelineBronzeBatchView(
                text(row, 0),
                longValue(row, 1),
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
        boolean transformSide = downstreamGap && day.cells().getFirst().ready() == Boolean.TRUE;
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

    /** 一次 load 的产物：对外的矩阵视图 + 只给单日抽屉用的旁注事实。 */
    private record LoadedCalendar(PipelineCalendarView view, Long unattributedBronzeRows) {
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
