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
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DqSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.KpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.LatencyView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RangeKpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ReconciliationView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RunSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.TodayKpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.WarningView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineBronzeBatchView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineDqCheckView;
import com.demo.lake.server.pipeline.model.PipelineDayView.PipelineRunView;
import com.demo.lake.server.pipeline.model.PipelineLayer;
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
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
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
    private static final Pattern ISO_DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
    private static final BigDecimal GMV_TOLERANCE = BigDecimal.valueOf(0.01);
    private static final String NOT_CHECKED = "NOT_CHECKED";
    /** 缓存条目上限：区间/源都是用户可选的，不设上限就是一条只增不减的内存 */
    private static final int CACHE_MAX_ENTRIES = 32;

    private static final String LANDING_SQL = """
            WITH ranked AS (
              SELECT logical_date, ready, reason, file_count, bytes, arrived_ms, arrival_basis,
                     checked_ms, run_id,
                     row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
              FROM %s
              WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date BETWEEN ? AND ?
            )
            SELECT logical_date, ready, reason, file_count, bytes, arrived_ms, arrival_basis,
                   checked_ms, run_id
            FROM ranked
            WHERE rn = 1
            ORDER BY logical_date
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

    private static final String ODS_SOURCE_DT_SQL = """
            SELECT source_dt AS dt,
                   row_cnt AS ingest_rows,
                   batch_cnt AS batches,
                   CAST(to_unixtime(last_ingest) * 1000 AS BIGINT) AS last_ingest_ms,
                   last_run_id
            FROM (%s) AS accounting
            WHERE source_dt BETWEEN ? AND ?
            ORDER BY source_dt
            """;

    private static final String RECONCILE_SQL = """
            WITH ev AS (
              SELECT order_id, event_time, ingest_time, CAST(event_time AS DATE) AS dt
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
                            THEN 1 ELSE 0 END) AS stale_missing
            FROM biz b
            LEFT JOIN joined j ON j.dt = b.dt
            GROUP BY 1, 2, 3
            ORDER BY 1
            """;

    private static final String SILVER_SQL = """
            SELECT dt,
                   count(*) AS row_cnt,
                   sum(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
                   sum(CASE WHEN status <> 'CANCELLED' THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END) AS silver_gmv,
                   CAST(to_unixtime(max(updated_at)) * 1000 AS BIGINT) AS last_updated_ms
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
    }

    /** 查询区间；from/to/source/axis 均可省略，默认近 14 个业务日、矩阵视图。 */
    public PipelineCalendarView calendar(
            String fromRaw,
            String toRaw,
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
     */
    public PipelineCalendarView calendar(
            String fromRaw,
            String toRaw,
            String sourceRaw,
            String axisRaw,
            String viewRaw,
            List<String> roles) {
        LocalDate today = LocalDate.now(clock.withZone(ZoneOffset.UTC));
        PipelineView view = view(viewRaw, roles);
        LocalDate to;
        LocalDate from;
        if (view == PipelineView.CALENDAR && fromRaw == null && toRaw == null) {
            from = today.withDayOfMonth(1);
            to = today.withDayOfMonth(today.lengthOfMonth());
        } else {
            to = toRaw == null ? today : parseDate(toRaw, "to");
            from = fromRaw == null
                    ? (view == PipelineView.CALENDAR ? to.withDayOfMonth(1) : to.minusDays(13))
                    : parseDate(fromRaw, "from");
        }
        validateRange(from, to);
        String source = source(sourceRaw);
        PipelineAxis axis = axis(axisRaw);
        CacheKey key = new CacheKey(source, from, to, axis, view);
        return cached(key);
    }

    /** 单日详情；返回四层、RUN/DQ、bronze 批次和一条可复制的后续命令。 */
    public PipelineDayView day(
            String dateRaw,
            String sourceRaw) {
        LocalDate date = parseDate(dateRaw == null ? "" : dateRaw.trim(), "date");
        String source = source(sourceRaw);
        PipelineCalendarView calendar = calendar(date.toString(), date.toString(), source,
                PipelineAxis.BIZ_DATE.name(), PipelineView.MATRIX.name(), List.of());
        DayView day = calendar.days().getFirst();
        List<PipelineRunView> runs = queryRuns(date).rows().stream()
                .map(PipelineCalendarService::toRunView)
                .toList();
        // queryRuns 返回查询失败时空列表；状态信号在 calendar 已给出 warning。
        QueryOutcome dqOutcome = queryDq(date);
        List<PipelineDqCheckView> dq = dqOutcome.rows().stream()
                .map(PipelineCalendarService::toDqCheckView)
                .toList();
        QueryOutcome bronzeBatches = queryBronzeBatches(date);
        List<PipelineBronzeBatchView> batches = bronzeBatches.rows().stream()
                .map(PipelineCalendarService::toBronzeBatchView)
                .toList();
        return new PipelineDayView(
                date,
                source,
                day.cells(),
                day.latency(),
                runs,
                dq,
                batches,
                nextAction(date, day));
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
            PipelineCalendarView loaded = load(key);
            long cachedAtNanos = System.nanoTime();
            pruneCache(cachedAtNanos, cacheTtlNanos());
            cache.put(key, new CacheEntry(cachedAtNanos, loaded));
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

    private PipelineCalendarView load(CacheKey key) {
        Instant now = clock.instant();
        long staleAfterMs = readinessTtlMinutes() * 60_000L;
        // §4.3 / §4.5：库存「新鲜」的判据是 checked_ms 落在 2 × readiness-ttl 之内（默认 6 小时），
        // LANDING 格的 STALE 标记与 kpi.scan.stale 必须用同一条线，否则「库存过期」有两种说法
        long staleCutoffMs = now.toEpochMilli() - staleAfterMs * 2;
        List<WarningView> warnings = new ArrayList<>();
        LocalDate queryTo = key.to().plusDays(1);

        // 固定 8 条查询；单层失败不阻断其它层，四层全部失败才 503。
        QueryOutcome landing = query(
                "LANDING",
                String.format(LANDING_SQL, opsTable(LakeTables.DATA_READINESS)),
                List.of(key.source(), Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome todayArrived = query(
                "KPI",
                String.format(TODAY_ARRIVED_SQL, opsTable(LakeTables.DATA_READINESS)),
                todayArrivedParams(key.source()),
                warnings);
        QueryOutcome odsSourceDt = query(
                "ODS",
                String.format(ODS_SOURCE_DT_SQL, IngestSql.bronzeSourceDtAccounting(platformConfig)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome reconcile = query(
                "DWD",
                reconcileSql(),
                reconcileParams(key.from(), key.to(), queryTo),
                warnings);
        QueryOutcome silver = query(
                "DWD",
                String.format(SILVER_SQL, databaseTable(LakeTables.SILVER_ORDERS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome gold = query(
                "ADS",
                String.format(GOLD_SQL, databaseTable(LakeTables.GOLD_DAILY_REVENUE)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome runs = query(
                "RUN",
                String.format(RUNS_SQL, opsTable(LakeTables.BATCH_RUNS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);
        QueryOutcome dq = query(
                "DQ",
                String.format(DQ_SQL, opsTable(LakeTables.DQ_RESULTS)),
                List.of(Date.valueOf(key.from()), Date.valueOf(key.to())),
                warnings);

        Map<LocalDate, List<String>> landingByDate = byDate(landing.rows(), 0);
        Map<LocalDate, List<String>> odsSourceDtByDate = byDate(odsSourceDt.rows(), 0);
        Map<LocalDate, List<String>> reconcileByDate = byDate(reconcile.rows(), 0);
        Map<LocalDate, List<String>> silverByDate = byDate(silver.rows(), 0);
        Map<LocalDate, List<String>> goldByDate = byDate(gold.rows(), 0);
        Map<LocalDate, List<List<String>>> runsByDate = groupByDate(runs.rows(), 0);
        Map<LocalDate, List<List<String>>> dqByDate = groupByDate(dq.rows(), 0);

        LocalDate today = LocalDate.now(clock.withZone(ZoneOffset.UTC));
        int arrivalDeadlineHour = arrivalDeadlineHour();
        int reconcileGraceDays = reconcileGraceDays();
        List<DayView> days = new ArrayList<>();
        int windowDays = (int) (key.to().toEpochDay() - key.from().toEpochDay() + 1);
        for (int i = 0; i < windowDays; i++) {
            LocalDate date = key.from().plusDays(i);
            boolean future = date.isAfter(today);
            List<String> landingRow = landingByDate.get(date);
            List<String> odsRow = odsSourceDtByDate.get(date);
            List<String> reconcileRow = reconcileByDate.get(date);
            List<String> silverRow = silverByDate.get(date);
            List<String> goldRow = goldByDate.get(date);
            List<List<String>> dayRuns = runsByDate.getOrDefault(date, List.of());
            List<List<String>> dayDq = dqByDate.getOrDefault(date, List.of());

            CellView landingCell = landingCell(landing.available(), landingRow, staleCutoffMs);
            CellView odsCell = odsCell(odsSourceDt.available(), reconcile.available(), odsRow, reconcileRow,
                    landingCell.files() != null && landingCell.files() > 0);
            CellView dwdCell = dwdCell(reconcile.available(), silver.available(), reconcileRow, silverRow,
                    date, today, reconcileGraceDays);
            CellView adsCell = adsCell(reconcile.available(), silver.available(), gold.available(),
                    reconcileRow, silverRow, goldRow);
            List<CellView> cells = List.of(landingCell, odsCell, dwdCell, adsCell);
            if (future && landing.available() && odsSourceDt.available() && reconcile.available()
                    && silver.available() && gold.available() && landingRow == null && odsRow == null
                    && reconcileRow == null && silverRow == null && goldRow == null) {
                // 只有“未来 + 成功查询 + 无行”才把 UNKNOWN 归为 NO_DATA；已读到的事实不覆盖。
                cells = futureNoDataCells();
            }
            ReconciliationView reconciliation = reconciliation(reconcileRow, silverRow, goldRow);
            RunSignalView run = runSignal(dayRuns);
            DqSignalView dqSignal = dqSignal(dayDq);
            LatencyView latency = latency(landingCell, dwdCell, adsCell);
            boolean inventoryFresh = landingCell.checkedAt() != null
                    && !landingCell.stale().booleanValue();
            boolean landingNeedsAttention = cells.get(0).status() == PipelineStatus.NO_DATA
                    || cells.get(0).status() == PipelineStatus.MISSING
                    || landingCell.ready() != Boolean.TRUE;
            boolean expected = expected(date, now, arrivalDeadlineHour);
            boolean overdue = expected && inventoryFresh && landingNeedsAttention;
            days.add(new DayView(
                    date,
                    future,
                    expected,
                    overdue,
                    cells,
                    latency,
                    run,
                    dqSignal,
                    reconciliation));
        }

        boolean landingAvailable = landing.available();
        boolean odsAvailable = odsSourceDt.available() && reconcile.available();
        boolean dwdAvailable = reconcile.available() && silver.available();
        boolean adsAvailable = reconcile.available() && silver.available() && gold.available();
        if (!landingAvailable && !odsAvailable && !dwdAvailable && !adsAvailable) {
            throw new ApiException(ErrorCode.QUERY_ENGINE_UNAVAILABLE, "管道日历四层均无法读取", Map.of());
        }

        KpiView kpi = kpi(days, todayArrived, runStateStoreCounts(), scan(landing, staleCutoffMs), key.axis());
        return new PipelineCalendarView(
                key.source(),
                key.from(),
                key.to(),
                now.toString(),
                key.view(),
                List.copyOf(warnings),
                kpi,
                List.copyOf(days),
                calendarView(days, key.from(), key.to()));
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
        CellView landing = day.cells().get(0);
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

    private List<Object> todayArrivedParams(String source) {
        LocalDate today = LocalDate.now(clock.withZone(ZoneOffset.UTC));
        long todayStartMs = today.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        long todayEndMs = today.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        long yesterdayStartMs = today.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        return List.of(source, todayStartMs, todayEndMs, yesterdayStartMs, todayStartMs);
    }

    private List<Object> reconcileParams(
            LocalDate from,
            LocalDate to,
            LocalDate queryTo) {
        java.sql.Timestamp eventStart = java.sql.Timestamp.from(from.atStartOfDay(ZoneOffset.UTC).toInstant());
        java.sql.Timestamp eventEnd = java.sql.Timestamp.from(queryTo.atStartOfDay(ZoneOffset.UTC).toInstant());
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
        long files = longValue(row, 3, 0);
        boolean ready = booleanValue(row, 1);
        PipelineStatus status = PipelineStatus.landing(row != null, files, ready);
        Long checkedMs = nullableLong(row, 7);
        Long arrivedMs = nullableLong(row, 5);
        boolean stale = checkedMs != null && checkedMs < staleCutoffMs;
        return new CellView(
                PipelineLayer.LANDING,
                status,
                text(row, 2),
                files,
                longValue(row, 4, 0),
                ready,
                arrivedMs,
                text(row, 6),
                checkedMs == null ? null : Instant.ofEpochMilli(checkedMs).toString(),
                stale,
                null, null, null, null, null, null, null, null, null, null);
    }

    private static CellView odsCell(
            boolean sourceAvailable,
            boolean reconcileAvailable,
            List<String> sourceRow,
            List<String> reconcileRow,
            boolean landingHasData) {
        if (!sourceAvailable || !reconcileAvailable) {
            return CellView.unknown(PipelineLayer.ODS);
        }
        long ingestRows = sourceRow == null ? 0 : longValue(sourceRow, 1, 0);
        long batches = sourceRow == null ? 0 : longValue(sourceRow, 2, 0);
        Long lastIngestMs = sourceRow == null ? null : nullableLong(sourceRow, 3);
        String lastRunId = sourceRow == null ? null : text(sourceRow, 4);
        long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1, 0);
        long distinctOrders = reconcileRow == null ? 0 : longValue(reconcileRow, 2, 0);
        long ownRows = bizRows > 0 ? bizRows : ingestRows;
        PipelineStatus status = PipelineStatus.downstream(ownRows, landingHasData || ingestRows > 0, false);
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
                null, null, null, null);
    }

    private static CellView dwdCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            LocalDate date,
            LocalDate today,
            int reconcileGraceDays) {
        if (!reconcileAvailable || !silverAvailable) {
            return CellView.unknown(PipelineLayer.DWD);
        }
        long rows = silverRow == null ? 0 : longValue(silverRow, 1, 0);
        long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1, 0);
        long staleMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 6, 0);
        long lateMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 5, 0);
        boolean lateMissingEscalated = lateMissing > 0
                && lateMissingEscalated(date, today, reconcileGraceDays);
        PipelineStatus status = PipelineStatus.downstream(rows, bizRows > 0, staleMissing > 0 || lateMissingEscalated);
        Long lastUpdatedMs = silverRow == null ? null : nullableLong(silverRow, 4);
        return new CellView(
                PipelineLayer.DWD,
                status,
                null,
                null, null, null, null, null, null, null,
                null, null, null, null, null, null,
                rows,
                null, null,
                lastUpdatedMs);
    }

    private static CellView adsCell(
            boolean reconcileAvailable,
            boolean silverAvailable,
            boolean goldAvailable,
            List<String> reconcileRow,
            List<String> silverRow,
            List<String> goldRow) {
        if (!reconcileAvailable || !silverAvailable || !goldAvailable) {
            return CellView.unknown(PipelineLayer.ADS);
        }
        ReconciliationView reconciliation = reconciliation(reconcileRow, silverRow, goldRow);
        long rows = goldRow == null ? 0 : longValue(goldRow, 1, 0);
        long silverRows = silverRow == null ? 0 : longValue(silverRow, 1, 0);
        boolean identity1Residual = reconciliation.goldOrderCntDelta() != 0;
        boolean identity2Residual = reconciliation.goldGmvDelta().abs().compareTo(GMV_TOLERANCE) > 0;
        PipelineStatus status = PipelineStatus.downstream(rows, silverRows > 0, identity1Residual || identity2Residual);
        Long lastUpdatedMs = goldRow == null ? null : nullableLong(goldRow, 4);
        BigDecimal gmv = goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow, 3, BigDecimal.ZERO);
        long orderCnt = goldRow == null ? 0 : longValue(goldRow, 2, 0);
        return new CellView(
                PipelineLayer.ADS,
                status,
                null,
                null, null, null, null, null, null, null,
                null, null, null, null, null, null,
                rows,
                orderCnt,
                gmv,
                lastUpdatedMs);
    }

    private static ReconciliationView reconciliation(
            List<String> reconcileRow,
            List<String> silverRow,
            List<String> goldRow) {
        long bizRows = reconcileRow == null ? 0 : longValue(reconcileRow, 1, 0);
        long distinctOrders = reconcileRow == null ? 0 : longValue(reconcileRow, 2, 0);
        long expected = reconcileRow == null ? 0 : longValue(reconcileRow, 3, 0);
        long inSilverSameDay = reconcileRow == null ? 0 : longValue(reconcileRow, 4, 0);
        long lateMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 5, 0);
        long staleMissing = reconcileRow == null ? 0 : longValue(reconcileRow, 6, 0);
        long silverRows = silverRow == null ? 0 : longValue(silverRow, 1, 0);
        long cancelled = silverRow == null ? 0 : longValue(silverRow, 2, 0);
        BigDecimal silverGmv = silverRow == null ? BigDecimal.ZERO : decimalValue(silverRow, 3, BigDecimal.ZERO);
        long goldOrderCnt = goldRow == null ? 0 : longValue(goldRow, 2, 0);
        BigDecimal goldGmv = goldRow == null ? BigDecimal.ZERO : decimalValue(goldRow, 3, BigDecimal.ZERO);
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

    /** §4.5：D+1 arrival-deadline-hour(UTC)；-1 关闭；库存过期由调用方另行把关。 */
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

    private static LatencyView latency(
            CellView landing,
            CellView dwd,
            CellView ads) {
        Long arrivedMs = landing.arrivedMs();
        Long arriveToDwdMs = durationSinceArrival(arrivedMs, dwd.lastUpdatedMs());
        Long adsOrDwdUpdatedMs = ads.lastUpdatedMs() == null ? dwd.lastUpdatedMs() : ads.lastUpdatedMs();
        Long arriveToAdsMs = durationSinceArrival(arrivedMs, adsOrDwdUpdatedMs);
        return new LatencyView(arriveToDwdMs, arriveToAdsMs);
    }

    private static Long durationSinceArrival(
            Long arrivedMs,
            Long doneMs) {
        if (arrivedMs == null || doneMs == null) {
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
                .max(Comparator.comparingLong(row -> longValue(row, 6, 0)))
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
        int failed = 0;
        boolean failedError = false;
        boolean failedWarn = false;
        for (List<String> row : rows) {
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
        return new DqSignalView(status, rows.size(), failed);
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

    private static KpiView kpi(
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

    /** ARRIVAL_DATE：只重排已返回的 days，按 arrived_ms 的 UTC 日期聚合到达量；不改 days[]。 */
    private static List<PipelineCalendarView.ArrivalKpiView> arrivalDays(List<DayView> days) {
        Map<LocalDate, List<DayView>> daysByArrivalDate = new java.util.TreeMap<>();
        for (DayView day : days) {
            if (day.cells().isEmpty() || day.cells().get(0).arrivedMs() == null) {
                continue;
            }
            Long arrivedMs = day.cells().get(0).arrivedMs();
            LocalDate arrivalDate = Instant.ofEpochMilli(arrivedMs).atZone(ZoneOffset.UTC).toLocalDate();
            daysByArrivalDate.computeIfAbsent(arrivalDate, ignored -> new ArrayList<>()).add(day);
        }
        List<PipelineCalendarView.ArrivalKpiView> out = new ArrayList<>();
        for (Map.Entry<LocalDate, List<DayView>> group : daysByArrivalDate.entrySet()) {
            long arrivedBytes = 0;
            long arrivedFiles = 0;
            for (DayView day : group.getValue()) {
                CellView landing = day.cells().get(0);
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
        long arrivedBytes = today == null ? 0 : longValue(today, 1, 0);
        long arrivedFiles = today == null ? 0 : longValue(today, 2, 0);
        int coveredBizDates = today == null ? 0 : (int) longValue(today, 3, 0);
        long previousArrivedBytes = yesterday == null ? 0 : longValue(yesterday, 1, 0);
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

    private QueryOutcome queryRuns(LocalDate date) {
        // runs 不按 source 过滤；ops.batch_runs 不携带 source。
        return query(
                "RUN",
                String.format(RUNS_SQL, opsTable(LakeTables.BATCH_RUNS)),
                List.of(Date.valueOf(date), Date.valueOf(date)),
                new ArrayList<>());
    }

    private QueryOutcome queryDq(LocalDate date) {
        return query(
                "DQ",
                String.format(DQ_SQL, opsTable(LakeTables.DQ_RESULTS)),
                List.of(Date.valueOf(date), Date.valueOf(date)),
                new ArrayList<>());
    }

    private QueryOutcome queryBronzeBatches(LocalDate date) {
        return query(
                "ODS",
                String.format(BRONZE_BATCHES_SQL, databaseTable(LakeTables.BRONZE_ORDERS)),
                List.of(Date.valueOf(date)),
                new ArrayList<>());
    }

    private static PipelineRunView toRunView(List<String> row) {
        return new PipelineRunView(
                text(row, 1),
                text(row, 2),
                text(row, 3),
                nullableInteger(row, 4),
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
                longValue(row, 1, 0),
                firstIngestMs == null ? null : Instant.ofEpochMilli(firstIngestMs).toString(),
                lastIngestMs == null ? null : Instant.ofEpochMilli(lastIngestMs).toString());
    }

    private static String nextAction(LocalDate date, DayView day) {
        List<PipelineStatus> states = day.cells().stream().map(CellView::status).toList();
        PipelineStatus overall = PipelineStatus.overall(states);
        if (overall == PipelineStatus.OK && !day.overdue()) {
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
        boolean transformSide = downstreamGap && day.cells().get(0).ready() == Boolean.TRUE;
        String backfillJob = transformSide ? "transform" : "ingest";
        // 回填命令必须带 --backfill-key：BatchApp 在 --backfill 时走 RunIds.resolveBackfill，
        // 缺这个参数会直接失败。key 用「作业名-日期」，与服务端自动生成的键同一约定。
        String command = "bin/dev-batch.sh --job " + backfillJob + " --backfill --logical-date " + date
                + " --backfill-key " + backfillJob + "-" + date;
        return "该日存在缺口或残差；先核对根因，再复制执行（只给文本，不在页面触发）：\n" + command;
    }

    private QueryOutcome query(
            String layer,
            String sql,
            List<Object> params,
            List<WarningView> warnings) {
        try {
            QueryResult queryResult = queryService.executeQuiet(sql, null, params.toArray());
            List<List<String>> rows = queryResult.rows() == null ? List.of() : queryResult.rows();
            return new QueryOutcome(true, List.copyOf(rows));
        } catch (RuntimeException e) {
            String rawMessage = e.getMessage() == null ? e.toString() : e.getMessage();
            log.warn("管道日历 {} 查询失败: {}", layer, rawMessage);
            warnings.add(new WarningView(layer, "QUERY_FAILED", "该层读取失败；请查看服务日志"));
            return new QueryOutcome(false, List.of());
        }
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
            return PipelineAxis.valueOf(axisRaw.trim().toUpperCase());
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

    private static LocalDate parseDate(String raw, String field) {
        String value = raw == null ? "" : raw.trim();
        if (!ISO_DATE.matcher(value).matches()) {
            throw badRequest(field + " 必须是 YYYY-MM-DD: " + raw);
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException e) {
            throw badRequest(field + " 不是合法日期: " + raw);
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

    private static Map<LocalDate, List<String>> byDate(List<List<String>> rows, int dateColumn) {
        Map<LocalDate, List<String>> out = new LinkedHashMap<>();
        for (List<String> row : rows) {
            LocalDate date = parseOutputDate(text(row, dateColumn));
            if (date != null) {
                out.putIfAbsent(date, row);
            }
        }
        return out;
    }

    private static Map<LocalDate, List<List<String>>> groupByDate(List<List<String>> rows, int dateColumn) {
        Map<LocalDate, List<List<String>>> out = new LinkedHashMap<>();
        for (List<String> row : rows) {
            LocalDate date = parseOutputDate(text(row, dateColumn));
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
            int index,
            long fallback) {
        Long value = nullableLong(row, index);
        return value == null ? fallback : value;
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

    private static Integer nullableInteger(List<String> row, int index) {
        Long value = nullableLong(row, index);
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
            List<String> row,
            int index,
            BigDecimal fallback) {
        String value = text(row, index);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return new BigDecimal(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static boolean booleanValue(List<String> row, int index) {
        String value = text(row, index);
        return "true".equalsIgnoreCase(value) || "1".equals(value);
    }

    private record QueryOutcome(boolean available, List<List<String>> rows) {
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
