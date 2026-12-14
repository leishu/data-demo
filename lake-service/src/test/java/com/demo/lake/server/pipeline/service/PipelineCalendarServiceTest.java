package com.demo.lake.server.pipeline.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.model.PipelineLayer;
import com.demo.lake.server.pipeline.model.PipelineStatus;
import com.demo.lake.server.pipeline.model.PipelineView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** PipelineCalendarService 的查询装配、口径、KPI、到期、缓存与降级测试。 */
class PipelineCalendarServiceTest {

    private static final LocalDate DATE = LocalDate.of(2026, 12, 10);
    private static final Instant NOW = Instant.parse("2026-12-11T13:10:00Z");
    private static final String DAY = DATE.toString();

    @Test
    void completeDayBuildsFourOkCellsReconciliationAndRunDqSignals() {
        FakeQueries queryFake = completeDayQueries();
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 1, 2);

        PipelineCalendarView view = service.calendar(DAY, DAY, "orders", "BIZ_DATE");

        assertEquals(8, queryFake.queryCount);
        assertEquals(1, view.days().size());
        DayView day = view.days().getFirst();
        assertEquals(List.of(PipelineLayer.LANDING, PipelineLayer.ODS, PipelineLayer.DWD, PipelineLayer.ADS),
                day.cells().stream().map(CellView::layer).toList());
        assertTrue(day.cells().stream().allMatch(cell -> cell.status() == PipelineStatus.OK), day.toString());
        assertTrue(PipelineStatus.allOk(day.cells().stream().map(CellView::status).toList()));

        CellView landing = day.cells().getFirst();
        assertEquals(96L, landing.files());
        assertEquals(73400320L, landing.bytes());
        assertEquals("SUCCESS_MARKER", landing.arrivalBasis());
        assertEquals(arrivedMs(DATE), landing.arrivedMs());
        CellView ods = day.cells().get(1);
        assertEquals(1200L, ods.ingestRows());
        assertEquals(1L, ods.batches());
        assertEquals(1180L, ods.bizRows());
        assertEquals(1170L, ods.distinctOrders());
        CellView dwd = day.cells().get(2);
        assertEquals(1170L, dwd.rows());
        CellView ads = day.cells().get(3);
        assertEquals(1162L, ads.orderCnt());
        assertEquals(new BigDecimal("128000.00"), ads.gmv());

        assertEquals(1170L, day.reconcile().expected());
        assertEquals(10L, day.reconcile().dupEvents());
        assertEquals(0L, day.reconcile().movedOut());
        assertEquals(8L, day.reconcile().cancelled());
        assertEquals(0L, day.reconcile().staleMissing());
        assertEquals(0L, day.reconcile().lateMissing());
        assertEquals(0L, day.reconcile().staleRows());
        assertEquals(0L, day.reconcile().goldOrderCntDelta());
        assertEquals(0, day.reconcile().goldGmvDelta().compareTo(BigDecimal.ZERO));
        assertTrue(day.run().failed());
        assertEquals(1, view.kpi().range().failedRunDays());
        assertEquals("ERROR", day.dq().status());
        assertEquals(1, day.dq().failed());
        assertEquals(3, view.kpi().running());
    }

    @Test
    void noDataAndUnknownAreDifferent() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", null, "0", "0", null, null, "1", "scan"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        DayView scannedEmpty = service.calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().getFirst().status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(1).status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(2).status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(3).status());

        FakeQueries unscannedQueries = emptyQueries();
        DayView unscanned = service(unscannedQueries, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(PipelineStatus.UNKNOWN, unscanned.cells().getFirst().status());
        assertEquals(PipelineStatus.NO_DATA, unscanned.cells().get(1).status());
        // 「未扫描」不能拿 0 冒充：一行都没有时 files/bytes/ready 必须是 null，
        // 否则前端分不清「没扫过」和「上游真没投」（§4.3 的两种零）
        assertNull(unscanned.cells().getFirst().files());
        assertNull(unscanned.cells().getFirst().bytes());
        assertNull(unscanned.cells().getFirst().ready());
        assertNull(unscanned.cells().getFirst().arrivedMs());
    }

    @Test
    void singleLayerFailureDoesNotHideOtherLayersButFourLayerFailureIs503() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(5); // query 6 ADS
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineCalendarView view = service.calendar(DAY, DAY, "orders", null);
        DayView day = view.days().getFirst();
        assertEquals(PipelineStatus.UNKNOWN, day.cells().get(3).status());
        assertNotEquals(PipelineStatus.UNKNOWN, day.cells().getFirst().status());
        assertNotEquals(PipelineStatus.UNKNOWN, day.cells().get(1).status());
        assertNotEquals(PipelineStatus.UNKNOWN, day.cells().get(2).status());
        assertTrue(view.warnings().stream().anyMatch(warning -> "ADS".equals(warning.layer())));
        int stateCounts = view.kpi().range().unknown() + view.kpi().range().done() + view.kpi().range().partial()
                + view.kpi().range().missing() + view.kpi().range().noData();
        assertEquals(1, stateCounts);

        FakeQueries allFailed = emptyQueries();
        allFailed.failedQueries = Set.of(0, 2, 3, 4, 5); // LANDING ODS DWD ADS
        ApiException exception = assertThrows(ApiException.class,
                () -> service(allFailed, new LakeProperties(), NOW, 0, 0).calendar(DAY, DAY, null, null));
        assertEquals(ErrorCode.QUERY_ENGINE_UNAVAILABLE, exception.code());
    }

    @Test
    void opsSignalFailuresDoNotTurnDataIntoNoData() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(6, 7); // RUN DQ
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null);
        DayView day = view.days().getFirst();
        assertTrue(day.cells().stream().allMatch(cell -> cell.status() == PipelineStatus.OK));
        assertEquals(0, day.run().count());
        assertEquals("NOT_CHECKED", day.dq().status());
        assertEquals(2, view.warnings().stream()
                .filter(warning -> "RUN".equals(warning.layer()) || "DQ".equals(warning.layer())).count());
    }

    @Test
    void identity2ResidualUsesDecimalAndAppliesPointZeroOneTolerance() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00", "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "42", "1162", "128000.02", "1"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(0, day.reconcile().goldOrderCntDelta());
        assertEquals(0, day.reconcile().goldGmvDelta().compareTo(new BigDecimal("0.02")));
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(3).status());
    }

    @Test
    void dqStatusPassWarnErrorAndNotChecked() {
        assertEquals("NOT_CHECKED", dqStatus(List.of()));
        assertEquals("PASS", dqStatus(List.of(Arrays.asList(DAY, "run", "check", "ERROR", "0", "1", "", "1"))));
        assertEquals("WARN", dqStatus(List.of(Arrays.asList(DAY, "run", "check", "WARN", "2", "1", "", "1"))));
        assertEquals("ERROR", dqStatus(List.of(
                Arrays.asList(DAY, "run", "check", "WARN", "2", "1", "", "1"),
                Arrays.asList(DAY, "run", "check", "ERROR", "2", "1", "", "1"))));
    }

    private static String dqStatus(List<List<String>> rows) {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(7, result(rows));
        return service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst().dq().status();
    }

    @Test
    void reconciliationSeparatesDuplicateMovedOutLateStaleAndIdentityResiduals() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "1", "1", "0", "0", "1", "1")))); // B_biz=1 O=1 E=0 inSilver=0 late=1 stale=1
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1", "1", "1.00", "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "1", "1", "1.00", "1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        DayView day = service.calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(0, day.reconcile().dupEvents(), "有事件但最新在次日不是 dupEvents");
        assertEquals(1, day.reconcile().movedOut());
        assertEquals(1, day.reconcile().lateMissing());
        assertEquals(1, day.reconcile().staleMissing());
        assertEquals(1, day.reconcile().staleRows());
        assertEquals(1, day.reconcile().cancelled());
        assertEquals(1, day.reconcile().goldOrderCntDelta());
        assertEquals(0, day.reconcile().goldGmvDelta().compareTo(BigDecimal.ZERO));
    }

    @Test
    void explicitOversusEConstructionDoesNotTurnMovedOutIntoDuplicate() {
        // “当天有事件、最新在次日”的订单：B_biz=1 O=1 E=0；dupEvents=0 movedOut=1。
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1", "1", "0", "0", "0", "0"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(0, day.reconcile().dupEvents());
        assertEquals(1, day.reconcile().movedOut());
    }

    @Test
    void futureDatesAreNoDataWhenScanSucceededAndNoRowsExist() {
        LocalDate future = LocalDate.ofInstant(NOW, ZoneOffset.UTC).plusDays(2);
        FakeQueries queryFake = emptyQueries();
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(future.toString(), future.toString(), "orders", null).days().getFirst();
        assertTrue(day.future());
        assertFalse(day.overdue());
        assertFalse(day.expected());
        assertTrue(day.cells().stream().allMatch(cell -> cell.status() == PipelineStatus.NO_DATA));
    }

    @Test
    void odsMissingUsesUpstreamFilesNotReady() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", "not ready", "1", "100", "1", "FILE_MTIME",
                "1", "scan"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst();
        assertEquals(PipelineStatus.PARTIAL, day.cells().getFirst().status());
        assertEquals(PipelineStatus.MISSING, day.cells().get(1).status(),
                "ODS 看落地有文件，不看 ready=false");
    }

    @Test
    void kpiTodayUsesArrivalDateIndependentlyOfBusinessWindowAndDeltaUsesBytesOnly() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(1, result(List.of(
                Arrays.asList("today", "200", "8", "2"),
                Arrays.asList("yesterday", "100", "4", "1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineCalendarView history = service.calendar("2025-01-01", "2025-01-14", "orders", "ARRIVAL_DATE");

        assertEquals(14, history.days().size());
        assertEquals(14, history.kpi().range().bizDates());
        assertEquals(200L, history.kpi().today().arrivedBytes());
        assertEquals(8L, history.kpi().today().arrivedFiles());
        assertEquals(2, history.kpi().today().coveredBizDates());
        assertEquals(100.0, history.kpi().today().deltaPctVsYesterday());
        assertEquals("BYTES", history.kpi().today().deltaBasis());
        // KPI today 独立查询，不能从 history range 重算。
        assertEquals(0, history.kpi().range().done());
    }

    @Test
    void arrivalDateAxisAddsArrivalDayAggregationWithoutChangingDaysOrBusinessKpi() {
        LocalDate nextDate = DATE.plusDays(1);
        long arrivedOnNextDate = nextDate.atTime(8, 12).toInstant(ZoneOffset.UTC).toEpochMilli();
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(
                Arrays.asList(DAY, "true", null, "1", "100", String.valueOf(arrivedOnNextDate + 3_600_000),
                        "SUCCESS_MARKER", "1", "scan"),
                Arrays.asList(nextDate.toString(), "true", null, "1", "200", String.valueOf(arrivedOnNextDate),
                        "SUCCESS_MARKER", "1", "scan"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineCalendarView view = service.calendar(
                DAY, nextDate.toString(), "orders", "ARRIVAL_DATE");

        assertEquals(2, view.days().size(), "days[] 始终按业务日返回");
        assertEquals(List.of(DATE, nextDate), view.days().stream().map(DayView::date).toList());
        assertEquals(1, view.kpi().arrivalDays().size());
        PipelineCalendarView.ArrivalKpiView arrivalDay = view.kpi().arrivalDays().getFirst();
        assertEquals(nextDate, arrivalDay.date());
        assertEquals(300L, arrivalDay.arrivedBytes());
        assertEquals(2L, arrivalDay.arrivedFiles());
        assertEquals(2, arrivalDay.coveredBizDates());
    }

    @Test
    void kpiRangeClosureAndDefaults() {
        FakeQueries queryFake = emptyQueries();
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);
        PipelineCalendarView view = service.calendar(null, null, null, null);
        LocalDate today = LocalDate.ofInstant(NOW, ZoneOffset.UTC);
        assertEquals(14, view.days().size());
        assertEquals(today, view.to());
        assertEquals(today.minusDays(13), view.from());
        PipelineCalendarView.RangeKpiView range = view.kpi().range();
        assertEquals(14, range.bizDates());
        assertEquals(14, range.done() + range.partial() + range.missing() + range.noData() + range.unknown());
    }

    @Test
    void calendarViewDefaultsToWholeMonthOfTodayWithoutExtraQueries() {
        FakeQueries queryFake = emptyQueries();
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(null, null, "orders", null, "CALENDAR", List.of());

        assertEquals(PipelineView.CALENDAR, view.view());
        assertEquals(LocalDate.of(2026, 12, 1), view.from());
        assertEquals(LocalDate.of(2026, 12, 31), view.to(), "月历首屏是整月，不是两周碎片");
        assertEquals(31, view.days().size());
        assertEquals(31, view.kpi().range().bizDates(), "计数闭合跟着窗口走");
        // 月历只是 days[] 的另一种排版：不多打一条查询，也不引入第二套口径
        assertEquals(8, queryFake.queryCount);
    }

    @Test
    void calendarGridIsMondayAlignedAndPadsOutsideWindowWithNull() {
        FakeQueries queryFake = completeDayQueries();
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(null, null, "orders", null, "CALENDAR", List.of());
        PipelineCalendarView.CalendarView grid = view.calendar();

        assertEquals(java.time.DayOfWeek.MONDAY, grid.gridStart().getDayOfWeek());
        assertEquals(java.time.DayOfWeek.SUNDAY, grid.gridEnd().getDayOfWeek());
        assertTrue(grid.weeks().size() >= 4 && grid.weeks().size() <= 6, "一个月的周数在 4~6 之间");
        for (List<PipelineCalendarView.CalendarDayView> week : grid.weeks()) {
            assertEquals(7, week.size(), "每行固定 7 格（周一到周日）");
        }
        assertEquals(31, grid.weeks().stream().flatMap(List::stream).filter(Objects::nonNull).count(),
                "窗口内的天数一格不漏");
        // 2026-12-01 是周二：前一周的前两格（11-30、12-01 之前）必须在窗口外
        assertNull(grid.weeks().getFirst().getFirst(), "11-30 不在查询窗口里，是「没查过」不是「无数据」");

        // 月历格与 days[] 同一份事实：状态、到达量、入湖量都要对得上
        PipelineCalendarView.CalendarDayView cell = grid.weeks().stream().flatMap(List::stream)
                .filter(Objects::nonNull)
                .filter(day -> DATE.equals(day.date()))
                .findFirst().orElseThrow();
        assertEquals(PipelineStatus.OK, cell.status());
        assertEquals(96L, cell.arrivedFiles());
        assertEquals(73400320L, cell.arrivedBytes());
        assertEquals(1200L, cell.ingestRows());
        assertTrue(cell.runFailed(), "运行失败是角标，不覆盖数据状态");
        assertEquals("ERROR", cell.dqStatus());
        assertEquals(dayStatus(view, DATE), cell.status(), "同一格在两个块里的状态必须一致");
    }

    private static PipelineStatus dayStatus(PipelineCalendarView view, LocalDate date) {
        DayView day = view.days().stream().filter(candidate -> date.equals(candidate.date())).findFirst().orElseThrow();
        return PipelineStatus.overall(day.cells().stream().map(CellView::status).toList());
    }

    @Test
    void roleDefaultViewDecidesWindowAndLayout() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);

        // operator / admin 有 BATCH，默认运维向矩阵（14 天）
        PipelineCalendarView operator = service.calendar(null, null, "orders", null, null, List.of("QUERY", "BATCH"));
        assertEquals(PipelineView.MATRIX, operator.view());
        assertEquals(14, operator.days().size());

        // viewer / analyst 只有读角色，默认月历（整月）
        PipelineCalendarView viewer = service.calendar(null, null, "orders", null, null, List.of("QUERY"));
        assertEquals(PipelineView.CALENDAR, viewer.view());
        assertEquals(31, viewer.days().size());

        // 显式 view 覆盖角色默认
        PipelineCalendarView explicit = service.calendar(null, null, "orders", null, "MATRIX", List.of("QUERY"));
        assertEquals(PipelineView.MATRIX, explicit.view());
        assertEquals(14, explicit.days().size());
    }

    @Test
    void cacheKeyIncludesViewSoTheTwoLayoutsDoNotShareAnEntry() {
        FakeQueries queryFake = emptyQueries();
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);
        service.calendar(DAY, DAY, "orders", null, "MATRIX", List.of());
        service.calendar(DAY, DAY, "orders", null, "CALENDAR", List.of());
        service.calendar(DAY, DAY, "orders", null, "CALENDAR", List.of());
        assertEquals(16, queryFake.queryCount, "第二个视图要真查一次，第三次命中缓存");
    }

    @Test
    void invalidViewIsBadRequest() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, assertThrows(ApiException.class,
                () -> service.calendar(DAY, DAY, "orders", null, "MONTH", List.of())).code());
        // 大小写与首尾空白按容错处理：calendar / " CALENDAR " 都是月历，不是非法值
        assertEquals(PipelineView.CALENDAR,
                service.calendar(DAY, DAY, "orders", null, " calendar ", List.of()).view());
    }

    @Test
    void overdueUsesDeadlineInventoryFreshnessAndCanBeDisabled() {
        LocalDate date = DATE;
        Instant before = DATE.plusDays(1).atTime(5, 59).toInstant(ZoneOffset.UTC);
        Instant deadline = DATE.plusDays(1).atTime(6, 0).toInstant(ZoneOffset.UTC);
        assertFalse(PipelineCalendarService.expected(date, before, 6));
        assertTrue(PipelineCalendarService.expected(date, deadline, 6));
        assertFalse(PipelineCalendarService.expected(date, deadline, -1));
        assertThrows(IllegalArgumentException.class, () -> PipelineCalendarService.expected(date, deadline, 24));

        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", null, "0", "0", null, null,
                String.valueOf(deadline.toEpochMilli()), "scan"))));
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setArrivalDeadlineHour(6);
        PipelineCalendarService service = service(queryFake, properties, deadline, 0, 0);
        DayView overdue = service.calendar(DAY, DAY, "orders", null).days().getFirst();
        assertTrue(overdue.overdue());
        assertEquals(PipelineStatus.NO_DATA, overdue.cells().getFirst().status());

        FakeQueries staleQueries = emptyQueries();
        staleQueries.respond(0, result(List.of(Arrays.asList(DAY, "false", null, "0", "0", null, null,
                String.valueOf(deadline.toEpochMilli() - 7 * 60 * 60 * 1000), "scan"))));
        DayView stale = service(staleQueries, properties, deadline, 0, 0)
                .calendar(DAY, DAY, "orders", null).days().getFirst();
        assertFalse(stale.overdue(), "库存过期时不判 overdue");
    }

    @Test
    void lateMissingGraceDaysBoundary() {
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(2), 2));
        assertTrue(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(3), 2));
        assertTrue(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(1), 0));
    }

    @Test
    void cacheKeyAndTtlAndSingleFlight() {
        FakeQueries queryFake = emptyQueries();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        service.calendar(DAY, DAY, "orders", "BIZ_DATE");
        service.calendar(DAY, DAY, "orders", "BIZ_DATE");
        assertEquals(8, queryFake.queryCount);
        service.calendar(DAY, DAY, "orders", "ARRIVAL_DATE");
        assertEquals(16, queryFake.queryCount);
    }

    @Test
    void landingStaleAndScanStaleUseTheSameTwoTimesTtlCutoff() {
        // readiness-ttl 默认 180 分钟；判「库存过期」的线是 2×TTL = 6 小时（§4.3 / §4.5）。
        // 4 小时前扫过：1×TTL 会误判过期，这里必须两个口径都不 stale。
        long fourHoursAgo = NOW.toEpochMilli() - 4 * 60 * 60 * 1000L;
        FakeQueries freshQueries = emptyQueries();
        freshQueries.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "1024",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(fourHoursAgo), "scan"))));
        PipelineCalendarView fresh = service(freshQueries, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null);
        assertEquals(Boolean.FALSE, fresh.days().getFirst().cells().getFirst().stale());
        assertFalse(fresh.kpi().scan().stale());

        // 7 小时前扫过：超过 2×TTL，LANDING 格标过期、kpi.scan 也过期——两处必须同一条判据
        long sevenHoursAgo = NOW.toEpochMilli() - 7 * 60 * 60 * 1000L;
        FakeQueries staleQueries = emptyQueries();
        staleQueries.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "1024",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(sevenHoursAgo), "scan"))));
        PipelineCalendarView stale = service(staleQueries, new LakeProperties(), NOW, 0, 0)
                .calendar(DAY, DAY, "orders", null);
        assertEquals(Boolean.TRUE, stale.days().getFirst().cells().getFirst().stale());
        assertTrue(stale.kpi().scan().stale());
    }

    @Test
    void singleDayIncludesRunsDqBronzeBatchesCellsAndCopyableNextAction() {
        FakeQueries queryFake = completeDayQueries();
        long firstIngestMs = arrivedMs(DATE);
        queryFake.respond(8, result(List.of(Arrays.asList(DAY, "run-1", "transform", "FAILED", "3", "RETRYABLE",
                String.valueOf(firstIngestMs), String.valueOf(firstIngestMs + 1000), "1000", "failed once"))));
        queryFake.respond(9, result(List.of(Arrays.asList(DAY, "run-1", "silver_unique", "ERROR", "1", "0",
                "duplicate", String.valueOf(firstIngestMs + 1000)))));
        queryFake.respond(10, result(List.of(Arrays.asList("run-1", "1200",
                String.valueOf(firstIngestMs), String.valueOf(firstIngestMs + 500)))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineDayView view = service.day(DAY, "orders");

        assertEquals(DATE, view.date());
        assertEquals("orders", view.source());
        assertEquals(4, view.cells().size());
        // 抽屉也要给 latency（§6.2）：到达 → DWD/ADS 的数据派生耗时，不是作业耗时
        assertEquals(4 * 60 * 60 * 1000L, view.latency().arriveToDwdMs());
        assertEquals(4 * 60 * 60 * 1000L + 15 * 60 * 1000L, view.latency().arriveToAdsMs());
        assertEquals(1, view.runs().size());
        PipelineDayView.PipelineRunView run = view.runs().getFirst();
        assertEquals("run-1", run.runId());
        assertEquals("transform", run.job());
        assertEquals("FAILED", run.status());
        assertEquals(3, run.exitCode());
        assertEquals(1000L, run.durationMs());
        assertEquals(1, view.dq().size());
        assertEquals("silver_unique", view.dq().getFirst().check());
        assertEquals("ERROR", view.dq().getFirst().severity());
        assertFalse(view.dq().getFirst().passed());
        assertEquals("run-1", view.dq().getFirst().runId());
        assertEquals(1, view.bronzeBatches().size());
        PipelineDayView.PipelineBronzeBatchView batch = view.bronzeBatches().getFirst();
        assertEquals("run-1", batch.runId());
        assertEquals(1200L, batch.rows());
        assertEquals(Instant.ofEpochMilli(firstIngestMs).toString(), batch.firstIngest());
        assertEquals(Instant.ofEpochMilli(firstIngestMs + 500).toString(), batch.lastIngest());
        assertNotNull(view.nextAction());
        assertFalse(view.nextAction().contains("POST /api/batch"), view.nextAction());
    }

    @Test
    void nextActionDoesNotHandOutBackfillCommandWhenALayerIsUnknown() {
        // ADS 查询失败 → 该层 UNKNOWN；这时「最靠后的非 OK 层」是未知而不是缺口，
        // 给回填命令等于让运维按猜测动手，只应让他先分清「读不到」和「真缺」
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(5);
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DAY, "orders");
        assertFalse(view.nextAction().contains("bin/dev-batch.sh"), view.nextAction());
        assertTrue(view.nextAction().contains("读不到"), view.nextAction());
    }

    @Test
    void nextActionProvidesCopyableBackfillCommandForDataGap() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1", "1", "1", "0", "0", "1"))));
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DAY, "orders");
        assertTrue(view.nextAction().contains("bin/dev-batch.sh --job"), view.nextAction());
        assertTrue(view.nextAction().contains("--backfill --logical-date " + DAY), view.nextAction());
        // 不带 --backfill-key 的命令在 CLI 上会被 RunIds.resolveBackfill 直接拒绝，复制即失败。
        // 该场景 LANDING 就绪、下游有缺口 → 走 transform 回填。
        assertTrue(view.nextAction().contains("--backfill-key transform-" + DAY), view.nextAction());
    }

    @Test
    void concurrentSameKeySingleFlightRunsOnlyOneSetOfEightQueries() throws Exception {
        FakeQueries queryFake = emptyQueries();
        queryFake.delayMs = 50;
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);
        int callers = 4;
        var executor = java.util.concurrent.Executors.newFixedThreadPool(callers);
        try {
            List<java.util.concurrent.CompletableFuture<PipelineCalendarView>> calls = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                calls.add(java.util.concurrent.CompletableFuture.supplyAsync(
                        () -> service.calendar(DAY, DAY, "orders", "BIZ_DATE"), executor));
            }
            for (java.util.concurrent.CompletableFuture<PipelineCalendarView> call : calls) {
                call.get();
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(8, queryFake.queryCount);
    }

    @Test
    void invalidRangeFormatAndSpanAreRejectedWithoutTruncation() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);
        assertThrows(ApiException.class, () -> service.calendar("2026-12-11", "2026-12-10", null, null));
        assertThrows(ApiException.class, () -> service.calendar("2026-02-30", "2026-12-10", null, null));
        assertThrows(ApiException.class, () -> service.calendar("2026-12-10", "not-a-date", null, null));
        assertThrows(ApiException.class, () -> service.calendar("2026-12-10", "2026-12-10", null, "BAD"));
        ApiException tooLong = assertThrows(ApiException.class,
                () -> service.calendar("2026-01-01", "2026-12-11", null, null));
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, tooLong.code());
    }

    @Test
    void queryParametersBindDatesAndReconciliationScansOneExtraDay() {
        FakeQueries queryFake = emptyQueries();
        service(queryFake, new LakeProperties(), NOW, 0, 0).calendar(DAY, DAY, "orders", null);
        Object[] reconcileParams = queryFake.params.get(3);
        assertEquals("orders", queryFake.params.getFirst()[0]);
        assertEquals(java.sql.Date.valueOf(DATE), queryFake.params.getFirst()[1]);
        assertEquals(java.sql.Timestamp.from(DATE.atStartOfDay(ZoneOffset.UTC).toInstant()), reconcileParams[0]);
        assertEquals(java.sql.Timestamp.from(DATE.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant()),
                reconcileParams[1]);
        assertEquals(java.sql.Date.valueOf(DATE), reconcileParams[2]);
        assertEquals(java.sql.Date.valueOf(DATE), reconcileParams[3]);
        assertEquals(java.sql.Date.valueOf(DATE), reconcileParams[4]);
        assertEquals(java.sql.Date.valueOf(DATE), reconcileParams[5]);
        String renderedReconcileSql = queryFake.sql.get(3);
        assertTrue(renderedReconcileSql.contains("ORDER BY event_time DESC, ingest_time DESC"));
        assertTrue(renderedReconcileSql.contains("count(DISTINCT order_id)"));
        assertTrue(renderedReconcileSql.contains("biz_rows"));
        // 库存读取一律按 check_kind='INVENTORY'，不与闸门行（GATE / VARCHAR NULL）混读
        assertTrue(queryFake.sql.getFirst().contains("check_kind = 'INVENTORY'"), queryFake.sql.getFirst());
        assertTrue(queryFake.sql.get(1).contains("check_kind = 'INVENTORY'"), queryFake.sql.get(1));
    }

    private static FakeQueries completeDayQueries() {
        FakeQueries queryFake = emptyQueries();
        long checkedMs = NOW.toEpochMilli();
        long arrivedMs = arrivedMs(DATE);
        long processedMs = arrivedMs + 4 * 60 * 60 * 1000;
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "73400320",
                String.valueOf(arrivedMs), "SUCCESS_MARKER", String.valueOf(checkedMs), "scan"))));
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "1200", "1", String.valueOf(arrivedMs + 30 * 60 * 1000),
                "ingest-1"))));
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1180", "1170", "1170", "1170", "0", "0"))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(processedMs)))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "42", "1162", "128000.00",
                String.valueOf(processedMs + 15 * 60 * 1000)))));
        queryFake.respond(6, result(List.of(Arrays.asList(DAY, "run-1", "transform", "FAILED", "3", "RETRYABLE",
                String.valueOf(processedMs - 1000), String.valueOf(processedMs), "1000", "failed once"))));
        queryFake.respond(7, result(List.of(Arrays.asList(DAY, "run-1", "silver_unique", "ERROR", "1", "0",
                "duplicate", String.valueOf(processedMs)))));
        return queryFake;
    }

    private static FakeQueries emptyQueries() {
        return new FakeQueries();
    }

    private static QueryResult result(List<List<String>> rows) {
        return new QueryResult(List.of(), rows, rows.size(), false, 0, null);
    }

    private static PipelineCalendarService service(
            FakeQueries queryFake,
            LakeProperties properties,
            Instant now,
            int queued,
            int running) {
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        return new PipelineCalendarService(queryFake, PlatformConfig.load(), properties, runStateStore(queued, running), clock);
    }

    private static RunStateStore runStateStore(int queued, int running) {
        return (RunStateStore) Proxy.newProxyInstance(
                RunStateStore.class.getClassLoader(),
                new Class<?>[]{RunStateStore.class},
                (proxy, method, args) -> {
                    if ("queuedCount".equals(method.getName())) {
                        return queued;
                    }
                    if ("runningCount".equals(method.getName())) {
                        return running;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static long arrivedMs(LocalDate date) {
        return date.plusDays(1).atTime(8, 12).toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    /** 不连 Trino：按调用序号返回数据，并记录 SQL 与参数。 */
    private static final class FakeQueries extends QueryService {
        private int queryCount;
        private int delayMs;
        private final List<String> sql = new ArrayList<>();
        private final List<Object[]> params = new ArrayList<>();
        private final List<QueryResult> responses = new ArrayList<>();
        private Set<Integer> failedQueries = Set.of();

        FakeQueries() {
            super(null, null, null, null, null, null);
        }

        void respond(int queryIndex, QueryResult queryResult) {
            while (responses.size() <= queryIndex) {
                responses.add(new QueryResult(List.of(), List.of(), 0, false, 0, null));
            }
            responses.set(queryIndex, queryResult);
        }

        @Override
        public QueryResult executeQuiet(
                String sql,
                Integer maxRows,
                Object... params) {
            int queryIndex = queryCount;
            queryCount++;
            this.sql.add(sql);
            this.params.add(params);
            if (delayMs > 0) {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            if (failedQueries.contains(queryIndex)) {
                throw new IllegalStateException("query failed: " + queryIndex);
            }
            if (queryIndex >= responses.size()) {
                return new QueryResult(List.of(), List.of(), 0, false, 0, null);
            }
            return responses.get(queryIndex);
        }
    }
}
