package com.demo.lake.server.pipeline.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanReminderView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.model.PipelineLayer;
import com.demo.lake.server.pipeline.model.PipelineStatus;
import com.demo.lake.server.pipeline.model.PipelineView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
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
@ResourceLock("iceberg-h2")
class PipelineCalendarServiceTest {

    private static final LocalDate DATE = LocalDate.of(2026, 12, 10);
    private static final Instant NOW = Instant.parse("2026-12-11T13:10:00Z");
    private static final String DAY = DATE.toString();

    @Test
    void completeDayBuildsFourOkCellsReconciliationAndRunDqSignals() {
        FakeQueries queryFake = completeDayQueries();
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 1, 2);

        PipelineCalendarView view = service.calendar(DATE, DATE, "orders", "BIZ_DATE");

        assertEquals(9, queryFake.queryCount);
        assertEquals(1, view.days().size());
        DayView day = view.days().getFirst();
        assertEquals(List.of(PipelineLayer.LANDING, PipelineLayer.ODS, PipelineLayer.DWD, PipelineLayer.ADS),
                day.cells().stream().map(CellView::layer).toList());
        assertTrue(day.cells().stream().allMatch(cell -> cell.status() == PipelineStatus.OK), day.toString());
        assertTrue(PipelineStatus.allOk(day.cells().stream().map(CellView::status).toList()));
        assertEquals(DATE, day.sourceDt(), "投递日旁注等于业务日时对齐");

        CellView landing = day.cells().getFirst();
        assertEquals(96L, landing.files());
        assertEquals(73400320L, landing.bytes());
        assertEquals("SUCCESS_MARKER", landing.arrivalBasis());
        assertEquals(arrivedMs(DATE), landing.arrivedMs());
        assertEquals(arrivedMs(DATE) - 3L * 24 * 60 * 60 * 1000, landing.firstTimeMs(),
                "首次到达不能被「最近一次扫描」覆盖");
        assertEquals(arrivedMs(DATE), landing.lastTimeMs());
        assertEquals(2, landing.rounds(), "同一天看到过两批不同文件");
        CellView ods = day.cells().get(1);
        assertEquals(1200L, ods.ingestRows());
        assertEquals(1L, ods.batches());
        assertEquals(1, ods.rounds());
        assertEquals(arrivedMs(DATE) + 30 * 60 * 1000, ods.firstTimeMs());
        assertEquals(arrivedMs(DATE) + 30 * 60 * 1000, ods.lastTimeMs());
        assertEquals(1180L, ods.bizRows());
        assertEquals(1170L, ods.distinctOrders());
        CellView dwd = day.cells().get(2);
        assertEquals(1170L, dwd.rows());
        assertEquals(1, dwd.rounds(), "silver 里只有一种 updated_at → 写入次数 1");
        CellView ads = day.cells().get(3);
        assertEquals(1162L, ads.orderCnt());
        assertEquals(1, ads.rounds(), "ADS 无记账时只有 max(updated_at) 一个时刻 → 1 次");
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

    /**
     * 投递日旁注来自 SQL 的「主导投递日」（按计数取众数，并列取最早投递日），业务日与它不齐时
     * 保留原值供页面标黄。SQL 侧为什么不能用 {@code min} 见
     * {@code queryParametersBindDatesAndReconciliationScansLookaheadDays}。
     */
    @Test
    void dayCarriesSourceDtFromTheDeliveryDateOfThatBusinessDaysEvents() {
        FakeQueries queryFake = emptyQueries();
        LocalDate deliveredNextDay = DATE.plusDays(1);
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "1", "1", "1", "1", "0", "0", deliveredNextDay.toString()))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(deliveredNextDay, day.sourceDt(), "业务日与投递日对不齐时保留 source_dt 供页面标黄");
    }

    @Test
    void noDataAndUnknownAreDifferent() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", null, "0", "0", null, null, "1", "scan"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        DayView scannedEmpty = service.calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().getFirst().status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(1).status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(2).status());
        assertEquals(PipelineStatus.NO_DATA, scannedEmpty.cells().get(3).status());

        FakeQueries unscannedQueries = emptyQueries();
        DayView unscanned = service(unscannedQueries, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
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

        PipelineCalendarView view = service.calendar(DATE, DATE, "orders", null);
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
                () -> service(allFailed, new LakeProperties(), NOW, 0, 0).calendar(DATE, DATE, null, null));
        assertEquals(ErrorCode.QUERY_ENGINE_UNAVAILABLE, exception.code());
    }

    @Test
    void odsIngestAccountingKeepsPageAliveWhenOtherLayerQueriesFail() {
        // 四层全失败才 503；只有对账失败时入湖账仍然可用，不能因为 reconcile 连带把页面判死
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(0, 3, 4, 5); // LANDING / 对账 / silver / gold 失败
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        CellView ods = view.days().getFirst().cells().get(1);
        assertEquals(1200L, ods.ingestRows(), "入湖账成功时行数不能随对账失败一起消失");
        assertEquals(1L, ods.batches());
        assertEquals(PipelineStatus.UNKNOWN, ods.status(), "业务日口径缺失仍然降级未知");
    }

    @Test
    void reconcileFailureIsAttributedToReconcileNotDwd() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(3); // query 4 = 对账
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        assertEquals(1, view.warnings().stream()
                .filter(warning -> "RECONCILE".equals(warning.layer())).count());
        assertEquals(0, view.warnings().stream()
                .filter(warning -> "DWD".equals(warning.layer())).count(), "对账失败不能归到 DWD");
        DayView day = view.days().getFirst();
        assertEquals(PipelineStatus.UNKNOWN, day.cells().get(1).status());
        assertEquals(PipelineStatus.UNKNOWN, day.cells().get(2).status());
        assertEquals(1L, day.cells().get(1).batches(), "入湖账事实不随对账缺失消失");
        assertNull(day.reconcile());
    }

    @Test
    void dwdAndAdsKeepOwnFactsWhenOnlyReconcileFails() {
        // 对账读不到只是缺了跨层口径，不丢已读到的 DWD/ADS 本层事实：行数、更新时间、
        // 写入口径与次数照常给出，状态降 UNKNOWN（与 ODS 同一条降级策略）。
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(3); // 只有对账查询失败
        long processedMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        long adsWrittenMs = processedMs + 15 * 60 * 1000L;

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals(PipelineStatus.UNKNOWN, dwd.status(), "口径缺了不能乐观标正常");
        assertEquals(1170L, dwd.rows(), "silver 已读到的行数不随对账失败消失");
        assertEquals("EARLIEST_WRITE", dwd.lastWriteBasis());
        assertEquals(processedMs, dwd.lastUpdatedMs());
        assertEquals(processedMs, dwd.firstTimeMs());
        assertEquals(processedMs, dwd.lastTimeMs());
        assertEquals(1, dwd.rounds());

        CellView ads = day.cells().get(3);
        assertEquals(PipelineStatus.UNKNOWN, ads.status());
        assertEquals(42L, ads.rows(), "gold 已读到的行数不随对账失败消失");
        assertEquals(1162L, ads.orderCnt());
        assertEquals(new BigDecimal("128000.00"), ads.gmv());
        assertEquals("LAST_WRITE", ads.lastWriteBasis());
        assertEquals(adsWrittenMs, ads.lastUpdatedMs());
        assertNull(ads.firstTimeMs(), "没有账本事件时 ADS 覆盖写给不出首末中的「首」");
        assertEquals(adsWrittenMs, ads.lastTimeMs());
        assertEquals(1, ads.rounds());
    }

    @Test
    void silverFailureKeepsLedgerFactsAndGoldFactsButDegradesStatus() {
        // silver 查询失败：DWD 行数未知，但独立账本里的 DWD 写入仍应保留；ADS 的 gold 事实也不能跟着消失。
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(4); // silver
        long dwdWrittenMs = arrivedMs(DATE) + 3 * 60 * 60 * 1000L;
        long adsWrittenMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L + 15 * 60 * 1000L;
        queryFake.respond(8, result(List.of(
                Arrays.asList(DAY, "DWD", "true", String.valueOf(dwdWrittenMs), "run-dwd"),
                Arrays.asList(DAY, "ADS", "true", String.valueOf(adsWrittenMs), "run-ads"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals(PipelineStatus.UNKNOWN, dwd.status());
        assertNull(dwd.rows(), "silver 查询失败时行数未知，不能伪造 0");
        assertEquals("FIRST_DONE", dwd.lastWriteBasis(), "账本事件仍能给出写入口径");
        assertEquals(dwdWrittenMs, dwd.lastUpdatedMs());
        assertEquals(dwdWrittenMs, dwd.firstTimeMs());
        assertEquals(dwdWrittenMs, dwd.lastTimeMs());
        assertEquals(1, dwd.rounds());

        CellView ads = day.cells().get(3);
        assertEquals(PipelineStatus.UNKNOWN, ads.status(), "silver 缺了算不出恒等式残差，只能未知");
        assertEquals(42L, ads.rows());
        assertEquals(1162L, ads.orderCnt());
        assertEquals(new BigDecimal("128000.00"), ads.gmv());
        assertEquals("FIRST_DONE", ads.lastWriteBasis());
        assertEquals(adsWrittenMs, ads.lastUpdatedMs());
        assertEquals(adsWrittenMs, ads.firstTimeMs());
        assertEquals(adsWrittenMs, ads.lastTimeMs());
        assertEquals(1, ads.rounds());
    }

    @Test
    void goldFailureKeepsAdsLedgerFactsAndDwdFacts() {
        // gold 查询失败：ADS 行数/金额未知，但账本写入仍在；DWD 的 silver/账本事实照常给。
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(5); // gold
        long dwdWrittenMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        long adsWrittenMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L + 30 * 60 * 1000L;
        queryFake.respond(8, result(List.of(
                Arrays.asList(DAY, "DWD", "true", String.valueOf(dwdWrittenMs), "run-dwd"),
                Arrays.asList(DAY, "ADS", "true", String.valueOf(adsWrittenMs), "run-ads"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals(PipelineStatus.OK, dwd.status());
        assertEquals(1170L, dwd.rows());
        assertEquals("FIRST_DONE", dwd.lastWriteBasis());
        assertEquals(dwdWrittenMs, dwd.lastUpdatedMs());

        CellView ads = day.cells().get(3);
        assertEquals(PipelineStatus.UNKNOWN, ads.status());
        assertNull(ads.rows(), "gold 查询失败时行数未知，不能伪造 0");
        assertNull(ads.orderCnt());
        assertNull(ads.gmv());
        assertEquals("FIRST_DONE", ads.lastWriteBasis(), "账本事件仍能给出写入口径");
        assertEquals(adsWrittenMs, ads.lastUpdatedMs());
        assertEquals(adsWrittenMs, ads.firstTimeMs());
        assertEquals(adsWrittenMs, ads.lastTimeMs());
        assertEquals(1, ads.rounds());
    }

    @Test
    void writeRoundsDoesNotDoubleCountSameWriteAcrossRawAndLedgerTimestamps() {
        // 同一次写入在 silver/gold 的 updated_at（Trino 毫秒换算）与账本 written_ms（Spark 侧）
        // 可能差 1ms：取并集会把它数成两次，新口径按匹配窗视为同一次写入，且明细行数对得上。
        long rawWriteMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        long ledgerWriteMs = rawWriteMs + 1L;
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rawWriteMs), String.valueOf(rawWriteMs), "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "42", "1162", "128000.00",
                String.valueOf(rawWriteMs + 15 * 60 * 1000L)))));
        List<List<String>> events = List.of(
                Arrays.asList(DAY, "DWD", "true", String.valueOf(ledgerWriteMs), "run-dwd"),
                Arrays.asList(DAY, "ADS", "true",
                        String.valueOf(rawWriteMs + 15 * 60 * 1000L + 1L), "run-ads"));
        queryFake.respond(8, result(events));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(1, day.cells().get(2).rounds(),
                "silver updated_at 与账本 written_ms 差 1ms 是同一次写入，不能算两次");
        assertEquals(1, day.cells().get(3).rounds(),
                "gold updated_at 与账本 written_ms 差 1ms 是同一次写入，不能算两次");

        FakeQueries detailFake = completeDayQueries();
        detailFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rawWriteMs), String.valueOf(rawWriteMs), "1"))));
        detailFake.respond(5, result(List.of(Arrays.asList(DAY, "42", "1162", "128000.00",
                String.valueOf(rawWriteMs + 15 * 60 * 1000L)))));
        detailFake.respond(8, result(events));
        PipelineDayView detail = service(detailFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertEquals(2, detail.layerWrites().size(),
                "每层一条写入；毫秒误差不能补出假的推断行: " + detail.layerWrites());
    }

    @Test
    void opsSignalFailuresDoNotTurnDataIntoNoData() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(6, 7); // RUN DQ
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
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
                .calendar(DATE, DATE, "orders", null).days().getFirst();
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

    /**
     * 同一检查项在同一天会有多行（日常 quality 每轮给窗口内每天各追加一组）。契约里的
     * {@code dq.checks / dq.failed} 问的是「检查项数 / 失败项数」，不是行数：两轮跑完不能把
     * 6 项说成 12 项、1 项失败说成 2 项；取最近一次观测，重跑后已修好的项不该继续报失败。
     */
    @Test
    void dqCountsChecksNotRunsAndKeepsTheLatestObservationPerCheck() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(7, result(List.of(
                Arrays.asList(DAY, "run-1", "bronze_duplicate_rate", "WARN", "0.9", "0.2", "", "1000"),
                Arrays.asList(DAY, "run-1", "silver_unique", "ERROR", "0", "0", "", "1000"),
                Arrays.asList(DAY, "run-2", "bronze_duplicate_rate", "WARN", "0.1", "0.2", "", "2000"),
                Arrays.asList(DAY, "run-2", "silver_unique", "ERROR", "0", "0", "", "2000"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(2, day.dq().checks(), "4 行观测只有 2 个检查项");
        assertEquals(0, day.dq().failed(), "第二轮 duplicate_rate 已回到阈值内，不该继续算失败");
        assertEquals("PASS", day.dq().status());
    }

    /** 抽屉的 dq 明细与摘要同口径：同一检查项只留最近一次，否则列 12 行而摘要说 6 项。 */
    @Test
    void singleDayDqListKeepsOneRowPerCheckSoItMatchesTheSignalCount() {
        FakeQueries queryFake = completeDayQueries();
        List<List<String>> twoRuns = List.of(
                Arrays.asList(DAY, "run-1", "silver_unique", "ERROR", "0", "0", "", "1000"),
                Arrays.asList(DAY, "run-2", "silver_unique", "ERROR", "0", "0", "", "2000"));
        queryFake.respond(7, result(twoRuns));
        queryFake.respond(10, result(twoRuns));

        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertEquals(1, view.dq().size(), "同一检查项两轮只留最近一次");
        assertEquals("run-2", view.dq().getFirst().runId());
    }

    private static String dqStatus(List<List<String>> rows) {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(7, result(rows));
        return service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst().dq().status();
    }

    @Test
    void reconciliationSeparatesDuplicateMovedOutLateStaleAndIdentityResiduals() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "1", "1", "0", "0", "1", "1")))); // B_biz=1 O=1 E=0 inSilver=0 late=1 stale=1
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1", "1", "1.00", "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "1", "1", "1.00", "1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        DayView day = service.calendar(DATE, DATE, "orders", null).days().getFirst();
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
    void reconciliationFoldsCrossDayMoveIntoMovedOut() {
        // 列顺序：dt, biz_rows, distinct_orders, expected, in_silver_same_day,
        //         late_missing, stale_missing, source_dt, cross_day_move
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "5", "5", "3", "1", "0", "0", DAY, "2"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(4, day.reconcile().movedOut(), "O-E=2 加上跨日搬行 2，共 4");
        assertEquals(0, day.reconcile().staleMissing(), "跨日搬行不计入红残差");
    }

    @Test
    void explicitOversusEConstructionDoesNotTurnMovedOutIntoDuplicate() {
        // “当天有事件、最新在次日”的订单：B_biz=1 O=1 E=0；dupEvents=0 movedOut=1。
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1", "1", "0", "0", "0", "0"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(0, day.reconcile().dupEvents());
        assertEquals(1, day.reconcile().movedOut());
    }

    @Test
    void futureDatesAreNoDataWhenScanSucceededAndNoRowsExist() {
        // future 判的是「这个业务日（UTC 日）开始了没有」，跟展示时区无关
        LocalDate future = LocalDate.ofInstant(NOW, ZoneOffset.UTC).plusDays(2);
        FakeQueries queryFake = emptyQueries();
        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(future, future, "orders", null);
        DayView day = view.days().getFirst();
        assertTrue(day.future());
        assertFalse(day.overdue());
        assertFalse(day.expected());
        assertTrue(day.cells().stream().allMatch(cell -> cell.status() == PipelineStatus.NO_DATA));
        // 未来日仍计入 kpi.range：成功查询且无行时归 NO_DATA，不因 future=true 被剔除
        assertEquals(1, view.kpi().range().bizDates());
        assertEquals(1, view.kpi().range().noData());
        assertEquals(0, view.kpi().range().unknown());
    }

    @Test
    void odsMissingUsesUpstreamFilesNotReady() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", "not ready", "1", "100", "1", "FILE_MTIME",
                "1", "scan"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(PipelineStatus.PARTIAL, day.cells().getFirst().status());
        assertEquals(PipelineStatus.MISSING, day.cells().get(1).status(),
                "ODS 看落地有文件，不看 ready=false");
    }

    @Test
    void odsIsMissingWhenLandedBatchIsNotIngestedEvenIfLateEventsExist() {
        // 今天的落地已经到了（files>0），但这一天的入湖账还是 0 行；
        // reconcile 里有别的投递日迟到进来的业务日事件（bizRows=2）不能把 ODS 判成正常。
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "24", "99462",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(NOW.toEpochMilli()), "scan",
                String.valueOf(arrivedMs(DATE)), "1"))));
        queryFake.respond(2, result(List.of())); // ODS 入湖账：没有 source_dt=D 的行
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "2", "2", "2", "2", "0", "0"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView ods = day.cells().get(1);
        assertEquals(0L, ods.ingestRows());
        assertEquals(0L, ods.batches());
        assertEquals(2L, ods.bizRows(), "业务日口径照常展示迟到事件数");
        assertEquals(PipelineStatus.MISSING, ods.status(), "落地已有文件但还没入湖，不能标正常");
        assertEquals(PipelineStatus.MISSING, day.cells().get(2).status(), "上游断链时 DWD 不能显示正常");
        assertEquals(PipelineStatus.MISSING, day.cells().get(3).status(), "上游断链时 ADS 不能显示正常");
    }

    @Test
    void odsMissingCapsDownstreamWithRowsToPartial() {
        // 15 号真实现场：15 号落地已到但未入湖；bronze/silver/gold 里只有上一批投递里
        // 迟到进来的 2 条事件（event_time 落在 15 号），下游有行不等于这一天处理完了。
        FakeQueries queryFake = emptyQueries();
        long arrived = arrivedMs(DATE);
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "24", "99462",
                String.valueOf(arrived), "SUCCESS_MARKER", String.valueOf(NOW.toEpochMilli()), "scan",
                String.valueOf(arrived), "1"))));
        queryFake.respond(2, result(List.of())); // 没有 source_dt=D 的入湖账
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "2", "2", "2", "2", "0", "0"))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "2", "0", "964.38",
                String.valueOf(arrived + 60_000)))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "2", "2", "964.38",
                String.valueOf(arrived + 120_000)))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(PipelineStatus.MISSING, day.cells().get(1).status());
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(2).status(),
                "下游有行也只能是部分，不能标正常");
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(3).status(),
                "上游断链时 ADS 同样不能标正常");
        assertEquals(PipelineStatus.MISSING,
                PipelineStatus.overall(day.cells().stream().map(CellView::status).toList()));
    }

    @Test
    void ingestedBatchNotYetTransformedIsPartialEvenWhenStraySilverRowsExist() {
        // 12-18 现场：今天这批已入湖（ODS 有行），但 transform 还没跑，DWD/ADS 还是昨天写下的
        // 3 条零散行；对账里 1776 条因为入湖晚于上次处理被归到 lateMissing（正常迟到，灰）。
        // 不能因为 silver/gold 有这 3 行就把 DWD/ADS 标成正常——「今天已入湖未处理」必须可见。
        long arrived = arrivedMs(DATE);
        long ingestMs = arrived + 60_000;
        long lastTransformMs = arrived - 30 * 60_000;
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "23", "96664",
                String.valueOf(arrived), "SUCCESS_MARKER", String.valueOf(NOW.toEpochMilli()), "scan",
                String.valueOf(arrived), "1"))));
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "2056", "1",
                String.valueOf(ingestMs), String.valueOf(ingestMs), "run-ingest"))));
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "1832", "1780", "1779", "3", "1776", "0", DAY))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "3", "0", "1813.08",
                String.valueOf(lastTransformMs), String.valueOf(lastTransformMs), "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "3", "3", "1813.08",
                String.valueOf(lastTransformMs + 4000)))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        DayView day = service.calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(PipelineStatus.OK, day.cells().get(1).status(), "已入湖，ODS 正常");
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(2).status(),
                "入湖晚于上次 transform 写入：DWD 有残留行也只能是部分，不能标正常");
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(3).status(), "DWD 未处理完时 ADS 不能显示正常");
        assertEquals(PipelineStatus.PARTIAL,
                PipelineStatus.overall(day.cells().stream().map(CellView::status).toList()));

        FakeQueries drawerQueries = emptyQueries();
        drawerQueries.respond(0, queryFake.responded(0));
        drawerQueries.respond(2, queryFake.responded(2));
        drawerQueries.respond(3, queryFake.responded(3));
        drawerQueries.respond(4, queryFake.responded(4));
        drawerQueries.respond(5, queryFake.responded(5));
        PipelineDayView detail = service(drawerQueries, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertTrue(detail.nextAction().contains("--job transform --backfill"), detail.nextAction());
        assertTrue(detail.nextAction().contains("--backfill-key transform-" + DAY), detail.nextAction());
    }

    @Test
    void lateEventsFromNextBatchDoNotTurnAlreadyProcessedDayPartial() {
        // 次日投递的批次里 10% 迟到事件（event_time 落在本日）晚于本日 transform 入湖，
        // 会进 lateMissing；但本日自己的投递批次早已处理完，不能因此把本日长期标黄。
        long arrived = arrivedMs(DATE);
        long ingestMs = arrived + 30 * 60_000;
        long processedMs = arrived + 4 * 60 * 60_000;
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "2054", "2040", "2007", "2032", "223", "0", DAY))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "2032", "68", "100000.00",
                String.valueOf(processedMs), String.valueOf(processedMs), "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "100", "1964", "100000.00",
                String.valueOf(processedMs + 15 * 60_000)))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertTrue(ingestMs < processedMs, "本日批次入湖早于本日 transform 写入");
        assertEquals(223L, day.reconcile().lateMissing());
        assertEquals(PipelineStatus.OK, day.cells().get(2).status());
        assertEquals(PipelineStatus.OK, day.cells().get(3).status());
    }

    @Test
    void lateReingestOfAlreadyProcessedHistoricalDayStaysOk() {
        // 12-10 现场：历史日 12-17 又入湖了一批（晚于 silver 最近写入 12-14），
        // 但 silver 已含全部应有订单（lateMissing=0、staleMissing=0、恒等式平）。
        // 这是重投/迟到事件，不是「已入湖未处理」，不能把历史日标成残差。
        long arrived = arrivedMs(DATE);
        long ingestMs = arrived + 5 * 24 * 60 * 60_000L;
        long processedMs = arrived + 2 * 24 * 60 * 60_000L;
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "12300", "6",
                String.valueOf(ingestMs), String.valueOf(ingestMs), "run-reingest"))));
        queryFake.respond(3, result(List.of(Arrays.asList(
                DAY, "11595", "1990", "1988", "1988", "0", "0", DAY))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1988", "84", "100000.00",
                String.valueOf(processedMs), String.valueOf(processedMs), "1"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "100", "1904", "100000.00",
                String.valueOf(processedMs + 60_000)))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertTrue(ingestMs > processedMs, "历史日重投入湖晚于上次 transform 写入");
        assertEquals(0L, day.reconcile().lateMissing());
        assertEquals(PipelineStatus.OK, day.cells().get(2).status(),
                "lateMissing=0 说明这一批不需要再处理，不能标残差");
        assertEquals(PipelineStatus.OK, day.cells().get(3).status());
        assertEquals(PipelineStatus.OK,
                PipelineStatus.overall(day.cells().stream().map(CellView::status).toList()));
    }

    @Test
    void dwdPartialCapsAdsToPartial() {
        // DWD 有 staleMissing（残余缺口），ADS 恒等式对的是 silver 自身所以残差为 0，
        // 但 ADS 不能比 DWD 更健康：金表同样缺了这些单。
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1180", "1170", "1170", "1170", "0", "5"))));
        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(PipelineStatus.PARTIAL, day.cells().get(2).status());
        assertEquals(PipelineStatus.PARTIAL, day.cells().get(3).status(),
                "DWD 有缺口时 ADS 不能显示正常");
    }

    @Test
    void kpiTodayUsesArrivalDateIndependentlyOfBusinessWindowAndDeltaUsesBytesOnly() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(1, result(List.of(
                Arrays.asList("today", "200", "8", "2"),
                Arrays.asList("yesterday", "100", "4", "1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineCalendarView history = service.calendar(LocalDate.parse("2025-01-01"), LocalDate.parse("2025-01-14"), "orders", "ARRIVAL_DATE");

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
                DATE, nextDate, "orders", "ARRIVAL_DATE");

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
        // 缺省的「今天」按展示时区（默认北京时间）：页面把时刻画成北京时间，日期控件不能还写着昨天
        LocalDate today = LocalDate.ofInstant(NOW, java.time.ZoneId.of("Asia/Shanghai"));
        assertEquals(14, view.days().size());
        assertEquals(today, view.to());
        assertEquals(today.minusDays(13), view.from());
        PipelineCalendarView.RangeKpiView range = view.kpi().range();
        assertEquals(14, range.bizDates());
        assertEquals(14, range.done() + range.partial() + range.missing() + range.noData() + range.unknown());
    }

    @Test
    void displayZoneDecidesDefaultWindowAndTodayKpiBoundaryButNotFutureFlag() {
        // 北京时间 2026-12-12 04:00（UTC 还停在 12-11）：三件事必须同时成立——
        // 1) 缺省窗口右端是「北京今天」12-12，不是 UTC 的 12-11；
        // 2) kpi.today 的日界是北京 12-12 00:00 → 12-13 00:00（= UTC 12-11T16:00Z → 12-12T16:00Z）；
        // 3) 业务日 12-12（UTC 日）还没开始，所以要标 future：标「未扫描」会被算进「有缺口」，
        //    每天凌晨 0–8 点造一次假告警。
        Instant beijingEarlyMorning = Instant.parse("2026-12-11T20:00:00Z");
        FakeQueries queryFake = emptyQueries();
        PipelineCalendarView view = service(queryFake, new LakeProperties(), beijingEarlyMorning, 0, 0)
                .calendar(null, null, "orders", null);

        assertEquals(LocalDate.of(2026, 12, 12), view.to());
        assertEquals(LocalDate.of(2026, 11, 29), view.from());
        assertTrue(view.days().getLast().future(), "北京 08:00 前，这一天的业务日还没开始");

        Object[] todayParams = queryFake.params.get(1);
        assertEquals(Instant.parse("2026-12-11T16:00:00Z").toEpochMilli(), todayParams[1]);
        assertEquals(Instant.parse("2026-12-12T16:00:00Z").toEpochMilli(), todayParams[2]);
        assertEquals(Instant.parse("2026-12-10T16:00:00Z").toEpochMilli(), todayParams[3]);
    }

    @Test
    void arrivalDayBucketingUsesDisplayZoneInsteadOfUtcDate() {
        LocalDate bizDate = LocalDate.of(2026, 12, 11);
        // 北京时间 12-12 03:00 到达（UTC 仍是 12-11 19:00）：到达日要归 12-12，
        // 否则柱子在 12-11 那一列、tooltip 却写着 12-12 03:00。
        long arrivedMs = Instant.parse("2026-12-11T19:00:00Z").toEpochMilli();
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(bizDate.toString(), "true", null, "1", "100",
                String.valueOf(arrivedMs), "SUCCESS_MARKER", "1", "scan"))));

        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(bizDate, bizDate, "orders", "ARRIVAL_DATE");

        assertEquals(LocalDate.of(2026, 12, 12), view.kpi().arrivalDays().getFirst().date());
        assertEquals(bizDate, view.days().getFirst().date(), "days[] 仍按业务日，不跟着展示时区改");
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
        assertEquals(9, queryFake.queryCount);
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
        service.calendar(DATE, DATE, "orders", null, "MATRIX", List.of());
        service.calendar(DATE, DATE, "orders", null, "CALENDAR", List.of());
        service.calendar(DATE, DATE, "orders", null, "CALENDAR", List.of());
        assertEquals(18, queryFake.queryCount, "第二个视图要真查一次，第三次命中缓存");
    }

    @Test
    void invalidViewIsBadRequest() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, assertThrows(ApiException.class,
                () -> service.calendar(DATE, DATE, "orders", null, "MONTH", List.of())).code());
        // 大小写与首尾空白按容错处理：calendar / " CALENDAR " 都是月历，不是非法值
        assertEquals(PipelineView.CALENDAR,
                service.calendar(DATE, DATE, "orders", null, " calendar ", List.of()).view());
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
        DayView overdue = service.calendar(DATE, DATE, "orders", null).days().getFirst();
        assertTrue(overdue.overdue());
        assertEquals(PipelineStatus.NO_DATA, overdue.cells().getFirst().status());

        FakeQueries staleQueries = emptyQueries();
        staleQueries.respond(0, result(List.of(Arrays.asList(DAY, "false", null, "0", "0", null, null,
                String.valueOf(deadline.toEpochMilli() - 7 * 60 * 60 * 1000), "scan"))));
        DayView stale = service(staleQueries, properties, deadline, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertFalse(stale.overdue(), "库存过期时不判 overdue");
    }

    @Test
    void landingReadFailureIsUnknownNotNoDataAndDoesNotTriggerOverdue() {
        Instant deadline = DATE.plusDays(1).atTime(6, 0).toInstant(ZoneOffset.UTC);
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "false", "读取落地区失败: Permission denied",
                "0", null, null, null, String.valueOf(deadline.toEpochMilli()), "scan"))));
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setArrivalDeadlineHour(6);

        DayView day = service(queryFake, properties, deadline, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView landing = day.cells().getFirst();
        assertEquals(PipelineStatus.UNKNOWN, landing.status(),
                "读取落地区失败是未知，不能冒充 NO_DATA（上游无数据）");
        assertEquals("读取落地区失败: Permission denied", landing.reason());
        assertNull(landing.files(), "file_count=0 是读失败占位，不能伪造为已知 0 个文件");
        assertNull(landing.bytes(), "bytes=NULL 必须保持 null，不能变成 0 字节");
        assertNull(landing.ready(), "读失败时 ready 未知");
        assertNull(landing.arrivedMs());
        assertNotNull(landing.checkedAt());
        assertFalse(Boolean.TRUE.equals(landing.stale()));
        assertFalse(day.overdue(), "读不到不等于上游没到：不能标 overdue 催上游");
    }

    @Test
    void lateMissingGraceDaysBoundary() {
        assertEquals(2, new LakeProperties().getPipeline().getReconcileGraceDays(),
                "默认宽限期 2 天：D+2 当天仍灰、D+3 起转黄");
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE, 2));
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(1), 2));
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(2), 2),
                "D+2 当天仍在宽限期内（灰）");
        assertTrue(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(3), 2),
                "D+3 起超过宽限期才转黄");
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE, 0),
                "grace=0 时 D 当天仍灰");
        assertTrue(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(1), 0));
        assertFalse(PipelineCalendarService.lateMissingEscalated(DATE, DATE, -1),
                "负值按 0 处理");
        assertTrue(PipelineCalendarService.lateMissingEscalated(DATE, DATE.plusDays(1), -1));
    }

    @Test
    void cacheKeyAndTtlAndSingleFlight() {
        FakeQueries queryFake = emptyQueries();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(9, queryFake.queryCount);
        service.calendar(DATE, DATE, "orders", "ARRIVAL_DATE");
        assertEquals(18, queryFake.queryCount);
    }

    @Test
    void invalidateDropsCachedCalendarImmediately() {
        // readiness-scan / ingest 完成后必须让下一次请求立刻重查，不能等 120s TTL 自然过期
        // （否则页面会继续显示旧的 scanReminders，催用户重跑刚跑完的库存扫描）。
        FakeQueries queryFake = emptyQueries();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(9, queryFake.queryCount);

        service.invalidate();
        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(18, queryFake.queryCount, "失效后下一次请求必须立即重查");
    }

    @Test
    void invalidateDiscardsInFlightLoadInsteadOfLettingItRepopulateCache() throws Exception {
        FakeQueries queryFake = emptyQueries();
        queryFake.delayMs = 80;
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            java.util.concurrent.CompletableFuture<PipelineCalendarView> stale =
                    java.util.concurrent.CompletableFuture.supplyAsync(
                            () -> service.calendar(DATE, DATE, "orders", "BIZ_DATE"), executor);
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
            while (queryFake.queryCount == 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            service.invalidate();
            stale.get();
        } finally {
            executor.shutdownNow();
        }

        queryFake.delayMs = 0;
        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(18, queryFake.queryCount, "失效前的在途结果不能写回缓存");
    }

    @Test
    void singleDayBypassesCacheInBothDirections() {
        // §6.2 / §6.4：抽屉不进缓存，每次现查——既不命中矩阵的缓存，也不把自己的结果喂给矩阵
        FakeQueries queryFake = completeDayQueries();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(9, queryFake.queryCount);

        service.day(DATE, "orders");
        assertEquals(22, queryFake.queryCount,
                "抽屉不能复用上一步矩阵缓存，9 条日历查询（含进度账本）+ 4 条自有查询现查");
        service.day(DATE, "orders");
        assertEquals(35, queryFake.queryCount, "再次打开抽屉仍要现查");

        service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals(35, queryFake.queryCount, "抽屉的结果不写缓存，矩阵仍命中原缓存");
    }

    @Test
    void incompleteViewIsNotCachedSoTheNextRequestSeesTheRealData() {
        // 一次瞬时失败（Trino 取消、浏览器 abort 打断 JDBC）如果被钉住整整一个 TTL，
        // 页面会在两分钟里一直显示「这一层整列没有批次」，而点开单日抽屉又是好的（抽屉每次现查）。
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(2); // query 3 = ODS 入湖账
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setCacheSeconds(120);
        PipelineCalendarService service = service(queryFake, properties, NOW, 0, 0);

        PipelineCalendarView broken = service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertEquals("QUERY_FAILED", broken.warnings().getFirst().code());
        assertNull(broken.days().getFirst().cells().get(1).batches(), "读不到必须是未知，不能是 0 批");
        assertEquals(9, queryFake.queryCount);

        queryFake.failedQueries = Set.of();
        PipelineCalendarView healed = service.calendar(DATE, DATE, "orders", "BIZ_DATE");
        assertTrue(healed.warnings().isEmpty(), "重试用例本身没失败：这次不该再带 QUERY_FAILED");
        assertEquals(18, queryFake.queryCount, "失败的结果不进缓存：下一次请求必须真查");
    }

    @Test
    void odsKeepsBatchCountWhenOnlyTheReconcileQueryFails() {
        // 对账只是「业务日口径」的另一个来源：它读不到时「这一天入了几批」照样有答案。
        // 早先要求两个查询都成功才给数，一次对账失败就能让「文件/批次」列整列变横线。
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(3); // query 4 = DWD 对账
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        CellView ods = service.calendar(DATE, DATE, "orders", null).days().getFirst().cells().get(1);

        assertEquals(1L, ods.batches(), "批次来自入湖账，不受对账失败影响");
        assertEquals(1200L, ods.ingestRows());
        assertNull(ods.bizRows(), "业务日口径没读到必须是未知，不能伪造成 0 行");
        assertNull(ods.distinctOrders());
        assertEquals(PipelineStatus.UNKNOWN, ods.status(), "口径缺了就不能乐观地标正常");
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
                .calendar(DATE, DATE, "orders", null);
        assertEquals(Boolean.FALSE, fresh.days().getFirst().cells().getFirst().stale());
        assertFalse(fresh.kpi().scan().stale());

        // 7 小时前扫过：超过 2×TTL，LANDING 格标过期、kpi.scan 也过期——两处必须同一条判据
        long sevenHoursAgo = NOW.toEpochMilli() - 7 * 60 * 60 * 1000L;
        FakeQueries staleQueries = emptyQueries();
        staleQueries.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "1024",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(sevenHoursAgo), "scan"))));
        PipelineCalendarView stale = service(staleQueries, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        assertEquals(Boolean.TRUE, stale.days().getFirst().cells().getFirst().stale());
        assertTrue(stale.kpi().scan().stale());
    }

    @Test
    void singleDayIncludesRunsDqBronzeBatchesCellsAndCopyableNextAction() {
        FakeQueries queryFake = completeDayQueries();
        long firstIngestMs = arrivedMs(DATE);
        queryFake.respond(9, result(List.of(Arrays.asList(DAY, "run-1", "transform", "FAILED", "3", "RETRYABLE",
                String.valueOf(firstIngestMs), String.valueOf(firstIngestMs + 1000), "1000", "failed once"))));
        queryFake.respond(10, result(List.of(Arrays.asList(DAY, "run-1", "silver_unique", "ERROR", "1", "0",
                "duplicate", String.valueOf(firstIngestMs + 1000)))));
        queryFake.respond(11, result(List.of(Arrays.asList("run-1", DAY, "1200",
                String.valueOf(firstIngestMs), String.valueOf(firstIngestMs + 500)))));
        // 第 12 条：库存扫描全部行（同一批被扫两次 → 第二条 repeat）
        queryFake.respond(12, result(List.of(
                Arrays.asList(String.valueOf(firstIngestMs - 3_600_000L),
                        String.valueOf(firstIngestMs - 3 * 24 * 60 * 60 * 1000L),
                        "96", "73400320", "true", null, "scan-1"),
                Arrays.asList(String.valueOf(firstIngestMs - 1_800_000L),
                        String.valueOf(firstIngestMs - 3 * 24 * 60 * 60 * 1000L),
                        "96", "73400320", "true", null, "scan-2"),
                Arrays.asList(String.valueOf(firstIngestMs - 600_000L),
                        String.valueOf(firstIngestMs), "96", "73400320", "true", null, "scan-3"))));
        // 进度账本（load 的第 9 条查询，抽屉复用这份行，不再重复查）：首次完成记账（带 run_id）。
        // 记账时刻与 silver 的 updated_at 对齐（到达后 4h），否则「耗时」会拿一条早于入湖的记账算出 3 秒。
        long dwdFirstDoneMs = firstIngestMs + 4 * 60 * 60 * 1000L;
        queryFake.respond(8, result(List.of(Arrays.asList(DAY, "DWD", "true",
                String.valueOf(dwdFirstDoneMs), "run-1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineDayView view = service.day(DATE, "orders");

        assertEquals(DATE, view.date());
        assertEquals("orders", view.source());
        assertEquals(4, view.cells().size());
        // 抽屉的对账事件窗口右端要往后看穿（否则单日窗口会把搬走的订单算成 lateMissing，
        // 同一天抽屉报 PARTIAL + 回填命令、矩阵却报 OK）
        assertEquals(LocalDateTime.of(DATE.plusDays(9), LocalTime.MIDNIGHT), queryFake.params.get(3)[1],
                "抽屉的 E(D) 与矩阵共用对账窗口 [D, D+9)（D+7 看穿 + 2 天缓冲，排他上界），不能只看 D+1");
        // 抽屉也要给 latency（§6.2）：累计（首次到达 → 各层）+ 分段（ODS→DWD、DWD→ADS）
        long firstArrivalOffset = 3L * 24 * 60 * 60 * 1000;
        assertEquals(firstArrivalOffset + 30 * 60 * 1000L, view.latency().arriveToOdsMs());
        assertEquals(firstArrivalOffset + 4 * 60 * 60 * 1000L, view.latency().arriveToDwdMs());
        assertEquals(firstArrivalOffset + 4 * 60 * 60 * 1000L + 15 * 60 * 1000L, view.latency().arriveToAdsMs());
        assertEquals(3 * 60 * 60 * 1000L + 30 * 60 * 1000L, view.latency().odsToDwdMs(),
                "分段：ODS 入湖（到达后 30m）→ DWD 写入（到达后 4h）");
        assertEquals(15 * 60 * 1000L, view.latency().dwdToAdsMs());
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
        assertEquals(DATE, batch.sourceDt());
        assertEquals(1200L, batch.rows());
        assertEquals(Instant.ofEpochMilli(firstIngestMs).toString(), batch.firstIngest());
        assertEquals(Instant.ofEpochMilli(firstIngestMs + 500).toString(), batch.lastIngest());

        // 到达记录：三次扫描、两批不同文件 → 第三次是真重投，前两次是同一批复扫
        assertEquals(3, view.landingScans().size());
        assertFalse(view.landingScans().get(0).repeat());
        assertTrue(view.landingScans().get(1).repeat(), "arrived_ms 相同的第二次扫描是复扫，不是又到一批");
        assertFalse(view.landingScans().get(2).repeat(), "arrived_ms 变了才是真重投");
        assertEquals("scan-3", view.landingScans().get(2).runId());

        // 写入记录：账本里的首次完成事件带 run_id 优先列出；账本没覆盖到的 ADS
        // 留存时刻（max(updated_at)）仍如实补成推断行，不编一个 run
        assertEquals(2, view.layerWrites().size());
        PipelineDayView.PipelineLayerWriteView dwdWrite = view.layerWrites().getFirst();
        assertEquals("DWD", dwdWrite.layer());
        assertEquals("FIRST_DONE", dwdWrite.basis());
        assertEquals("run-1", dwdWrite.runId(), "账本事件必须带得出 run_id");
        assertEquals(dwdFirstDoneMs, dwdWrite.atMs());
        PipelineDayView.PipelineLayerWriteView adsInferred = view.layerWrites().get(1);
        assertEquals("ADS", adsInferred.layer());
        assertEquals("LAST_WRITE", adsInferred.basis());
        assertNull(adsInferred.runId(), "账本没覆盖的留存时刻仍是推断，不能编一个 run");
        assertEquals(arrivedMs(DATE) + 4 * 60 * 60 * 1000L + 15 * 60 * 1000L, adsInferred.atMs());
        assertNotNull(view.nextAction());
        assertFalse(view.nextAction().contains("POST /api/batch"), view.nextAction());
    }

    @Test
    void singleDayBronzeBatchesAttributeByBusinessDayAndKeepSourceDt() {
        // 12-18 现场：同一业务日除了当天主批，还接收了前一天早到 3 行和 12-19 投递带进来的 226 行
        // 迟到事件；入湖记录要能看见后两者，不能只查 source_dt = D 只剩「1 批」。
        FakeQueries queryFake = completeDayQueries();
        long firstIngestMs = arrivedMs(DATE);
        long lateIngestMs = firstIngestMs + 3L * 24 * 60 * 60 * 1000;
        queryFake.respond(11, result(List.of(
                Arrays.asList("run-early", DATE.minusDays(1).toString(), "3",
                        String.valueOf(firstIngestMs), String.valueOf(firstIngestMs)),
                Arrays.asList("run-main", DAY, "1829",
                        String.valueOf(firstIngestMs + 1000), String.valueOf(firstIngestMs + 1000)),
                Arrays.asList("run-late", DATE.plusDays(1).toString(), "226",
                        String.valueOf(lateIngestMs), String.valueOf(lateIngestMs)))));

        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertEquals(3, view.bronzeBatches().size());
        PipelineDayView.PipelineBronzeBatchView late = view.bronzeBatches().get(2);
        assertEquals("run-late", late.runId());
        assertEquals(DATE.plusDays(1), late.sourceDt(),
                "投递日保留落地区日期，页面据此标注早到/迟到");
        assertEquals(226L, late.rows());
        assertEquals(Instant.ofEpochMilli(lateIngestMs).toString(), late.firstIngest());
        // 查询参数是业务日 UTC 半开区间 [D, D+1)，不是投递日
        assertEquals(LocalDateTime.of(DATE, LocalTime.MIDNIGHT), queryFake.params.get(11)[0]);
        assertEquals(LocalDateTime.of(DATE.plusDays(1), LocalTime.MIDNIGHT), queryFake.params.get(11)[1]);
    }

    @Test
    void singleDayReportsUnattributedBronzeRowsSeparately() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(2, result(List.of(
                Arrays.asList(DAY, "1200", "1",
                        String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000),
                        String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000), "ingest-1"),
                Arrays.asList(null, "7", "2", "1000", "2000", "old-run"))));

        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertEquals(7L, view.unattributedBronzeRows(), "source_dt IS NULL 的迁移前行单独给出，不并进任何一天");
        assertEquals(1200L, view.cells().get(1).ingestRows(), "当日入湖量只算 source_dt=D 的行，不含未归属行");
        assertEquals(1L, view.cells().get(1).batches());

        // 入湖账读不到时不能把「不知道」伪造成 0
        FakeQueries failed = completeDayQueries();
        failed.failedQueries = Set.of(2);
        PipelineDayView unavailable = service(failed, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertNull(unavailable.unattributedBronzeRows(), "入湖账读不到 → null，不是 0");
    }

    @Test
    void latencyUsesWriteAfterArrivalWhenEarliestRowPredatesArrival() {
        // 12-18 现场：本日投递批次 03:05 到达，但 silver 里有 3 条前一天 02:03 就写下的早到行
        // （min(updated_at) 早于到达），15:45 transform 才把这一批处理完（账本只有 REWRITE，
        // 因为这一层已有行、不算 first_done）。延迟必须算「到达 → 15:45 这次写入」，
        // 不能因为最早留存写入早于到达就整段变成「不可算」。
        FakeQueries queryFake = completeDayQueries();
        long firstArrivalMs = arrivedMs(DATE) - 3L * 24 * 60 * 60 * 1000;
        long earliestMs = firstArrivalMs - 24 * 60 * 60 * 1000L;
        long ingestMs = firstArrivalMs + 4 * 60 * 60 * 1000L + 8 * 60 * 1000L + 22 * 1000L;
        long doneMs = firstArrivalMs + 4 * 60 * 60 * 1000L + 39 * 60 * 1000L + 43 * 1000L;
        long adsDoneMs = doneMs + 3 * 1000L;
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "2056", "1",
                String.valueOf(ingestMs), String.valueOf(ingestMs), "ingest-1"))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(doneMs), String.valueOf(earliestMs), "2"))));
        queryFake.respond(5, result(List.of(Arrays.asList(DAY, "42", "1162", "128000.00",
                String.valueOf(adsDoneMs)))));
        queryFake.respond(8, result(List.of(
                Arrays.asList(DAY, "DWD", "false", String.valueOf(doneMs), "run-today"),
                Arrays.asList(DAY, "ADS", "false", String.valueOf(adsDoneMs), "run-today"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals("EARLIEST_WRITE", dwd.lastWriteBasis());
        assertEquals(earliestMs, dwd.firstTimeMs(), "首 = 最早留存写入，仍如实显示前一天的时刻");
        assertEquals(doneMs, dwd.lastTimeMs());
        assertEquals(4 * 60 * 60 * 1000L + 8 * 60 * 1000L + 22 * 1000L, day.latency().arriveToOdsMs(),
                "ODS 也要给出到达 → 首批入湖的耗时");
        assertEquals(31 * 60 * 1000L + 21 * 1000L, day.latency().odsToDwdMs(),
                "分段：ODS 入湖 07:14:05 → DWD 写入 07:45:26");
        assertEquals(4 * 60 * 60 * 1000L + 39 * 60 * 1000L + 43 * 1000L, day.latency().arriveToDwdMs(),
                "到达 → 今天这批的写入，不能因为最早留存写入早于到达就算不可算");
        assertEquals(4 * 60 * 60 * 1000L + 39 * 60 * 1000L + 46 * 1000L, day.latency().arriveToAdsMs());
        assertEquals(3 * 1000L, day.latency().dwdToAdsMs(), "DWD 07:45:26 → ADS 07:45:29");
    }

    @Test
    void dwdWithoutProgressInfersEarliestRetainedWriteFromOldRows() {
        // silver 用 MERGE，只改有变化的行：12-14 首次写入后没被迟到数据碰过的旧行
        // 保留 10:38 的 updated_at，所以没记账时也能从 min(updated_at) 推断出最早写入，
        // 不再把「最近写入 11:15」当成首次完成。ADS 是 INSERT OVERWRITE，推断不出。
        FakeQueries queryFake = completeDayQueries();
        long lastWriteMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        long earliestMs = lastWriteMs - 3 * 60 * 60 * 1000L;
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(lastWriteMs), String.valueOf(earliestMs), "2"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals("EARLIEST_WRITE", dwd.lastWriteBasis());
        assertEquals(earliestMs, dwd.lastUpdatedMs());
        assertEquals(earliestMs, dwd.firstTimeMs());
        assertEquals(lastWriteMs, dwd.lastTimeMs());
        assertEquals(2, dwd.rounds(), "silver 留存两种 updated_at → 写入次数 2");
        // 延迟按最早留存写入算，不能再把等待时间算成一整天；分段从 ODS 入湖（到达后 30m）起算
        long firstArrivalMs = arrivedMs(DATE) - 3L * 24 * 60 * 60 * 1000;
        assertEquals(earliestMs - firstArrivalMs, day.latency().arriveToDwdMs());
        assertEquals(earliestMs - (arrivedMs(DATE) + 30 * 60 * 1000L), day.latency().odsToDwdMs());
        // ADS 只有 overwrite 后的 max(updated_at)，仍是 LAST_WRITE
        assertEquals("LAST_WRITE", day.cells().get(3).lastWriteBasis());
    }

    @Test
    void dwdKeepsEarliestRetainedWriteWhenProgressExists() {
        // 12-15 现场：silver 里 12-15 的行 12-14 就写过（旧行保留当时 updated_at），
        // 12-15 修复后首次完成记账 11:15。首末列与写入次数（distinct updated_at=2）要一致：
        // 首 = 留存最早写入（早于首次完成），近 = 最近写入。写入记录必须能解释这个 ×2：
        // 一条「最早留存写入」+ 一条「首次完成」，不能只给一条却写着写入 2 次。
        FakeQueries queryFake = completeDayQueries();
        long earliestMs = arrivedMs(DATE) - 24 * 60 * 60 * 1000L;
        long doneMs = arrivedMs(DATE) + 20 * 60 * 1000L;
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(doneMs), String.valueOf(earliestMs), "2"))));
        queryFake.respond(8, result(List.of(Arrays.asList(DAY, "DWD", "true",
                String.valueOf(doneMs), "run-dwd-first"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        CellView dwd = day.cells().get(2);
        assertEquals("FIRST_DONE", dwd.lastWriteBasis());
        assertEquals(doneMs, dwd.lastUpdatedMs());
        assertEquals(earliestMs, dwd.firstTimeMs());
        assertEquals(doneMs, dwd.lastTimeMs());
        assertEquals(2, dwd.rounds());
        assertEquals(doneMs, day.completion().doneMs(), "完成时间仍是首次完成记账，不被旧行拉早");

        FakeQueries dayFake = completeDayQueries();
        dayFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(doneMs), String.valueOf(earliestMs), "2"))));
        dayFake.respond(8, result(List.of(Arrays.asList(DAY, "DWD", "true",
                String.valueOf(doneMs), "run-dwd-first"))));
        PipelineDayView view = service(dayFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        List<PipelineDayView.PipelineLayerWriteView> dwdWrites = view.layerWrites().stream()
                .filter(write -> "DWD".equals(write.layer()))
                .toList();
        assertEquals(2, dwdWrites.size(), "写入 ×2 次就要能列出两条：最早留存写入 + 首次完成");
        assertEquals("EARLIEST_WRITE", dwdWrites.get(0).basis());
        assertEquals(earliestMs, dwdWrites.get(0).atMs());
        assertEquals("FIRST_DONE", dwdWrites.get(1).basis());
        assertEquals(doneMs, dwdWrites.get(1).atMs());
        assertEquals("run-dwd-first", dwdWrites.get(1).runId(), "首次完成要带得出它的 run_id");
    }

    @Test
    void dwdSingleWriteStillReportsEarliestRetainedWrite() {
        // min == max：这一天只有一种 updated_at，也照实标最早留存写入（可能只写过一次），
        // 不再落回「最近写入」；ADS 覆盖写仍只能看最近写入
        FakeQueries queryFake = completeDayQueries();
        long onlyMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(onlyMs), String.valueOf(onlyMs)))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals("EARLIEST_WRITE", day.cells().get(2).lastWriteBasis());
        assertEquals(onlyMs, day.cells().get(2).firstTimeMs());
        assertEquals(onlyMs, day.cells().get(2).lastTimeMs());
    }

    @Test
    void singleDayListsInferredDwdFirstWriteWithLastWrite() {
        FakeQueries queryFake = completeDayQueries();
        long lastWriteMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        long earliestMs = lastWriteMs - 3 * 60 * 60 * 1000L;
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(lastWriteMs), String.valueOf(earliestMs)))));

        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        List<PipelineDayView.PipelineLayerWriteView> dwdWrites = view.layerWrites().stream()
                .filter(write -> "DWD".equals(write.layer()))
                .toList();
        assertEquals(2, dwdWrites.size(), "DWD 这天改了两次：最早留存写入 + 最近写入");
        assertEquals("EARLIEST_WRITE", dwdWrites.get(0).basis());
        assertEquals(earliestMs, dwdWrites.get(0).atMs());
        assertNull(dwdWrites.get(0).runId(), "推断值不能编一个 run");
        assertEquals("LAST_WRITE", dwdWrites.get(1).basis());
        assertEquals(lastWriteMs, dwdWrites.get(1).atMs());
    }

    @Test
    void singleDayListsFirstDoneWithItsRunId() {
        FakeQueries queryFake = completeDayQueries();
        long doneMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000;
        // 与 silver 的 max(updated_at) 同一时刻：首次与最近重合，不应重复列两条
        queryFake.respond(8, result(List.of(Arrays.asList(DAY, "DWD", "true",
                String.valueOf(doneMs), "run-dwd-first"))));

        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertEquals(2, view.layerWrites().size(), "DWD 一条首次完成，ADS 一条最近写入");
        PipelineDayView.PipelineLayerWriteView write = view.layerWrites().getFirst();
        assertEquals("DWD", write.layer());
        assertEquals("FIRST_DONE", write.basis());
        assertEquals(doneMs, write.atMs());
        assertEquals("run-dwd-first", write.runId(), "首次完成要能点回那次运行");
    }

    /**
     * 账本里的每次真实重写都要能点回自己的 run：首次完成与重写是两条事件，
     * 不是格子上的一个口径（这正是 12-16 写入记录全部 runId=null 的修复）。
     */
    @Test
    void singleDayListsLedgerRewritesWithTheirRunIds() {
        FakeQueries queryFake = completeDayQueries();
        long firstDoneMs = arrivedMs(DATE) + 20 * 60 * 1000L;
        long rewriteMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rewriteMs), String.valueOf(firstDoneMs), "2"))));
        List<List<String>> events = List.of(
                Arrays.asList(DAY, "DWD", "true", String.valueOf(firstDoneMs), "run-first"),
                Arrays.asList(DAY, "DWD", "false", String.valueOf(rewriteMs), "run-rewrite"));
        queryFake.respond(8, result(events));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals("FIRST_DONE", day.cells().get(2).lastWriteBasis());
        assertEquals(firstDoneMs, day.cells().get(2).lastUpdatedMs());
        assertEquals(2, day.cells().get(2).rounds(), "账本两次写入都算得上，首次完成与重写各一条");

        FakeQueries detailFake = completeDayQueries();
        detailFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rewriteMs), String.valueOf(firstDoneMs), "2"))));
        detailFake.respond(8, result(events));
        PipelineDayView view = service(detailFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        List<PipelineDayView.PipelineLayerWriteView> dwdWrites = view.layerWrites().stream()
                .filter(write -> "DWD".equals(write.layer()))
                .toList();
        assertEquals(2, dwdWrites.size(), "首次完成 + 重写各一条，且都带 run_id: " + dwdWrites);
        assertEquals("FIRST_DONE", dwdWrites.get(0).basis());
        assertEquals("run-first", dwdWrites.get(0).runId());
        assertEquals("REWRITE", dwdWrites.get(1).basis());
        assertEquals("run-rewrite", dwdWrites.get(1).runId());
        assertEquals(rewriteMs, dwdWrites.get(1).atMs());
    }

    /**
     * 历史日只有重写事件（账本启用前就已存在，如 2026-12-16）：重写照常关联到 run，
     * 但不冒充首次完成；格子口径仍退回 EARLIEST_WRITE 推断。
     */
    @Test
    void ledgerRewriteOnLegacyDayLinksRunWithoutFakingFirstDone() {
        FakeQueries queryFake = completeDayQueries();
        long earliestMs = arrivedMs(DATE) - 24 * 60 * 60 * 1000L;
        long rewriteMs = arrivedMs(DATE) + 4 * 60 * 60 * 1000L;
        List<List<String>> events = List.of(
                Arrays.asList(DAY, "DWD", "false", String.valueOf(rewriteMs), "run-legacy-rewrite"));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rewriteMs), String.valueOf(earliestMs), "2"))));
        queryFake.respond(8, result(events));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        CellView dwd = day.cells().get(2);
        assertEquals("EARLIEST_WRITE", dwd.lastWriteBasis(), "没有 first_done 事件就不能冒充首次完成");
        assertEquals(earliestMs, dwd.lastUpdatedMs());
        assertEquals(earliestMs, dwd.firstTimeMs());
        assertEquals(rewriteMs, dwd.lastTimeMs());
        assertEquals(2, dwd.rounds());

        FakeQueries detailFake = completeDayQueries();
        detailFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(rewriteMs), String.valueOf(earliestMs), "2"))));
        detailFake.respond(8, result(events));
        PipelineDayView view = service(detailFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        List<PipelineDayView.PipelineLayerWriteView> dwdWrites = view.layerWrites().stream()
                .filter(write -> "DWD".equals(write.layer()))
                .toList();
        assertEquals(2, dwdWrites.size(), "推断的最早留存写入 + 账本里的重写: " + dwdWrites);
        assertEquals("EARLIEST_WRITE", dwdWrites.get(0).basis());
        assertNull(dwdWrites.get(0).runId());
        assertEquals("REWRITE", dwdWrites.get(1).basis());
        assertEquals("run-legacy-rewrite", dwdWrites.get(1).runId(), "历史日被重写也要关联到真实任务");
    }

    @Test
    void nextActionDoesNotHandOutBackfillCommandWhenALayerIsUnknown() {
        // ADS 查询失败 → 该层 UNKNOWN；这时「最靠后的非 OK 层」是未知而不是缺口，
        // 给回填命令等于让运维按猜测动手，只应让他先分清「读不到」和「真缺」
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(5);
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertFalse(view.nextAction().contains("bin/dev-batch.sh"), view.nextAction());
        assertTrue(view.nextAction().contains("读不到"), view.nextAction());
    }

    @Test
    void nextActionSuggestsIngestWhenLandingReadyButOdsStillMissing() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "24", "99462",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(NOW.toEpochMilli()), "scan",
                String.valueOf(arrivedMs(DATE)), "1"))));
        queryFake.respond(2, result(List.of())); // ODS 入湖账 0 行：还没 ingest
        queryFake.respond(3, result(List.of())); // 对账也无业务日行
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertTrue(view.nextAction().contains("--job ingest --backfill"), view.nextAction());
        assertFalse(view.nextAction().contains("--job transform"),
                "落地 ready 但 ODS 未入湖时不能建议 transform（silver 没有源数据）");
    }

    @Test
    void nextActionProvidesCopyableBackfillCommandForDataGap() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1", "1", "1", "0", "0", "1"))));
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertTrue(view.nextAction().contains("bin/dev-batch.sh --job"), view.nextAction());
        assertTrue(view.nextAction().contains("--backfill --logical-date " + DAY), view.nextAction());
        // 不带 --backfill-key 的命令在 CLI 上会被 RunIds.resolveBackfill 直接拒绝，复制即失败。
        // 该场景 LANDING 就绪、下游有缺口 → 走 transform 回填。
        assertTrue(view.nextAction().contains("--backfill-key transform-" + DAY), view.nextAction());
    }

    @Test
    void reconcileIsNullInsteadOfZeroObjectWhenThereIsNothingToReconcile() {
        // 对账口径缺失时不能给一个全 0 对象：页面上「残差 0」读起来就是「已经对平」，
        // 而实际是一个字都没读到（§3 原则 3）。null 才是「没有对账数据」。
        FakeQueries noRows = completeDayQueries();
        noRows.respond(3, result(List.of()));
        DayView dayWithoutRows = service(noRows, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertNull(dayWithoutRows.reconcile(), "该日对账窗口内无事件 → 不给对账数字");
        assertEquals(PipelineStatus.OK, dayWithoutRows.cells().getLast().status(),
                "gold 有行时 ADS 仍按行数判，不因为对账缺口径就降级");

        FakeQueries failed = completeDayQueries();
        failed.failedQueries = Set.of(3);
        DayView dayWithFailedQuery = service(failed, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertNull(dayWithFailedQuery.reconcile(), "对账查询失败 → 读不到不等于对平");
    }

    @Test
    void singleDayCarriesOwnReconcileAndWarnsWhenOwnQueryFails() {
        FakeQueries queryFake = completeDayQueries();
        queryFake.failedQueries = Set.of(11); // 抽屉自有查询：bronzeBatches
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");

        assertNotNull(view.reconcile(), "抽屉必须带回按 [D, D+9) 窗口（7 天看穿 + 2 天缓冲）算好的对账，不能只靠主表行");
        assertEquals(1170L, view.reconcile().expected());
        assertFalse(view.future());
        assertFalse(view.overdue());
        assertTrue(view.bronzeBatches().isEmpty());
        assertTrue(view.warnings().stream()
                .anyMatch(warning -> "ODS".equals(warning.layer()) && "QUERY_FAILED".equals(warning.code())),
                "自有查询失败要进 warnings，不能静默成「该日没有 bronze 行」");
    }

    @Test
    void nextActionDoesNotClaimReconciledWhenTheDayHasNoReconcileRows() {
        // 抽屉里写「这一天没有对账数据」时，这句结论不能同时说「对账无残差」
        FakeQueries queryFake = completeDayQueries();
        queryFake.respond(3, result(List.of()));
        PipelineDayView view = service(queryFake, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertFalse(view.nextAction().contains("对账无残差"), view.nextAction());
        assertTrue(view.nextAction().contains("没有可用的跨层对账"), view.nextAction());
    }

    @Test
    void dwdAndAdsCellsCarryTheirOwnWriteBasis() {
        // 每一层的时间列都要自己带口径：有记账取首次完成，没有才退回 max(updated_at)。
        // 同一个数字在两种口径下是两个承诺，页面不能只拿到「12-14 10:38」这种裸时刻。
        FakeQueries withProgress = completeDayQueries();
        withProgress.respond(8, result(List.of(
                Arrays.asList(DAY, "DWD", "true", "1700000000000", "run-dwd"),
                Arrays.asList(DAY, "ADS", "true", "1700001000000", "run-ads"))));
        DayView withFirstDone = service(withProgress, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(1_700_000_000_000L, withFirstDone.cells().get(2).lastUpdatedMs());
        assertEquals("FIRST_DONE", withFirstDone.cells().get(2).lastWriteBasis());
        assertEquals(1_700_001_000_000L, withFirstDone.cells().get(3).lastUpdatedMs());
        assertEquals("FIRST_DONE", withFirstDone.cells().get(3).lastWriteBasis());

        DayView withoutProgress = service(completeDayQueries(), new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();
        assertEquals(arrivedMs(DATE) + 4 * 60 * 60 * 1000L, withoutProgress.cells().get(2).lastUpdatedMs());
        assertEquals("EARLIEST_WRITE", withoutProgress.cells().get(2).lastWriteBasis());
        assertEquals("LAST_WRITE", withoutProgress.cells().get(3).lastWriteBasis());
    }

    @Test
    void concurrentSameKeySingleFlightRunsOnlyOneSetOfNineQueries() throws Exception {
        FakeQueries queryFake = emptyQueries();
        queryFake.delayMs = 50;
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);
        int callers = 4;
        var executor = java.util.concurrent.Executors.newFixedThreadPool(callers);
        try {
            List<java.util.concurrent.CompletableFuture<PipelineCalendarView>> calls = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                calls.add(java.util.concurrent.CompletableFuture.supplyAsync(
                        () -> service.calendar(DATE, DATE, "orders", "BIZ_DATE"), executor));
            }
            for (java.util.concurrent.CompletableFuture<PipelineCalendarView> call : calls) {
                call.get();
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(9, queryFake.queryCount);
    }

    @Test
    void invalidRangeAndViewAndSpanAreRejectedWithoutTruncation() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);
        assertThrows(ApiException.class, () -> service.calendar(LocalDate.parse("2026-12-11"), LocalDate.parse("2026-12-10"), null, null));
        // 日期格式校验已前移到请求绑定层（ApiDates）：service 只收 LocalDate，
        // "2026-02-30" / "not-a-date" 这类字符串到不了这里，由 ApiDatesTest 覆盖。
        assertThrows(ApiException.class, () -> service.calendar(LocalDate.parse("2026-12-10"), LocalDate.parse("2026-12-10"), null, "BAD"));
        ApiException tooLong = assertThrows(ApiException.class,
                () -> service.calendar(LocalDate.parse("2026-01-01"), LocalDate.parse("2026-12-11"), null, null));
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, tooLong.code());
    }

    @Test
    void spanBoundaryAccepts92DaysAndRejects93Days() {
        PipelineCalendarService service = service(emptyQueries(), new LakeProperties(), NOW, 0, 0);
        LocalDate to = LocalDate.parse("2026-12-10");
        // 首尾都计：from = to-91 共 92 天通过
        PipelineCalendarView maxSpan = service.calendar(to.minusDays(91), to, "orders", null);
        assertEquals(92, maxSpan.days().size());
        // 再多一天（from = to-92 共 93 天）判 400，不截断
        ApiException tooLong = assertThrows(ApiException.class,
                () -> service.calendar(to.minusDays(92), to, "orders", null));
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, tooLong.code());
        assertTrue(tooLong.getMessage().contains("92"), tooLong.getMessage());
    }

    @Test
    void queryParametersBindDatesAndReconciliationScansLookaheadDays() {
        FakeQueries queryFake = emptyQueries();
        service(queryFake, new LakeProperties(), NOW, 0, 0).calendar(DATE, DATE, "orders", null);
        Object[] reconcileParams = queryFake.params.get(3);
        assertEquals("orders", queryFake.params.getFirst()[0]);
        assertEquals(java.sql.Date.valueOf(DATE), queryFake.params.getFirst()[1]);
        // 事件窗口必须是「无时区的 UTC 墙钟」：java.sql.Timestamp 是时刻，Trino JDBC 在 setObject 里
        // 会按 JVM 默认时区把它转成字面量（+08:00 机器上 12-11T00:00Z → TIMESTAMP '12-11 08:00:00'），
        // 整个对账窗口平移 8 小时，抽屉每天的 bizRows/expected 集体偏小。这条断言就是防它回退。
        assertEquals(LocalDateTime.of(DATE, LocalTime.MIDNIGHT), reconcileParams[0]);
        // 右端是排他上界，统一看穿 D+7+2（与单日抽屉同一个常量），避免矩阵与抽屉同一天口径不一致
        assertEquals(LocalDateTime.of(DATE.plusDays(9), LocalTime.MIDNIGHT), reconcileParams[1]);
        assertFalse(reconcileParams[0] instanceof java.sql.Timestamp,
                "Timestamp 会按 JVM 默认时区偏移，窗口必须用 LocalDateTime");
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
        // 入湖账不能把 source_dt IS NULL 的未归属历史行一起过滤掉；对账查询带回业务日对应的投递日
        assertTrue(queryFake.sql.get(2).contains("source_dt IS NULL"), queryFake.sql.get(2));
        // 投递日取「当天事件占比最高的那个」而不是 min：真实数据里每一天都有 4–8 条早到事件落在
        // 前一天的投递目录（实测 12-12 的主批在 source_dt=12-12，但 source_dt=12-11 也有 4 条
        // 事件时间属于 12-12），min 会稳定得到 D-1，页面每天都会标黄。
        // 并列时按 source_dt ASC 取最早投递日，避免 max_by 在并列时结果不确定。
        assertTrue(renderedReconcileSql.contains(
                "row_number() OVER (PARTITION BY dt ORDER BY n DESC, source_dt ASC)"), renderedReconcileSql);
        assertFalse(renderedReconcileSql.contains("max_by("), renderedReconcileSql);
        assertFalse(renderedReconcileSql.contains("min(source_dt)"), renderedReconcileSql);
        // 历史无投递日的行不参与众数统计
        assertTrue(renderedReconcileSql.contains("source_dt IS NOT NULL"), renderedReconcileSql);
        // 时间戳转毫秒必须向下取整：Spark 记账写入的 first_done_ms 是截断微秒后的毫秒，
        // Trino CAST(decimal AS BIGINT) 会四舍五入，.325644 秒会被读成 .326 秒，
        // 与 first_done_ms 差 1ms，于是同一次写入被误判成「首次完成 + 最近写入」两条
        for (String executedSql : queryFake.sql) {
            if (executedSql.contains("to_unixtime")) {
                assertTrue(executedSql.contains("floor(to_unixtime"), executedSql);
            }
        }
        // 首次完成/写入记录改读 append-only 账本 ops.layer_writes（带 run_id），不再读老表
        assertTrue(queryFake.sql.get(8).contains("ops.layer_writes"), queryFake.sql.get(8));
    }

    /**
     * 真实执行对账 SQL：某业务日的订单最新事件全部落在别的日期时，
     * LEFT JOIN 不能因为产生全 NULL 的扩展行就把它算成 {@code late_missing = 1}。
     * 同时验证确实有本日最新事件未进 silver 的日子仍如实报 {@code expected=1 / late_missing=1}。
     */
    @Test
    void reconcileSqlDoesNotCountAllMovedOutDayAsLateMissing() throws Exception {
        FakeQueries queryFake = emptyQueries();
        LocalDate nextDay = DATE.plusDays(1);
        service(queryFake, new LakeProperties(), NOW, 0, 0).calendar(DATE, nextDay, "orders", null);
        String reconcileSql = queryFake.sql.get(3);
        Object[] reconcileParams = queryFake.params.get(3);

        PlatformConfig platformConfig = PlatformConfig.load();
        String catalog = platformConfig.catalogName();
        String schema = platformConfig.database();
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:" + catalog, "sa", "")) {
            try (Statement statement = connection.createStatement()) {
                // 共享内存库 iceberg 可能已被报表测试以 sa 建过，先清空再建，避免用户名/表冲突
                statement.execute("DROP ALL OBJECTS");
                statement.execute("CREATE SCHEMA " + schema);
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".bronze_orders"
                        + " (order_id VARCHAR, event_time TIMESTAMP, ingest_time TIMESTAMP, source_dt DATE)");
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".silver_orders"
                        + " (order_id VARCHAR, dt DATE, updated_at TIMESTAMP)");
                // order-1 在 DATE 有事件，但最新事件落在次日 → DATE 的全部订单都「搬出」了
                statement.execute("INSERT INTO " + catalog + "." + schema + ".bronze_orders VALUES"
                        + " ('order-1', TIMESTAMP '" + DATE + " 10:00:00', TIMESTAMP '" + DATE + " 12:00:00', DATE '" + DATE + "'),"
                        + " ('order-1', TIMESTAMP '" + nextDay + " 09:00:00', TIMESTAMP '" + nextDay + " 10:00:00', DATE '" + nextDay + "')");
            }
            try (PreparedStatement prepared = connection.prepareStatement(reconcileSql)) {
                for (int i = 0; i < reconcileParams.length; i++) {
                    prepared.setObject(i + 1, reconcileParams[i]);
                }
                try (ResultSet resultSet = prepared.executeQuery()) {
                    assertTrue(resultSet.next());
                    assertEquals(Date.valueOf(DATE), resultSet.getDate(1));
                    assertEquals(1L, resultSet.getLong(2), "biz_rows");
                    assertEquals(1L, resultSet.getLong(3), "distinct_orders");
                    assertEquals(0L, resultSet.getLong(4), "全搬出日期的 expected 应为 0，不是虚拟空行的 1");
                    assertEquals(0L, resultSet.getLong(5), "in_silver_same_day");
                    assertEquals(0L, resultSet.getLong(6), "全搬出日期不能伪造 late_missing=1");
                    assertEquals(0L, resultSet.getLong(7), "stale_missing");
                    assertEquals(Date.valueOf(DATE), resultSet.getDate(8));
                    assertTrue(resultSet.next());
                    assertEquals(Date.valueOf(nextDay), resultSet.getDate(1));
                    assertEquals(1L, resultSet.getLong(4), "最新事件在本日的订单仍计入 expected");
                    assertEquals(1L, resultSet.getLong(6), "本日最新事件未进 silver 仍应计入 late_missing");
                    assertFalse(resultSet.next());
                }
            }
        }
    }

    /**
     * 真实执行对账 SQL：跨零点搬行（最新事件搬入本日，但 silver 行还停在相邻日）归为灰色
     * {@code cross_day_move}，不计入红色 {@code stale_missing}；silver 里根本没有的订单仍判红。
     */
    @Test
    void reconcileCrossDayMoveIsNotStaleMissing() throws Exception {
        FakeQueries queryFake = emptyQueries();
        LocalDate nextDay = DATE.plusDays(1);
        service(queryFake, new LakeProperties(), NOW, 0, 0).calendar(DATE, nextDay, "orders", null);
        String reconcileSql = queryFake.sql.get(3);
        Object[] reconcileParams = queryFake.params.get(3);

        PlatformConfig platformConfig = PlatformConfig.load();
        String catalog = platformConfig.catalogName();
        String schema = platformConfig.database();
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:" + catalog, "sa", "")) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP ALL OBJECTS");
                statement.execute("CREATE SCHEMA " + schema);
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".bronze_orders"
                        + " (order_id VARCHAR, event_time TIMESTAMP, ingest_time TIMESTAMP, source_dt DATE)");
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".silver_orders"
                        + " (order_id VARCHAR, dt DATE, updated_at TIMESTAMP)");
                // order-move：DATE 22:00 PAID，跨零点 nextDay 00:00 REFUNDED，最新事件在 nextDay
                // order-ok：nextDay 的普通订单，silver 有本日行（撑起 last_processed）
                // order-lost：nextDay 的真漏单，到得早但 silver 里完全没有
                statement.execute("INSERT INTO " + catalog + "." + schema + ".bronze_orders VALUES"
                        + " ('order-move', TIMESTAMP '" + DATE + " 22:00:00', TIMESTAMP '" + DATE + " 12:00:00', DATE '" + DATE + "'),"
                        + " ('order-move', TIMESTAMP '" + nextDay + " 00:00:00', TIMESTAMP '" + DATE + " 13:00:00', DATE '" + DATE + "'),"
                        + " ('order-ok', TIMESTAMP '" + nextDay + " 10:00:00', TIMESTAMP '" + DATE + " 14:00:00', DATE '" + DATE + "'),"
                        + " ('order-lost', TIMESTAMP '" + nextDay + " 11:00:00', TIMESTAMP '" + DATE + " 14:00:00', DATE '" + DATE + "')");
                statement.execute("INSERT INTO " + catalog + "." + schema + ".silver_orders VALUES"
                        + " ('order-move', DATE '" + DATE + "', TIMESTAMP '" + DATE + " 15:00:00'),"
                        + " ('order-ok', DATE '" + nextDay + "', TIMESTAMP '" + DATE + " 16:00:00')");
            }
            try (PreparedStatement prepared = connection.prepareStatement(reconcileSql)) {
                for (int i = 0; i < reconcileParams.length; i++) {
                    prepared.setObject(i + 1, reconcileParams[i]);
                }
                try (ResultSet resultSet = prepared.executeQuery()) {
                    assertTrue(resultSet.next());
                    assertEquals(Date.valueOf(DATE), resultSet.getDate(1));
                    assertEquals(0L, resultSet.getLong(4), "DATE 的订单最新事件都搬到了次日");
                    assertTrue(resultSet.next());
                    assertEquals(Date.valueOf(nextDay), resultSet.getDate(1));
                    assertEquals(3L, resultSet.getLong(4), "expected=3");
                    assertEquals(1L, resultSet.getLong(5), "in_silver_same_day=1 (order-ok)");
                    assertEquals(0L, resultSet.getLong(6), "late_missing=0");
                    assertEquals(1L, resultSet.getLong(7), "只有 silver 里完全不存在的 order-lost 判 stale_missing");
                    assertEquals(1L, resultSet.getLong(9), "跨零点搬行的 order-move 计入 cross_day_move");
                    assertFalse(resultSet.next());
                }
            }
        }
    }

    /**
     * 真实执行对账 SQL：主导投递日计数并列时取最早的 {@code source_dt}，结果确定。
     */
    @Test
    void reconcileSourceDtBreaksTieByEarliestDeliveryDate() throws Exception {
        FakeQueries queryFake = emptyQueries();
        service(queryFake, new LakeProperties(), NOW, 0, 0).calendar(DATE, DATE, "orders", null);
        String reconcileSql = queryFake.sql.get(3);
        Object[] reconcileParams = queryFake.params.get(3);
        LocalDate earlierDelivery = DATE.plusDays(1);
        LocalDate laterDelivery = DATE.plusDays(2);

        PlatformConfig platformConfig = PlatformConfig.load();
        String catalog = platformConfig.catalogName();
        String schema = platformConfig.database();
        // H2 的三段式名字要求第一段等于库名（catalog），不能用 "_tie" 另开一个库
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:" + catalog, "sa", "")) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP ALL OBJECTS");
                statement.execute("CREATE SCHEMA " + schema);
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".bronze_orders"
                        + " (order_id VARCHAR, event_time TIMESTAMP, ingest_time TIMESTAMP, source_dt DATE)");
                statement.execute("CREATE TABLE " + catalog + "." + schema + ".silver_orders"
                        + " (order_id VARCHAR, dt DATE, updated_at TIMESTAMP)");
                // 同一天两个投递日各 1 条：计数并列，必须稳定取较早的投递日
                statement.execute("INSERT INTO " + catalog + "." + schema + ".bronze_orders VALUES"
                        + " ('order-1', TIMESTAMP '" + DATE + " 10:00:00', TIMESTAMP '" + DATE + " 12:00:00', DATE '" + laterDelivery + "'),"
                        + " ('order-2', TIMESTAMP '" + DATE + " 11:00:00', TIMESTAMP '" + DATE + " 12:00:00', DATE '" + earlierDelivery + "')");
            }
            try (PreparedStatement prepared = connection.prepareStatement(reconcileSql)) {
                for (int i = 0; i < reconcileParams.length; i++) {
                    prepared.setObject(i + 1, reconcileParams[i]);
                }
                try (ResultSet resultSet = prepared.executeQuery()) {
                    assertTrue(resultSet.next());
                    assertEquals(Date.valueOf(DATE), resultSet.getDate(1));
                    assertEquals(Date.valueOf(earlierDelivery), resultSet.getDate(8),
                            "并列时取最早的投递日，结果必须确定");
                    assertFalse(resultSet.next());
                }
            }
        }
    }

    /**
     * 首次完成记账存在时，「完成」与「耗时」都用它，而不是 {@code max(updated_at)}。
     * 这正是那个「整列完成时间都相同」的病根：记账才是每个业务日各自的时刻。
     */
    @Test
    void firstDoneProgressWinsOverLastWrite() {
        FakeQueries queryFake = completeDayQueries();
        long arrivedMs = arrivedMs(DATE);
        long dwdFirstDone = arrivedMs + 40 * 60 * 1000L;
        long adsFirstDone = arrivedMs + 50 * 60 * 1000L;
        queryFake.respond(8, result(List.of(
                Arrays.asList(DAY, "DWD", "true", String.valueOf(dwdFirstDone), "run-dwd-first"),
                Arrays.asList(DAY, "ADS", "true", String.valueOf(adsFirstDone), "run-ads-first"))));

        DayView day = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals("ADS", day.completion().layer());
        assertEquals(PipelineCalendarView.CompletionView.FIRST_DONE, day.completion().basis());
        assertEquals(adsFirstDone, day.completion().doneMs());
        assertEquals(2, day.cells().get(3).rounds(),
                "ADS 首次完成 50m 与最近写入 4h15m 不同 → 能看到的写入时刻 2 个");
        // 起点是首次到达（夹具里比最近到达早 3 天），不是最近一次重投的到达时刻
        long firstArrivalOffset = 3L * 24 * 60 * 60 * 1000;
        assertEquals(firstArrivalOffset + 30 * 60 * 1000L, day.latency().arriveToOdsMs());
        assertEquals(firstArrivalOffset + 40 * 60 * 1000L, day.latency().arriveToDwdMs());
        assertEquals(firstArrivalOffset + 50 * 60 * 1000L, day.latency().arriveToAdsMs());
        assertEquals(10 * 60 * 1000L, day.latency().odsToDwdMs());
        assertEquals(10 * 60 * 1000L, day.latency().dwdToAdsMs());
    }

    /** 没有记账（启用记账之前的日子）时退回最近写入，并如实标 LAST_WRITE，不冒充「首次完成」。 */
    @Test
    void missingProgressFallsBackToLastWriteWithExplicitBasis() {
        long arrivedMs = arrivedMs(DATE);
        long adsLastWrite = arrivedMs + 4 * 60 * 60 * 1000L + 15 * 60 * 1000L;

        DayView day = service(completeDayQueries(), new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null).days().getFirst();

        assertEquals(PipelineCalendarView.CompletionView.LAST_WRITE, day.completion().basis());
        assertEquals("ADS", day.completion().layer());
        assertEquals(adsLastWrite, day.completion().doneMs());
    }

    @Test
    void newDataWithoutInventoryRowRemindsUserToRunReadinessScan() {
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "1200", "1",
                String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000),
                String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000), "ingest-1"))));
        PipelineCalendarService service = service(queryFake, new LakeProperties(), NOW, 0, 0);

        PipelineCalendarView view = service.calendar(DATE, DATE, "orders", null);
        DayView day = view.days().getFirst();

        assertEquals(PipelineStatus.UNKNOWN, day.cells().getFirst().status(), "没有 INVENTORY 行仍然是未扫描");
        assertEquals(1, view.scanReminders().size());
        ScanReminderView reminder = view.scanReminders().getFirst();
        assertEquals(DATE, reminder.date());
        assertEquals(ScanReminderView.NOT_SCANNED, reminder.reason());
        assertNull(reminder.checkedAt());
        assertTrue(reminder.evidence().contains("bronze 入湖 1200 行"), reminder.evidence());
        assertTrue(reminder.message().contains("readiness-scan"), reminder.message());

        FakeQueries detailQueries = emptyQueries();
        detailQueries.respond(2, result(List.of(Arrays.asList(DAY, "1200", "1",
                String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000),
                String.valueOf(arrivedMs(DATE) + 30 * 60 * 1000), "ingest-1"))));
        PipelineDayView detail = service(detailQueries, new LakeProperties(), NOW, 0, 0).day(DATE, "orders");
        assertNotNull(detail.scanReminder());
        assertEquals(ScanReminderView.NOT_SCANNED, detail.scanReminder().reason());
        assertTrue(detail.nextAction().contains("readiness-scan"), detail.nextAction());
        assertTrue(detail.nextAction().contains("bin/dev-batch.sh --job readiness-scan"), detail.nextAction());
        assertFalse(detail.nextAction().contains("--backfill"), detail.nextAction());
    }

    @Test
    void newIngestAfterLastScanRemindsUserToRunReadinessScanAgain() {
        long checkedMs = arrivedMs(DATE) + 60 * 60 * 1000L;
        long ingestMs = checkedMs + 60 * 60 * 1000L;
        FakeQueries queryFake = emptyQueries();
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "1024",
                String.valueOf(arrivedMs(DATE)), "SUCCESS_MARKER", String.valueOf(checkedMs), "scan-1"))));
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "1200", "1",
                String.valueOf(ingestMs), String.valueOf(ingestMs), "ingest-1"))));

        PipelineCalendarView view = service(queryFake, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);

        assertEquals(1, view.scanReminders().size());
        ScanReminderView reminder = view.scanReminders().getFirst();
        assertEquals(DATE, reminder.date());
        assertEquals(ScanReminderView.NEW_DATA_AFTER_SCAN, reminder.reason());
        assertEquals(Instant.ofEpochMilli(checkedMs).toString(), reminder.checkedAt());
        assertEquals(ingestMs, reminder.dataMs());
        assertTrue(reminder.message().contains("readiness-scan"), reminder.message());
    }

    @Test
    void scanRemindersDoNotFireWithoutDataOrWhenScanQueryFailed() {
        PipelineCalendarView unscannedWithoutData = service(emptyQueries(), new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        assertTrue(unscannedWithoutData.scanReminders().isEmpty(), "没有任何数据证据时不能催用户跑扫描");

        PipelineCalendarView freshScan = service(completeDayQueries(), new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        assertTrue(freshScan.scanReminders().isEmpty(), "扫描晚于入湖时不提醒");

        FakeQueries landingFailed = completeDayQueries();
        landingFailed.failedQueries = Set.of(0);
        PipelineCalendarView unavailable = service(landingFailed, new LakeProperties(), NOW, 0, 0)
                .calendar(DATE, DATE, "orders", null);
        assertTrue(unavailable.scanReminders().isEmpty(), "库存查询失败是这次没读到，不是没执行扫描");
    }

    private static FakeQueries completeDayQueries() {        FakeQueries queryFake = emptyQueries();
        long checkedMs = NOW.toEpochMilli();
        long arrivedMs = arrivedMs(DATE);
        long processedMs = arrivedMs + 4 * 60 * 60 * 1000;
        queryFake.respond(0, result(List.of(Arrays.asList(DAY, "true", null, "96", "73400320",
                String.valueOf(arrivedMs), "SUCCESS_MARKER", String.valueOf(checkedMs), "scan",
                String.valueOf(arrivedMs - 3L * 24 * 60 * 60 * 1000), "2"))));
        // 入湖账两批：首批比最后一批早两天，首末不能塌成一个时刻
        queryFake.respond(2, result(List.of(Arrays.asList(DAY, "1200", "1",
                String.valueOf(arrivedMs + 30 * 60 * 1000), String.valueOf(arrivedMs + 30 * 60 * 1000),
                "ingest-1"))));
        queryFake.respond(3, result(List.of(Arrays.asList(DAY, "1180", "1170", "1170", "1170", "0", "0", DAY))));
        queryFake.respond(4, result(List.of(Arrays.asList(DAY, "1170", "8", "128000.00",
                String.valueOf(processedMs), String.valueOf(processedMs), "1"))));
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
        private volatile int queryCount;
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

        QueryResult responded(int queryIndex) {
            return responses.get(queryIndex);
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