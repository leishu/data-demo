package com.demo.lake.server.report.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.ReportSqlEntry;
import com.demo.lake.server.query.service.InvalidReportRangeException;
import com.demo.lake.server.query.service.QueryFailedException;
import com.demo.lake.server.query.service.QueryQuotaExceededException;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.query.service.ReportQueryExecutor;
import com.demo.lake.server.query.service.TrinoUnavailableException;
import com.demo.lake.server.report.model.MerchantListView;
import com.demo.lake.server.report.model.ReportMetadata;
import com.demo.lake.server.report.model.ReportOptionSearchRequest;
import com.demo.lake.server.report.model.ReportOverviewRequest;
import com.demo.lake.server.report.model.ReportOverviewView;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.sql.Date;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReportServiceTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-22T03:00:00Z"), ZoneOffset.UTC);

    private static final class FakeExecutor extends ReportQueryExecutor {
        Supplier<Mono<ReportMetadata>> metadataHandler = () -> Mono.just(new ReportMetadata(null, null));
        BiFunction<List<ReportSqlEntry>, AtomicInteger, Mono<List<QueryResult>>> sequentialHandler =
                (statements, executedCounter) -> {
                    executedCounter.addAndGet(statements.size());
                    return Mono.just(List.of(emptyResult(), emptyResult(), emptyResult()));
                };
        BiFunction<String, List<Object>, Mono<QueryResult>> optionHandler =
                (sql, params) -> Mono.just(emptyResult());
        int metadataCalls;
        final List<List<ReportSqlEntry>> sequentialCalls = new ArrayList<>();
        final List<List<Object>> optionParams = new ArrayList<>();

        FakeExecutor() {
            super(null, new LakeProperties(), Schedulers.immediate());
        }

        @Override
        public Mono<ReportMetadata> loadMetadata() {
            metadataCalls++;
            return metadataHandler.get();
        }

        @Override
        public Mono<List<QueryResult>> executeSequential(
                String client,
                List<ReportSqlEntry> statements,
                AtomicInteger executedSqlCount) {
            sequentialCalls.add(statements);
            return sequentialHandler.apply(statements, executedSqlCount);
        }

        @Override
        public Mono<QueryResult> executeReportOption(
                String sql,
                Integer maxRows,
                Object... params) {
            optionParams.add(List.of(params));
            return optionHandler.apply(sql, List.of(params));
        }
    }

    private static final class RecordingTextStore extends AuditTextStore {
        final List<String> savedSql = new ArrayList<>();

        RecordingTextStore() {
            super(new LakeProperties(), null, new SimpleMeterRegistry());
        }

        @Override
        public void save(
                String eventId,
                String actor,
                String clientIp,
                String sql) {
            savedSql.add(sql);
        }
    }

    private static QueryResult emptyResult() {
        return new QueryResult(List.of(), List.of(), 0, false, 0, null);
    }

    private static QueryResult result(
            List<String> columns,
            List<List<String>> rows) {
        List<Column> definitions = columns.stream().map(name -> new Column(name, "varchar")).toList();
        return new QueryResult(definitions, rows, rows.size(), false, 0, null);
    }

    private static ReportService service(
            FakeExecutor executor,
            AuditBuffer buffer,
            RecordingTextStore store,
            AtomicLong clockNanos) {
        return service(executor, new AuditService(buffer), store, clockNanos);
    }

    private static ReportService service(
            FakeExecutor executor,
            AuditService auditService,
            RecordingTextStore store,
            AtomicLong clockNanos) {
        return new ReportService(PlatformConfig.load(), new LakeProperties(), executor,
                auditService, store, Schedulers.immediate(), CLOCK, clockNanos::get);
    }

    private static QueryResult kpiOnlyResult(
            String merchantGmv,
            String categoryGmv) {
        return result(
                List.of("cur_merchant_gmv", "cur_category_gmv"),
                List.of(List.of(merchantGmv, categoryGmv)));
    }

    private static List<QueryResult> cannedResults() {
        QueryResult kpi = result(
                List.of("cur_gmv", "cur_net_revenue", "cur_order_cnt", "cur_buyer_visits",
                        "cur_refund_amount", "cur_merchant_gmv", "cur_category_gmv",
                        "prev_gmv", "prev_net_revenue", "prev_order_cnt", "prev_refund_amount"),
                List.of(List.of("1000.00", "900.00", "10", "8", "50.00", "1000.00", "1000.00",
                        "800.00", "750.00", "8", "40.00")));
        List<List<String>> dailyRows = new ArrayList<>();
        dailyRows.add(List.of("2026-12-15", "300.00", "270.00", "3", "2", "15.00"));
        dailyRows.add(List.of("2026-12-21", "700.00", "630.00", "7", "6", "35.00"));
        QueryResult daily = result(
                List.of("dt", "gmv", "net_revenue", "order_cnt", "buyer_visits", "refund_amount"),
                dailyRows);
        List<List<String>> groupRows = new ArrayList<>();
        for (int i = 1; i <= 11; i++) {
            groupRows.add(List.of("category", "c" + i, (12 - i) + ".00"));
        }
        groupRows.add(List.of("merchant", "m1", "600.00"));
        groupRows.add(List.of("merchant", "m2", "400.00"));
        QueryResult groups = result(List.of("kind", "group_key", "gmv"), groupRows);
        return List.of(kpi, daily, groups);
    }

    @Test
    void 成功聚合输出KPI趋势结构与审计原文() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(statements.size());
            return Mono.just(cannedResults());
        };
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        AtomicLong clockNanos = new AtomicLong(100);
        ReportService service = service(executor, buffer, store, clockNanos);

        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, " M001 ", "   "),
                "viewer", AuditContext.system(), null).block();

        assertNotNull(view);
        assertEquals("2026-12-15", view.from().toString());
        assertEquals("2026-12-21", view.to().toString());
        assertEquals("2026-12-08", view.previousFrom().toString());
        assertEquals(7, view.rangeDays());
        assertEquals("2026-12-21T02:31:00Z", view.dataUpdatedAt());
        assertEquals(0L, view.dataLagDays());
        assertEquals("CNY", view.currency());
        assertEquals("1000.00", view.kpis().gmv().value());
        assertEquals("142.86", view.kpis().gmv().dailyAvg());
        assertEquals("800.00", view.kpis().gmv().previous());
        assertEquals(new BigDecimal("0.2500"), view.kpis().gmv().deltaRatio());
        assertEquals(10L, view.kpis().orders().value());
        assertEquals(8L, view.kpis().orders().buyerVisits());
        assertEquals("1.14", view.kpis().orders().buyerVisitsDailyAvg());
        assertEquals(new BigDecimal("0.0500"), view.kpis().refundRate().value());
        assertEquals(new BigDecimal("0.00"), view.kpis().refundRate().deltaPp());
        assertEquals(7, view.trend().size());
        assertNull(view.trend().get(1).gmv());
        assertEquals("2026-12-21", view.trend().get(6).dt().toString());
        assertEquals(7, view.daily().size());
        assertEquals("2026-12-21", view.daily().getFirst().dt().toString());
        assertEquals(10, view.categories().size());
        assertNotNull(view.categoryOther());
        assertEquals("935.00", view.categoryOther().gmv());
        assertEquals(2, view.topMerchants().size());
        assertEquals(new BigDecimal("0.6000"), view.topMerchants().getFirst().share());

        assertEquals(3, executor.sequentialCalls.getFirst().size());
        List<Object> q1Params = executor.sequentialCalls.getFirst().getFirst().params();
        assertEquals(4, q1Params.size());
        assertEquals(Date.valueOf("2026-12-08"), q1Params.get(0));
        assertEquals(Date.valueOf("2026-12-21"), q1Params.get(1));
        assertEquals("M001", q1Params.get(2));
        assertEquals(Date.valueOf("2026-12-15"), q1Params.get(3));

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("report.query", event.event());
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("3", event.fields().get("executedSqlCount"));
        String expectedFp = AuditService.fingerprint("\n\n7\nM001\n");
        assertEquals(expectedFp, event.fields().get("request_fp"));
        assertEquals(1, store.savedSql.size());
        assertTrue(store.savedSql.getFirst().contains("-- [Q1]"));
        assertEquals(AuditService.fingerprint(store.savedSql.getFirst()), event.fields().get("sql_fp"));
    }

    @Test
    void 表空短路不占配额不发业务SQL但仍写审计() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(null, null));
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());

        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();

        assertNotNull(view);
        assertNull(view.from());
        assertNull(view.to());
        assertTrue(view.trend().isEmpty());
        assertNull(view.kpis().gmv().value());
        assertTrue(executor.sequentialCalls.isEmpty());
        assertEquals(1, buffer.recent(1).size());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertTrue(store.savedSql.isEmpty());

        ReportOverviewView custom = service.overview(
                new ReportOverviewRequest(null,
                        java.time.LocalDate.parse("2026-12-01"),
                        java.time.LocalDate.parse("2026-12-03"), null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(3, custom.trend().size());
        assertEquals(3, custom.daily().size());
        assertNull(custom.trend().getFirst().gmv());
        assertEquals("2026-12-03", custom.daily().getFirst().dt().toString());
    }

    @Test
    void 区间校验失败先写审计且不加载元数据() {
        FakeExecutor executor = new FakeExecutor();
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());

        assertThrows(InvalidReportRangeException.class, () -> service.overview(
                new ReportOverviewRequest(10, null, null, null, null),
                "viewer", AuditContext.system(), null).block());
        assertEquals(0, executor.metadataCalls);
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("REPORT_RANGE_INVALID", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertEquals(AuditService.fingerprint("\n\n10\n\n"), event.fields().get("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertTrue(store.savedSql.isEmpty());

        assertThrows(InvalidReportRangeException.class, () -> service.overview(
                new ReportOverviewRequest(7,
                        java.time.LocalDate.parse("2026-12-01"),
                        java.time.LocalDate.parse("2026-12-02"), null, null),
                "viewer", AuditContext.system(), null).block());
        AuditEvent conflictEvent = buffer.recent(1).getFirst();
        assertEquals("error", conflictEvent.fields().get("outcome"));
        assertEquals("REPORT_RANGE_INVALID", conflictEvent.fields().get("error_code"));
        assertEquals("0", conflictEvent.fields().get("executedSqlCount"));
        assertEquals(AuditService.fingerprint("2026-12-01\n2026-12-02\n7\n\n"),
                conflictEvent.fields().get("request_fp"));
    }

    @Test
    void 元数据失败写错误审计且不进入业务执行() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.error(new TrinoUnavailableException("元数据池打满"));
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());

        assertThrows(TrinoUnavailableException.class, () -> service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());

        assertTrue(executor.sequentialCalls.isEmpty());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUERY_ENGINE_UNAVAILABLE", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertTrue(store.savedSql.isEmpty());
    }

    @Test
    void 业务执行失败按已发起条数记录审计并保存三条原文() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.incrementAndGet();
            return Mono.error(new QueryFailedException("boom", "42000", 1, null));
        };
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());

        assertThrows(QueryFailedException.class, () -> service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("executedSqlCount"));
        assertEquals("QUERY_SQL_FAILED", event.fields().get("error_code"));
        assertEquals(1, store.savedSql.size());
        assertEquals(AuditService.fingerprint(store.savedSql.getFirst()), event.fields().get("sql_fp"));
    }

    @Test
    void 元数据缓存命中不重复加载且失败不缓存() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(null, null));
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(1, executor.metadataCalls);

        FakeExecutor failing = new FakeExecutor();
        AtomicInteger calls = new AtomicInteger();
        failing.metadataHandler = () -> {
            calls.incrementAndGet();
            return Mono.error(new TrinoUnavailableException("down"));
        };
        ReportService failingService = service(failing, new AuditBuffer(), store, new AtomicLong());
        assertThrows(TrinoUnavailableException.class, () -> failingService.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());
        assertThrows(TrinoUnavailableException.class, () -> failingService.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());
        assertEquals(2, calls.get());
    }

    @Test
    void 下拉限流和表空短路都不写reportQuery审计() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.optionHandler = (sql, params) -> Mono.just(result(
                List.of("merchant_id"), List.of(List.of("M001"), List.of("M002"))));
        AuditBuffer buffer = new AuditBuffer();
        ReportService service = service(executor, buffer, new RecordingTextStore(), new AtomicLong());

        MerchantListView first = service.merchants(
                new ReportOptionSearchRequest(" M ", null, null), "viewer").block();
        assertNotNull(first);
        assertTrue(first.items().size() <= 50);
        assertEquals("M001", first.items().getFirst().merchantId());
        assertTrue(buffer.recent(10).isEmpty());

        for (int i = 0; i < 19; i++) {
            service.merchants(new ReportOptionSearchRequest(null, 50, 0), "viewer").block();
        }
        ApiException limited = assertThrows(ApiException.class, () -> service.merchants(
                new ReportOptionSearchRequest(null, 50, 0), "viewer").block());
        assertEquals(ErrorCode.REQUEST_RATE_LIMITED, limited.code());

        FakeExecutor emptyExecutor = new FakeExecutor();
        emptyExecutor.metadataHandler = () -> Mono.just(new ReportMetadata(null, null));
        ReportService emptyService = service(emptyExecutor, new AuditBuffer(), new RecordingTextStore(),
                new AtomicLong());
        MerchantListView empty = emptyService.merchants(
                new ReportOptionSearchRequest(null, null, null), "viewer").block();
        assertTrue(empty.items().isEmpty());
        assertTrue(emptyExecutor.optionParams.isEmpty());
    }

    @Test
    void 元数据单飞合并且发起方取消不影响其他等待者() {
        FakeExecutor executor = new FakeExecutor();
        Sinks.One<ReportMetadata> metadataSink = Sinks.one();
        executor.metadataHandler = () -> metadataSink.asMono();
        AuditBuffer buffer = new AuditBuffer();
        ReportService service = service(executor, buffer, new RecordingTextStore(), new AtomicLong());

        Mono<ReportOverviewView> first = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null);
        Mono<ReportOverviewView> second = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null);
        assertEquals(1, executor.metadataCalls);

        first.subscribe().dispose();
        java.util.concurrent.atomic.AtomicReference<ReportOverviewView> received =
                new java.util.concurrent.atomic.AtomicReference<>();
        second.subscribe(received::set);
        metadataSink.tryEmitValue(new ReportMetadata(null, null));

        assertNotNull(received.get());
        assertNull(received.get().latestDt());
        assertEquals(1, executor.metadataCalls);
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(1, executor.metadataCalls);
    }

    @Test
    void 参数绑定含品类位且恶意值不进入SQL文本() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(statements.size());
            return Mono.just(cannedResults());
        };
        ReportService service = service(executor, new AuditBuffer(), new RecordingTextStore(), new AtomicLong());
        String evilMerchant = " M' OR 1=1 -- ";
        String evilCategory = "x' OR '1'='1";

        service.overview(new ReportOverviewRequest(7, null, null, evilMerchant, evilCategory),
                "viewer", AuditContext.system(), null).block();
        service.overview(new ReportOverviewRequest(7, null, null, "M001", "数码家电"),
                "viewer", AuditContext.system(), null).block();

        List<ReportSqlEntry> evilEntries = executor.sequentialCalls.get(0);
        List<ReportSqlEntry> legalEntries = executor.sequentialCalls.get(1);
        for (int i = 0; i < 3; i++) {
            String evilSql = evilEntries.get(i).sql();
            assertEquals(evilSql, legalEntries.get(i).sql(), "同一筛选结构下合法值与恶意值 SQL 文本必须一致");
            assertFalse(evilSql.contains("OR 1=1"), evilSql);
            assertFalse(evilSql.contains("x' OR"), evilSql);
            assertFalse(evilSql.contains("M' OR"), evilSql);
        }
        List<Object> q1Params = evilEntries.get(0).params();
        assertEquals(5, q1Params.size());
        assertTrue(q1Params.get(0) instanceof Date);
        assertTrue(q1Params.get(1) instanceof Date);
        assertEquals("M' OR 1=1 --", q1Params.get(2));
        assertEquals("x' OR '1'='1", q1Params.get(3));
        assertTrue(q1Params.get(4) instanceof Date);
        for (int index = 1; index <= 2; index++) {
            List<Object> params = evilEntries.get(index).params();
            assertEquals(4, params.size());
            assertTrue(params.get(0) instanceof Date);
            assertTrue(params.get(1) instanceof Date);
            assertEquals("M' OR 1=1 --", params.get(2));
            assertEquals("x' OR '1'='1", params.get(3));
        }
    }

    @Test
    void 品类恰好10个时无其他11个时输出其他对象() {
        FakeExecutor tenExecutor = new FakeExecutor();
        tenExecutor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        tenExecutor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(3);
            List<List<String>> rows = new ArrayList<>();
            for (int i = 1; i <= 10; i++) {
                rows.add(List.of("category", "c" + i, "10.00"));
            }
            return Mono.just(List.of(kpiOnlyResult("100.00", "100.00"), emptyResult(),
                    result(List.of("kind", "group_key", "gmv"), rows)));
        };
        ReportService tenService = service(tenExecutor, new AuditBuffer(), new RecordingTextStore(),
                new AtomicLong());
        ReportOverviewView ten = tenService.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(10, ten.categories().size());
        assertNull(ten.categoryOther());

        FakeExecutor elevenExecutor = new FakeExecutor();
        elevenExecutor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        elevenExecutor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(3);
            List<List<String>> rows = new ArrayList<>();
            for (int i = 1; i <= 11; i++) {
                rows.add(List.of("category", "c" + i, "10.00"));
            }
            return Mono.just(List.of(kpiOnlyResult("120.00", "110.00"), emptyResult(),
                    result(List.of("kind", "group_key", "gmv"), rows)));
        };
        ReportService elevenService = service(elevenExecutor, new AuditBuffer(), new RecordingTextStore(),
                new AtomicLong());
        ReportOverviewView eleven = elevenService.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(10, eleven.categories().size());
        assertNotNull(eleven.categoryOther());
        assertEquals("10.00", eleven.categoryOther().gmv());
    }

    @Test
    void 元数据缓存命中与60秒过期后重新加载() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(statements.size());
            return Mono.just(cannedResults());
        };
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        AtomicLong clockNanos = new AtomicLong();
        ReportService service = service(executor, buffer, store, clockNanos);

        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(1, executor.metadataCalls, "60s 内命中缓存不重复加载元数据");

        clockNanos.addAndGet(60_000_000_000L);
        ReportOverviewView afterExpiry = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(2, executor.metadataCalls, "推进 60s 后缓存过期需重新加载");
        assertEquals("2026-12-21", afterExpiry.latestDt().toString());
    }

    @Test
    void 配额拒绝429仍写error审计且不保存原文() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) ->
                Mono.error(new QueryQuotaExceededException("并发查询已满"));
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());

        assertThrows(QueryQuotaExceededException.class, () -> service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUOTA_EXCEEDED", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertEquals(AuditService.fingerprint("\n\n7\n\n"), event.fields().get("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertTrue(store.savedSql.isEmpty());
    }

    @Test
    void 入队失败时不保存SQL原文且成功审计异常不影响响应() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(statements.size());
            return Mono.just(cannedResults());
        };
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        AuditService rejected = new AuditService(buffer) {
            @Override
            public String recordIfEnqueued(
                    String event,
                    String actor,
                    Map<String, Object> fields,
                    AuditContext context) {
                return null;
            }
        };
        ReportService service = service(executor, rejected, store, new AtomicLong());
        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertNotNull(view);
        assertTrue(store.savedSql.isEmpty(), "事件未入队不应写孤儿原文");

        AuditService throwing = new AuditService(new AuditBuffer()) {
            @Override
            public String recordIfEnqueued(
                    String event,
                    String actor,
                    Map<String, Object> fields,
                    AuditContext context) {
                throw new IllegalStateException("audit boom");
            }
        };
        ReportService resilient = service(executor, throwing, store, new AtomicLong());
        ReportOverviewView stillOk = resilient.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertNotNull(stillOk, "成功审计异常不应把成功请求翻成失败");
        assertTrue(store.savedSql.isEmpty());
    }

    @Test
    void 下拉发起单飞失败时overview复用失败并写审计() {
        FakeExecutor executor = new FakeExecutor();
        Sinks.One<ReportMetadata> metadataSink = Sinks.one();
        executor.metadataHandler = () -> metadataSink.asMono();
        AuditBuffer buffer = new AuditBuffer();
        RecordingTextStore store = new RecordingTextStore();
        ReportService service = service(executor, buffer, store, new AtomicLong());
        java.util.concurrent.atomic.AtomicReference<Throwable> overviewError =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<Throwable> dropdownError =
                new java.util.concurrent.atomic.AtomicReference<>();

        service.merchants(new ReportOptionSearchRequest(null, null, null), "viewer")
                .subscribe(item -> { }, dropdownError::set);
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null)
                .subscribe(item -> { }, overviewError::set);
        assertEquals(1, executor.metadataCalls);
        metadataSink.tryEmitError(new TrinoUnavailableException("元数据池打满"));

        assertTrue(overviewError.get() instanceof TrinoUnavailableException);
        assertTrue(dropdownError.get() instanceof TrinoUnavailableException);
        assertTrue(executor.optionParams.isEmpty());
        assertEquals(1, buffer.recent(10).size(), "只有 overview 入口写审计，下拉不写");
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUERY_ENGINE_UNAVAILABLE", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertTrue(event.fields().containsKey("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertTrue(store.savedSql.isEmpty());

        executor.metadataHandler = () -> Mono.just(new ReportMetadata(null, null));
        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(2, executor.metadataCalls, "失败不进缓存，下一次请求重新加载");
    }

    @Test
    void 审计耗时使用可注入时钟() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        AtomicLong clockNanos = new AtomicLong(1_000_000L);
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(statements.size());
            clockNanos.addAndGet(1_500_000_000L);
            return Mono.just(cannedResults());
        };
        AuditBuffer buffer = new AuditBuffer();
        ReportService service = service(executor, buffer, new RecordingTextStore(), clockNanos);

        service.overview(new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("1500", event.fields().get("elapsedMs"));
    }

    @Test
    void 展示时区跨UTC日界计算数据滞后() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-20"), null));
        // 北京时间 2026-12-22 00:30（UTC 还是 12-21 16:30）：expectedDt = 12-21，落后 1 天
        Clock beijingMidnight = Clock.fixed(Instant.parse("2026-12-21T16:30:00Z"), ZoneOffset.UTC);
        ReportService service = new ReportService(PlatformConfig.load(), new LakeProperties(), executor,
                new AuditService(new AuditBuffer()), new RecordingTextStore(), Schedulers.immediate(),
                beijingMidnight, new AtomicLong()::get);
        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertEquals(1L, view.dataLagDays());
    }

    @Test
    void 报表契约约束不依赖配额实现且包内入口非public() throws Exception {
        assertTrue(java.util.Arrays.stream(ReportService.class.getDeclaredFields())
                .noneMatch(field -> field.getType().getSimpleName().equals("QueryQuotaService")));
        Method withQuota = QueryService.class.getDeclaredMethod("withQuota", String.class, Supplier.class);
        Method withTimeout = QueryService.class.getDeclaredMethod(
                "executeWithTimeout", String.class, Integer.class, long.class, Object[].class);
        Method meta = QueryService.class.getDeclaredMethod(
                "executeReportMeta", String.class, Integer.class, long.class, Object[].class);
        Method option = QueryService.class.getDeclaredMethod(
                "executeReportOption", String.class, Integer.class, Object[].class);
        for (Method method : List.of(withQuota, withTimeout, meta, option)) {
            assertFalse(Modifier.isPublic(method.getModifiers()), method.getName() + " 不应是 public");
        }
    }

    @Test
    void GMV为0时退款率返回null并展示空值() {
        FakeExecutor executor = new FakeExecutor();
        executor.metadataHandler = () -> Mono.just(new ReportMetadata(
                java.time.LocalDate.parse("2026-12-21"), "2026-12-21T02:31:00Z"));
        executor.sequentialHandler = (statements, counter) -> {
            counter.addAndGet(3);
            QueryResult kpi = result(
                    List.of("cur_gmv", "cur_refund_amount", "prev_gmv", "prev_refund_amount"),
                    List.of(java.util.Arrays.asList("0.00", "10.00", null, null)));
            return Mono.just(List.of(kpi, emptyResult(), emptyResult()));
        };
        ReportService service = service(executor, new AuditBuffer(), new RecordingTextStore(), new AtomicLong());
        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertNotNull(view);
        assertNull(view.kpis().refundRate().value());
        assertNull(view.kpis().refundRate().deltaPp());
        assertEquals("0.00", view.kpis().gmv().value());
    }

    @Test
    void 校验失败时审计抛异常不覆盖原始400业务异常() {
        FakeExecutor executor = new FakeExecutor();
        AuditService throwing = new AuditService(new AuditBuffer()) {
            @Override
            public String recordIfEnqueued(
                    String event,
                    String actor,
                    Map<String, Object> fields,
                    AuditContext context) {
                throw new IllegalStateException("audit boom");
            }
        };
        ReportService service = service(executor, throwing, new RecordingTextStore(), new AtomicLong());
        assertThrows(InvalidReportRangeException.class, () -> service.overview(
                new ReportOverviewRequest(10, null, null, null, null),
                "viewer", AuditContext.system(), null).block());
        assertEquals(0, executor.metadataCalls);
    }
}
