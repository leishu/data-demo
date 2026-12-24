package com.demo.lake.server.pipeline.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.pipeline.model.PipelineAlertListView;
import com.demo.lake.server.pipeline.model.PipelineAlertView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CellView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DayView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.DqSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RunSignalView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanReminderView;
import com.demo.lake.server.pipeline.model.PipelineLayer;
import com.demo.lake.server.pipeline.store.JdbcPipelineAlertStore;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.scheduler.Schedulers;

import java.net.InetSocketAddress;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** P1 告警：事件化、去重、确认与事实恢复自动消解。 */
class PipelineAlertServiceTest {

    private static final LocalDate DAY = LocalDate.parse("2026-12-10");

    private static JdbcPipelineAlertStore store() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("org.h2.Driver");
        dataSource.setUrl("jdbc:h2:mem:alerts-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUsername("sa");
        dataSource.setPassword("");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        JdbcPipelineAlertStore store = new JdbcPipelineAlertStore(jdbc, tx);
        store.init();
        return store;
    }

    private static PipelineAlertService service(
            JdbcPipelineAlertStore store,
            PipelineCalendarView view) {
        LakeProperties properties = new LakeProperties();
        PlatformConfig platformConfig = PlatformConfig.load();
        PipelineCalendarService calendarService = new PipelineCalendarService(
                null, platformConfig, properties, null) {
            @Override
            public PipelineCalendarView calendarFresh(
                    LocalDate fromRaw,
                    LocalDate toRaw,
                    String sourceRaw,
                    String axisRaw,
                    String viewRaw,
                    List<String> roles) {
                return view;
            }
        };
        return new PipelineAlertService(calendarService, store,
                new PipelineAlertNotificationService(properties), properties, platformConfig,
                Schedulers.immediate());
    }

    private static PipelineAlertService service(
            JdbcPipelineAlertStore store,
            PipelineCalendarView view,
            LakeProperties properties) {
        PlatformConfig platformConfig = PlatformConfig.load();
        PipelineCalendarService calendarService = new PipelineCalendarService(
                null, platformConfig, properties, null) {
            @Override
            public PipelineCalendarView calendarFresh(
                    LocalDate fromRaw,
                    LocalDate toRaw,
                    String sourceRaw,
                    String axisRaw,
                    String viewRaw,
                    List<String> roles) {
                return view;
            }
        };
        return new PipelineAlertService(calendarService, store,
                new PipelineAlertNotificationService(properties), properties, platformConfig,
                Schedulers.immediate());
    }

    private static JdbcPipelineAlertStore storeWithoutTables() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("org.h2.Driver");
        dataSource.setUrl("jdbc:h2:mem:no-alert-table-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUsername("sa");
        dataSource.setPassword("");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        return new JdbcPipelineAlertStore(jdbc, tx);
    }

    private static PipelineCalendarView viewWithIssues() {
        List<CellView> cells = List.of(
                CellView.noData(PipelineLayer.LANDING),
                CellView.noData(PipelineLayer.ODS),
                CellView.noData(PipelineLayer.DWD),
                CellView.noData(PipelineLayer.ADS));
        DayView day = new DayView(DAY, DAY, false, true, true, cells, null,
                new RunSignalView(2, true, "FAILED", 1700000000000L),
                new DqSignalView("ERROR", 12, 1), null, null);
        ScanReminderView reminder = new ScanReminderView(DAY, ScanReminderView.NOT_SCANNED,
                null, null, "bronze 入湖 1200 行", "判断数据是否到达依赖库存扫描，请先执行 readiness-scan 任务");
        return new PipelineCalendarView("orders", DAY, DAY, "2026-12-11T00:00:00Z",
                com.demo.lake.server.pipeline.model.PipelineView.MATRIX, List.of(), null,
                List.of(day), null, List.of(reminder));
    }

    private static PipelineCalendarView cleanView() {
        List<CellView> cells = List.of(
                CellView.noData(PipelineLayer.LANDING),
                CellView.noData(PipelineLayer.ODS),
                CellView.noData(PipelineLayer.DWD),
                CellView.noData(PipelineLayer.ADS));
        DayView day = new DayView(DAY, DAY, false, false, false, cells, null,
                new RunSignalView(1, false, "SUCCEEDED", 1700000000000L),
                new DqSignalView("PASS", 12, 0), null, null);
        return new PipelineCalendarView("orders", DAY, DAY, "2026-12-11T00:00:00Z",
                com.demo.lake.server.pipeline.model.PipelineView.MATRIX, List.of(), null,
                List.of(day), null, List.of());
    }

    @Test
    void 评估生成告警事件并去重且可确认() {
        JdbcPipelineAlertStore store = store();
        PipelineAlertService service = service(store, viewWithIssues());

        PipelineAlertService.EvaluateOutcome first = service.evaluate();
        assertEquals(4, first.created(), "应到未到/作业失败/质量失败/未扫描提醒各一条");
        assertEquals(0, first.updated());

        PipelineAlertListView list = service.list(DAY, DAY, "orders", null, 20);
        assertEquals(4, list.counts().total());
        assertEquals(4, list.counts().open());
        assertEquals(3, list.counts().critical());
        PipelineAlertView openAlert = list.alerts().stream()
                .filter(alert -> PipelineAlertView.STATUS_OPEN.equals(alert.status()))
                .findFirst().orElseThrow();
        assertEquals("data-ops", openAlert.owner());
        assertNotNull(openAlert.fingerprint());
        assertEquals("LOGGED", openAlert.notifyStatus());

        PipelineAlertView acked = service.ack(openAlert.id(), "alice");
        assertEquals(PipelineAlertView.STATUS_ACKED, acked.status());
        assertEquals("alice", acked.ackedBy());
        assertNotNull(acked.ackedMs());
        // 再次确认幂等
        assertEquals(PipelineAlertView.STATUS_ACKED, service.ack(openAlert.id(), "bob").status());

        PipelineAlertService.EvaluateOutcome second = service.evaluate();
        assertEquals(0, second.created());
        assertEquals(4, second.updated());
    }

    @Test
    void 事实恢复后告警自动消解且新出现重新开事件() {
        JdbcPipelineAlertStore store = store();
        PipelineAlertService service = service(store, viewWithIssues());
        service.evaluate();
        PipelineAlertView firstOpen = service.list(DAY, DAY, "orders", "OPEN", 10)
                .alerts().getFirst();
        service.ack(firstOpen.id(), "alice");

        PipelineAlertService cleanService = service(store, cleanView());
        PipelineAlertService.EvaluateOutcome resolved = cleanService.evaluate();
        assertEquals(4, resolved.resolved());
        assertEquals(4, cleanService.list(DAY, DAY, "orders", "RESOLVED", 10).counts().resolved());

        // 条件重新出现：新开一条事件，不复用已消解记录
        PipelineAlertService issueService = service(store, viewWithIssues());
        PipelineAlertService.EvaluateOutcome again = issueService.evaluate();
        assertEquals(4, again.created());
        assertEquals(4, issueService.list(DAY, DAY, "orders", "OPEN", 10).counts().open());
    }

    @Test
    void 责任人可按告警类型路由() {
        JdbcPipelineAlertStore store = store();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().getAlertOwners().put("JOB_FAILED", "batch-oncall");
        properties.getPipeline().getAlertOwners().put("default", "data-ops");
        PlatformConfig platformConfig = PlatformConfig.load();
        PipelineCalendarService calendarService = new PipelineCalendarService(
                null, platformConfig, properties, null) {
            @Override
            public PipelineCalendarView calendarFresh(
                    LocalDate fromRaw,
                    LocalDate toRaw,
                    String sourceRaw,
                    String axisRaw,
                    String viewRaw,
                    List<String> roles) {
                return viewWithIssues();
            }
        };
        PipelineAlertService service = new PipelineAlertService(calendarService, store,
                new PipelineAlertNotificationService(properties), properties, platformConfig,
                Schedulers.immediate());
        service.evaluate();
        List<PipelineAlertView> alerts = service.list(DAY, DAY, "orders", null, 20).alerts();
        String jobFailedOwner = alerts.stream()
                .filter(alert -> PipelineAlertView.TYPE_JOB_FAILED.equals(alert.type()))
                .findFirst().orElseThrow().owner();
        String overdueOwner = alerts.stream()
                .filter(alert -> PipelineAlertView.TYPE_OVERDUE.equals(alert.type()))
                .findFirst().orElseThrow().owner();
        assertEquals("batch-oncall", jobFailedOwner);
        assertEquals("data-ops", overdueOwner);
        assertTrue(alerts.stream().anyMatch(alert -> alert.owner() != null));
    }

    @Test
    void 评估周期零或负数按三百秒兜底正数下限三十秒() {
        assertEquals(300, PipelineAlertService.effectiveEvaluationSeconds(0));
        assertEquals(300, PipelineAlertService.effectiveEvaluationSeconds(-10));
        assertEquals(30, PipelineAlertService.effectiveEvaluationSeconds(5));
        assertEquals(120, PipelineAlertService.effectiveEvaluationSeconds(120));
    }

    @Test
    void 告警webhook成功与失败都记录通知状态() throws Exception {
        AtomicInteger statusCode = new AtomicInteger(200);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            exchange.sendResponseHeaders(statusCode.get(), -1);
            exchange.close();
        });
        server.start();
        try {
            JdbcPipelineAlertStore store = store();
            LakeProperties properties = new LakeProperties();
            properties.getPipeline().setAlertWebhookUrl(
                    "http://127.0.0.1:" + server.getAddress().getPort() + "/hook");
            PipelineAlertService service = service(store, viewWithIssues(), properties);
            service.evaluate();
            List<PipelineAlertView> sent = service.list(DAY, DAY, "orders", null, 20).alerts();
            assertEquals(4, sent.stream().filter(alert -> "SENT".equals(alert.notifyStatus())).count());

            statusCode.set(500);
            JdbcPipelineAlertStore failStore = store();
            PipelineAlertService failService = service(failStore, viewWithIssues(), properties);
            failService.evaluate();
            List<PipelineAlertView> failed = failService.list(DAY, DAY, "orders", null, 20).alerts();
            assertEquals(4, failed.stream().filter(alert -> "FAILED".equals(alert.notifyStatus())).count());
            assertTrue(failed.stream().allMatch(alert -> alert.notifyError() != null
                    && alert.notifyError().contains("500")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 告警存储不可用时评估与历史查询降级为warning() {
        JdbcPipelineAlertStore brokenStore = storeWithoutTables();
        PipelineAlertService service = service(brokenStore, viewWithIssues());
        PipelineAlertService.EvaluateOutcome outcome = service.evaluate();
        assertEquals(0, outcome.created());
        assertTrue(outcome.warnings().stream().anyMatch(warning -> warning.contains("告警存储不可用")));
        PipelineAlertListView list = service.list(DAY, DAY, "orders", null, 20);
        assertTrue(list.alerts().isEmpty());
        assertTrue(list.warnings().stream().anyMatch(warning -> warning.contains("最近一次后台评估失败")
                || warning.contains("告警存储不可用")));
    }

    @Test
    void 确认不存在的告警返回404错误码() {
        PipelineAlertService service = service(store(), viewWithIssues());
        ApiException missing = assertThrows(ApiException.class, () -> service.ack("missing-id", "alice"));
        assertEquals(ErrorCode.BATCH_RUN_NOT_FOUND, missing.code());
    }

    @Test
    void 窗口外历史告警不会被当前窗口评估误消解() {
        JdbcPipelineAlertStore store = store();
        PipelineAlertService service = service(store, viewWithIssues());
        service.evaluate();
        // 把一条告警挪到评估窗口之外
        PipelineAlertView open = service.list(DAY, DAY, "orders", "OPEN", 10).alerts().getFirst();
        LocalDate oldDate = DAY.minusDays(30);
        // store 实例内部 jdbc 未暴露，这里用反射拿到 JdbcTemplate 把告警挪到评估窗口外。
        try {
            var field = JdbcPipelineAlertStore.class.getDeclaredField("jdbc");
            field.setAccessible(true);
            JdbcTemplate jdbc = (JdbcTemplate) field.get(store);
            jdbc.update("UPDATE lake_batch.pipeline_alerts SET logical_date=? WHERE alert_id=?",
                    java.sql.Date.valueOf(oldDate), open.id());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
        PipelineAlertService cleanService = service(store, cleanView());
        cleanService.evaluate();
        List<PipelineAlertView> oldWindow = cleanService.list(oldDate, oldDate, "orders", null, 10).alerts();
        assertEquals(1, oldWindow.size());
        assertEquals(PipelineAlertView.STATUS_OPEN, oldWindow.getFirst().status());
    }

    @Test
    void 部分监控查询warning时跳过归并不消解已有活跃告警() {
        JdbcPipelineAlertStore store = store();
        PipelineAlertService issueService = service(store, viewWithIssues());
        issueService.evaluate();
        assertEquals(4, issueService.list(DAY, DAY, "orders", "OPEN", 20).alerts().size());

        PipelineCalendarView degraded = new PipelineCalendarView("orders", DAY, DAY,
                "2026-12-11T00:00:00Z", com.demo.lake.server.pipeline.model.PipelineView.MATRIX,
                List.of(new com.demo.lake.server.pipeline.model.PipelineCalendarView.WarningView(
                        "RUN", "QUERY_FAILED", "运行记录查询失败")),
                null, cleanView().days(), null, List.of());
        PipelineAlertService degradedService = service(store, degraded);
        PipelineAlertService.EvaluateOutcome outcome = degradedService.evaluate();
        assertEquals(0, outcome.resolved());
        assertTrue(outcome.warnings().stream().anyMatch(warning -> warning.contains("跳过告警归并")));
        assertEquals(4, degradedService.list(DAY, DAY, "orders", "OPEN", 20).alerts().size());
    }

    @Test
    void 后台评估失败后list仍提示最近一次后台评估失败() {
        JdbcPipelineAlertStore brokenStore = storeWithoutTables();
        PipelineAlertService service = service(brokenStore, viewWithIssues());
        service.evaluateQuietly();
        PipelineAlertListView list = service.list(DAY, DAY, "orders", null, 20);
        assertTrue(list.warnings().stream().anyMatch(warning -> warning.contains("最近一次后台评估失败")),
                list.warnings().toString());
    }

    @Test
    void 告警关闭时手动评估不落事件也不通知() {
        JdbcPipelineAlertStore store = store();
        LakeProperties properties = new LakeProperties();
        properties.getPipeline().setAlertEnabled(false);
        PipelineAlertService service = service(store, viewWithIssues(), properties);
        PipelineAlertService.EvaluateOutcome outcome = service.evaluate();
        assertEquals(0, outcome.created());
        assertTrue(outcome.warnings().stream().anyMatch(warning -> warning.contains("告警评估已关闭")));
        PipelineAlertListView list = service.list(DAY, DAY, "orders", null, 20);
        assertEquals(0, list.counts().total());
        assertTrue(list.warnings().stream().noneMatch(warning -> warning.contains("后台评估失败")),
                list.warnings().toString());
    }
}
