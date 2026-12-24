package com.demo.lake.server.governance.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.pipeline.service.PipelineAlertNotificationService;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.InetSocketAddress;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 质量失败按 owner 路由通知并留审计（未配 webhook 时记 LOGGED，不阻断终态）。 */
class QualityNotificationServiceTest {

    private final AuditBuffer buffer = new AuditBuffer();

    private DqResultService dqWith(List<DqResultView> rows) {
        return new DqResultService(new QueryService(null, null, new LakeProperties(), PlatformConfig.load(),
                Schedulers.immediate(), null) {
            @Override
            public QueryResult executeQuiet(String sql, Integer maxRows) {
                return new QueryResult(List.of(), List.of(), 0, false, 0, null);
            }
        }, PlatformConfig.load(), Schedulers.immediate()) {
            @Override
            public Mono<List<DqResultView>> failedOfRun(String runId) {
                return Mono.just(rows);
            }
        };
    }

    private DqResultView failed(String check) {
        return new DqResultView("r-1", "893", check, "DAY", "ERROR", 3.0, 0.0,
                "重复订单号 DQ-DUP", 1766462700000L, LocalDate.parse("2026-12-23"), false);
    }

    @Test
    void 失败项按检查项责任人通知并写审计事件() {
        QualityNotificationService service = new QualityNotificationService(
                dqWith(List.of(failed("silver_unique"))),
                new QualityOwnerService(),
                new PipelineAlertNotificationService(new LakeProperties()),
                new AuditService(buffer));

        QualityNotificationService.Outcome outcome = service.notifyFailedRun("r-1");

        assertEquals(1, outcome.total());
        assertEquals(1, outcome.logged(), "未配置 webhook 时只记日志");
        assertEquals(0, outcome.failed());
        assertEquals("dq.failed.notified", buffer.recent(1).getFirst().event());
        assertEquals("数据平台组", buffer.recent(1).getFirst().fields().get("owner"));
        assertEquals("silver_unique", buffer.recent(1).getFirst().fields().get("check"));
        assertEquals("LOGGED", buffer.recent(1).getFirst().fields().get("notify_status"));
    }

    private static HttpServer startHook(LakeProperties properties, int statusCode) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            exchange.sendResponseHeaders(statusCode, -1);
            exchange.close();
        });
        server.start();
        properties.getPipeline().setAlertWebhookUrl(
                "http://127.0.0.1:" + server.getAddress().getPort() + "/hook");
        return server;
    }

    @Test
    void webhook返回204时结果为SENT() throws Exception {
        LakeProperties properties = new LakeProperties();
        HttpServer server = startHook(properties, 204);
        try {
            QualityNotificationService service = new QualityNotificationService(
                    dqWith(List.of(failed("silver_unique"))),
                    new QualityOwnerService(),
                    new PipelineAlertNotificationService(properties),
                    new AuditService(buffer));
            QualityNotificationService.Outcome outcome = service.notifyFailedRun("r-1");
            assertEquals(1, outcome.sent());
            assertEquals("SENT", buffer.recent(1).getFirst().fields().get("notify_status"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void webhook返回500时结果为FAILED并记录错误() throws Exception {
        LakeProperties properties = new LakeProperties();
        HttpServer server = startHook(properties, 500);
        try {
            QualityNotificationService service = new QualityNotificationService(
                    dqWith(List.of(failed("silver_unique"))),
                    new QualityOwnerService(),
                    new PipelineAlertNotificationService(properties),
                    new AuditService(buffer));
            QualityNotificationService.Outcome outcome = service.notifyFailedRun("r-1");
            assertEquals(1, outcome.failed());
            assertEquals("FAILED", buffer.recent(1).getFirst().fields().get("notify_status"));
            assertTrue(buffer.recent(1).getFirst().fields().get("notify_error").contains("500"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 无失败项时不发通知也不写审计() {
        QualityNotificationService service = new QualityNotificationService(
                dqWith(List.of()),
                new QualityOwnerService(),
                new PipelineAlertNotificationService(new LakeProperties()),
                new AuditService(buffer));

        QualityNotificationService.Outcome outcome = service.notifyFailedRun("r-1");

        assertEquals(0, outcome.total());
        assertTrue(buffer.recent(5).isEmpty());
    }
}
