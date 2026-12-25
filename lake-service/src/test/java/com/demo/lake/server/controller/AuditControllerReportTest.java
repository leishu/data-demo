package com.demo.lake.server.controller;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiExceptionHandler;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditReportRequest;
import com.demo.lake.server.observability.service.AuditChainService;
import com.demo.lake.server.observability.service.AuditQueryService;
import com.demo.lake.server.observability.service.AuditReportService;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
import java.util.UUID;

/** 合规报告导出端点的响应头、错误码与留痕契约。 */
class AuditControllerReportTest {

    private WebTestClient client;

    @BeforeEach
    void setUp() {
        LakeProperties properties = new LakeProperties();
        AuditBuffer buffer = new AuditBuffer();
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-report-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        AuditEventStore store = new AuditEventStore(new JdbcTemplate(ds), properties);
        store.init();
        AuditService auditService = new AuditService(buffer);
        AuditChainService chain = new AuditChainService(store) {
            @Override
            public AuditChainVerifyView verify(LocalDate from, LocalDate to) {
                return AuditChainVerifyView.continuous(1, 0);
            }
        };
        AuditReportService reportService = new AuditReportService(
                store, chain, auditService, properties, Schedulers.immediate());
        AuditController controller = new AuditController(
                new AuditQueryService(store, buffer, auditService, properties),
                chain, null, auditService, reportService, Schedulers.immediate());
        client = WebTestClient.bindToController(controller)
                .controllerAdvice(new ApiExceptionHandler())
                .configureClient()
                .build();
    }

    @Test
    void 导出附件带截断标记与noStore() {
        client.post().uri("/api/audit/report/export")
                .bodyValue(new AuditReportRequest(
                        LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 7),
                        null, "json"))
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Truncated", "false")
                .expectHeader().valueEquals("Cache-Control", "no-store")
                .expectBody(String.class)
                .consumeWith(result -> {
                    org.junit.jupiter.api.Assertions.assertTrue(
                            String.valueOf(result.getResponseHeaders().getFirst("Content-Disposition"))
                                    .contains("compliance-report-2026-12-01-2026-12-07.json"));
                    String body = result.getResponseBody();
                    org.junit.jupiter.api.Assertions.assertTrue(body.contains("\"events\""));
                    org.junit.jupiter.api.Assertions.assertTrue(body.contains("\"verify\""));
                    org.junit.jupiter.api.Assertions.assertTrue(body.contains("\"textAccess\""));
                });
    }

    @Test
    void 窗口超限与非法格式返回400() {
        client.post().uri("/api/audit/report/export")
                .bodyValue(new AuditReportRequest(
                        LocalDate.of(2025, 1, 1), LocalDate.of(2026, 12, 1), null, "json"))
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(String.class)
                .consumeWith(result -> org.junit.jupiter.api.Assertions.assertTrue(
                        result.getResponseBody().contains("\"code\":\"AUDIT_RANGE_TOO_WIDE\"")));

        client.post().uri("/api/audit/report/export")
                .bodyValue(new AuditReportRequest(null, null, null, "csv"))
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.BAD_REQUEST)
                .expectBody(String.class)
                .consumeWith(result -> org.junit.jupiter.api.Assertions.assertTrue(
                        result.getResponseBody().contains("\"code\":\"CLIENT_BAD_REQUEST\"")));
    }
}
