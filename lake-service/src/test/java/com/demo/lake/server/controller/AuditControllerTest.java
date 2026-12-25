package com.demo.lake.server.controller;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ApiExceptionHandler;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditPageView;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.service.AuditChainService;
import com.demo.lake.server.observability.service.AuditQueryService;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditTextStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code GET /api/audit} 的 HTTP 契约：{@code @ModelAttribute} 绑定（limit / cursor / from / to）、
 * 分页信封形状、超范围 400 AUDIT_RANGE_TOO_WIDE、库不可用降级 source=buffer。
 */
class AuditControllerTest {

    private static final LocalDate DAY = LocalDate.of(2026, 12, 15);

    private AuditBuffer buffer;
    private AuditEventStore store;
    private AuditQueryService queryService;
    private AuditChainService chainService;

    @BeforeEach
    void setUp() {
        LakeProperties properties = new LakeProperties();
        buffer = new AuditBuffer();
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-controller-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new AuditEventStore(new JdbcTemplate(ds), properties);
        store.init();
        queryService = new AuditQueryService(store, buffer, new AuditService(buffer), properties);
        chainService = new AuditChainService(store);
    }

    private WebTestClient client(AuditQueryService service) {
        AuditController controller = new AuditController(service, chainService, null,
                new AuditService(buffer), null, Schedulers.immediate());
        return WebTestClient.bindToController(controller)
                .controllerAdvice(new ApiExceptionHandler())
                .configureClient()
                .build();
    }

    private void seed(int count) {
        long base = DAY.atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli();
        List<AuditEventRow> rows = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String id = String.format("evt-%03d", i);
            rows.add(new AuditEventRow(id, "chain-1", null, base + i * 1000L, "query.execute", "viewer",
                    "QUERY", "10.0.0.1", "trace-1", "success", null,
                    AuditEventStore.canonicalJson(Map.of("event_id", id)), "chain-1", null, null, false));
        }
        store.insertBatch(rows);
    }

    @Test
    void 默认分页返回信封且带游标() {
        seed(3);
        client(queryService).get().uri("/api/audit?limit=2")
                .exchange()
                .expectStatus().isOk()
                .expectBody(AuditPageView.class)
                .consumeWith(result -> {
                    AuditPageView page = result.getResponseBody();
                    assertEquals(2, page.items().size());
                    assertEquals("db", page.source());
                    assertEquals(false, page.degraded());
                    assertNotNull(page.nextCursor());
                });
    }

    @Test
    void from与to按UTC日标签过滤() {
        seed(3);
        client(queryService).get()
                .uri(uri -> uri.path("/api/audit")
                        .queryParam("from", DAY.toString())
                        .queryParam("to", DAY.toString())
                        .queryParam("event", "query.execute")
                        .build())
                .exchange()
                .expectStatus().isOk()
                .expectBody(AuditPageView.class)
                .consumeWith(result -> assertEquals(3, result.getResponseBody().items().size()));
    }

    @Test
    void 超九十天范围返回AUDIT_RANGE_TOO_WIDE() {
        client(queryService).get()
                .uri(uri -> uri.path("/api/audit")
                        .queryParam("from", DAY.minusDays(120).toString())
                        .queryParam("to", DAY.toString())
                        .build())
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(Map.class)
                .consumeWith(result -> assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE.name(),
                        result.getResponseBody().get("code")));
    }

    @Test
    void 非法日期返回BATCH_KEY_INVALID而不是500() {
        client(queryService).get().uri("/api/audit?from=2026-13-40")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(Map.class)
                .consumeWith(result -> assertEquals(ErrorCode.BATCH_KEY_INVALID.name(),
                        result.getResponseBody().get("code")));
    }

    @Test
    void 库不可用时降级返回缓冲信封() {
        AuditEventStore broken = new AuditEventStore(new JdbcTemplate(), new LakeProperties()) {
            @Override
            public List<AuditEventRow> query(
                    AuditQueryRequest request,
                    com.demo.lake.server.observability.model.AuditCursor cursor,
                    Long fromMs,
                    Long toMs,
                    int limit) {
                throw new DataAccessResourceFailureException("db down");
            }
        };
        AuditService auditService = new AuditService(buffer);
        auditService.record("query.execute", "viewer", Map.of("outcome", "success"));
        AuditQueryService degrading = new AuditQueryService(broken, buffer, auditService,
                new LakeProperties());

        client(degrading).get().uri("/api/audit?limit=10")
                .accept(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isOk()
                .expectBody(AuditPageView.class)
                .consumeWith(result -> {
                    AuditPageView page = result.getResponseBody();
                    assertTrue(page.degraded());
                    assertEquals("buffer", page.source());
                    assertTrue(page.items().stream().anyMatch((AuditEvent item) ->
                            "query.execute".equals(item.event())));
                });
    }

    @Test
    void 链校验端点对连续链返回ok() {
        seed(2);
        client(queryService).get()
                .uri(uri -> uri.path("/api/audit/verify")
                        .queryParam("from", DAY.toString())
                        .queryParam("to", DAY.toString())
                        .build())
                .exchange()
                .expectStatus().isOk()
                .expectBody(AuditChainVerifyView.class)
                .consumeWith(result -> {
                    assertTrue(result.getResponseBody().ok());
                    assertEquals(2, result.getResponseBody().rowsChecked());
                });
    }

    @Test
    void 链校验端点from晚于to返回范围错误() {
        client(queryService).get()
                .uri(uri -> uri.path("/api/audit/verify")
                        .queryParam("from", DAY.toString())
                        .queryParam("to", DAY.minusDays(1).toString())
                        .build())
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(Map.class)
                .consumeWith(result -> assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE.name(),
                        result.getResponseBody().get("code")));
    }

    @Test
    void 链校验端点日期非法也返回BATCH_KEY_INVALID() {
        client(queryService).get()
                .uri("/api/audit/verify?from=2026-13-40")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(Map.class)
                .consumeWith(result -> assertEquals(ErrorCode.BATCH_KEY_INVALID.name(),
                        result.getResponseBody().get("code")));
    }
}
