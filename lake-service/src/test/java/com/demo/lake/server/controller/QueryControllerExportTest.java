package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventWriter;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.query.service.ResultExportWriter;
import com.demo.lake.server.security.ApiPrincipal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 即席查询导出：xlsx 内容、响应头与 query.export 审计。 */
class QueryControllerExportTest {

    private static QueryController controller(
            AuditBuffer buffer,
            Mono<QueryResult> outcome) {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return outcome;
            }
        };
        LakeProperties properties = new LakeProperties();
        return new QueryController(
                queryService,
                new AuditService(buffer),
                new AuditTextStore(properties, null, new SimpleMeterRegistry()),
                new LakeMetrics(new SimpleMeterRegistry()),
                PlatformConfig.load(),
                properties,
                Schedulers.immediate());
    }

    @Test
    void 导出返回xlsx并记录导出审计() throws Exception {
        AuditBuffer buffer = new AuditBuffer();
        QueryResult result = new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(18,2)")),
                List.of(List.of("2026-12-22", "123.45")),
                1, false, 12, null);
        ResponseEntity<byte[]> response = controller(buffer, Mono.just(result))
                .export(new QueryController.QueryRequest("select dt, gmv from gold_daily_revenue", 100),
                        new ApiPrincipal("viewer", List.of("QUERY")), null, null)
                .block();

        assertEquals(200, response.getStatusCode().value());
        assertEquals(ResultExportWriter.CONTENT_TYPE, response.getHeaders().getContentType().toString());
        assertTrue(response.getHeaders().getFirst("Content-Disposition").contains(".xlsx"));
        assertEquals("false", response.getHeaders().getFirst("X-Truncated"));
        assertEquals("no-store", response.getHeaders().getFirst("Cache-Control"));
        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(response.getBody()))) {
            Sheet sheet = workbook.getSheetAt(0);
            assertEquals("dt", sheet.getRow(0).getCell(0).getStringCellValue());
            assertEquals("2026-12-22", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals("123.45", sheet.getRow(1).getCell(1).getStringCellValue());
        }

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("query.export", event.event());
        assertEquals("viewer", event.actor());
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("rows"));
        assertFalse(event.fields().get("sql_fp").isBlank());
    }

    @Test
    void 客户端断开导出记录取消审计与指标() {
        AuditBuffer buffer = new AuditBuffer();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return Mono.never();
            }
        };
        LakeProperties properties = new LakeProperties();
        QueryController controller = new QueryController(
                queryService,
                new AuditService(buffer),
                new AuditTextStore(properties, null, registry),
                new LakeMetrics(registry),
                PlatformConfig.load(),
                properties,
                Schedulers.immediate());

        Disposable subscription = controller.export(
                new QueryController.QueryRequest("select 1", 10),
                new ApiPrincipal("viewer", List.of("QUERY")), null, null).subscribe();
        subscription.dispose();

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("query.export", event.event());
        assertEquals("cancelled", event.fields().get("outcome"));
        assertEquals("0", event.fields().get("rows"));
        assertFalse(event.fields().get("sql_fp").isBlank());
        assertEquals(1.0, registry.get("lake.query.executed").tag("outcome", "error").counter().count());
    }

    @Test
    void 审计事件未入队时不保存原文但导出仍成功() throws Exception {
        AuditBuffer buffer = new AuditBuffer();
        LakeProperties properties = new LakeProperties();
        // file 模式：AuditEventWriter 不落库，recordIfEnqueued 返回 null
        properties.getAudit().setStore("file");
        AuditEventWriter writer = new AuditEventWriter(null, properties, new SimpleMeterRegistry());
        List<String> savedSql = new ArrayList<>();
        AuditTextStore textStore = new AuditTextStore(properties, null, new SimpleMeterRegistry()) {
            @Override
            public void save(
                    String eventId,
                    String actor,
                    String clientIp,
                    String sql) {
                savedSql.add(sql);
            }
        };
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return Mono.just(new QueryResult(
                        List.of(new Column("one", "integer")),
                        List.of(List.of("1")),
                        1, false, 5, null));
            }
        };
        QueryController controller = new QueryController(
                queryService,
                new AuditService(buffer, writer),
                textStore,
                new LakeMetrics(new SimpleMeterRegistry()),
                PlatformConfig.load(),
                properties,
                Schedulers.immediate());

        ResponseEntity<byte[]> response = controller.export(
                new QueryController.QueryRequest("select 1 as one", 10),
                new ApiPrincipal("viewer", List.of("QUERY")), null, null).block();

        assertEquals(200, response.getStatusCode().value());
        assertTrue(response.getBody().length > 0);
        assertTrue(savedSql.isEmpty(), "事件未入队时不能写孤儿原文");
    }

    @Test
    void 客户端断开且审计未入队时不保存原文() {
        AuditBuffer buffer = new AuditBuffer();
        LakeProperties properties = new LakeProperties();
        properties.getAudit().setStore("file");
        AuditEventWriter writer = new AuditEventWriter(null, properties, new SimpleMeterRegistry());
        List<String> savedSql = new ArrayList<>();
        AuditTextStore textStore = new AuditTextStore(properties, null, new SimpleMeterRegistry()) {
            @Override
            public void save(
                    String eventId,
                    String actor,
                    String clientIp,
                    String sql) {
                savedSql.add(sql);
            }
        };
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return Mono.never();
            }
        };
        QueryController controller = new QueryController(
                queryService,
                new AuditService(buffer, writer),
                textStore,
                new LakeMetrics(new SimpleMeterRegistry()),
                PlatformConfig.load(),
                properties,
                Schedulers.immediate());

        Disposable subscription = controller.export(
                new QueryController.QueryRequest("select 1", 10),
                new ApiPrincipal("viewer", List.of("QUERY")), null, null).subscribe();
        subscription.dispose();

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("query.export", event.event());
        assertEquals("cancelled", event.fields().get("outcome"));
        assertTrue(savedSql.isEmpty(), "审计事件未入队时不能写孤儿原文");
    }

    @Test
    void 导出失败记录error审计() {
        AuditBuffer buffer = new AuditBuffer();
        IllegalStateException failure = new IllegalStateException("Trino 挂了");
        assertThrows(IllegalStateException.class,
                () -> controller(buffer, Mono.error(failure))
                        .export(new QueryController.QueryRequest("select 1", 10),
                                new ApiPrincipal("viewer", List.of("QUERY")), null, null)
                        .block());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("query.export", event.event());
        assertEquals("error", event.fields().get("outcome"));
        assertTrue(event.fields().containsKey("error_code"));
    }
}
