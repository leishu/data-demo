package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.export.model.ExportApprovalRequest;
import com.demo.lake.server.export.model.ExportApprovalView;
import com.demo.lake.server.export.model.ExportDecisionRequest;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.observability.model.AuditContext;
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
import com.demo.lake.server.support.StateDbDdl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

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
                Schedulers.immediate(), ExportTestSupport.noApproval());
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
            assertTrue(sheet.getRow(0).getCell(0).getStringCellValue().contains("viewer"),
                    "默认启用可见水印横幅");
            assertEquals("dt", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals("2026-12-22", sheet.getRow(2).getCell(0).getStringCellValue());
            assertEquals(123.45, sheet.getRow(2).getCell(1).getNumericCellValue());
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
                Schedulers.immediate(), ExportTestSupport.noApproval());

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
                Schedulers.immediate(), ExportTestSupport.noApproval());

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
                Schedulers.immediate(), ExportTestSupport.noApproval());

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

    @Test
    void 缺少审批单时导出被拒绝且不执行查询() {
        H2ApprovalFixture fixture = new H2ApprovalFixture();
        QueryResult result = fixture.result();
        int[] calls = {0};
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                calls[0]++;
                return Mono.just(result);
            }
        };
        QueryController controller = fixture.controller(queryService);

        // 用只读守卫会拒绝的 SQL，验证审批门控先于 SQL 校验与配额
        ApiException rejected = assertThrows(ApiException.class,
                () -> controller.export(new QueryController.QueryRequest("delete from gold_daily_revenue", 10),
                        new ApiPrincipal("viewer", List.of("QUERY")), null,
                        fixture.exchange(null)).block());
        assertEquals(ErrorCode.EXPORT_APPROVAL_REQUIRED, rejected.code());
        assertEquals(0, calls[0], "审批未通过时不能占查询配额、不能执行 SQL");
        AuditEvent event = fixture.buffer.recent(1).getFirst();
        assertEquals("export.approval.denied", event.event());
        assertEquals("missing-approval", event.fields().get("reason"));
    }

    @Test
    void 带已批准审批单导出带水印xlsx并一次性消费() throws Exception {
        H2ApprovalFixture fixture = new H2ApprovalFixture();
        QueryResult result = fixture.result();
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> queryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return Mono.just(result);
            }
        };
        QueryController controller = fixture.controller(queryService);
        var approval = fixture.approve("select dt, gmv from gold_daily_revenue");

        ResponseEntity<byte[]> response = controller.export(
                new QueryController.QueryRequest("select dt, gmv from gold_daily_revenue", 100),
                new ApiPrincipal("viewer", List.of("QUERY")), null,
                fixture.exchange(approval.approvalId())).block();

        assertEquals(200, response.getStatusCode().value());
        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(response.getBody()))) {
            assertTrue(workbook.getSheetAt(0).getRow(0).getCell(0).getStringCellValue()
                    .contains(approval.approvalId()), "可见水印横幅要含审批单号");
            assertTrue(workbook.getSheetAt(0).getHeader().getCenter().contains(approval.approvalId()));
            assertTrue(workbook.isSheetHidden(1));
        }
        assertEquals("CONSUMED", fixture.service().list("viewer", false, 10).getFirst().status());
        AuditEvent event = fixture.buffer.recent(1).getFirst();
        assertEquals("query.export", event.event());
        assertEquals(approval.approvalId(), event.fields().get("approval_id"));
        assertEquals("approver", event.fields().get("approver"));
        assertEquals("true", event.fields().get("watermark"));
    }

    /** 真实 H2 状态库 + 真实审批服务，用来验证导出门控不是空壳。 */
    private static final class H2ApprovalFixture {
        private final AuditBuffer buffer = new AuditBuffer();
        private final LakeProperties properties = new LakeProperties();
        private final JdbcTemplate jdbc;

        private H2ApprovalFixture() {
            JdbcDataSource dataSource = new JdbcDataSource();
            dataSource.setURL("jdbc:h2:mem:query-export-approval-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            jdbc = new JdbcTemplate(dataSource);
            jdbc.execute(StateDbDdl.schemaBatch());
        }

        private ExportApprovalService service() {
            ExportApprovalService service = new ExportApprovalService(
                    jdbc, null, properties, new AuditService(buffer));
            service.init();
            return service;
        }

        private QueryController controller(QueryService queryService) {
            return new QueryController(
                    queryService,
                    new AuditService(buffer),
                    new AuditTextStore(properties, null, new SimpleMeterRegistry()),
                    new LakeMetrics(new SimpleMeterRegistry()),
                    PlatformConfig.load(),
                    properties,
                    Schedulers.immediate(),
                    service());
        }

        private ExportApprovalView approve(String sql) {
            var created = service().create("viewer",
                    new ExportApprovalRequest("QUERY", sql, 100, null, null, null, null, null, "测试"),
                    AuditContext.system());
            return service().decide("approver", created.approvalId(),
                    new ExportDecisionRequest(true, "同意"),
                    AuditContext.system());
        }

        private MockServerWebExchange exchange(String approvalId) {
            MockServerHttpRequest.BaseBuilder<?> builder = MockServerHttpRequest.post("/api/query/export");
            if (approvalId != null) {
                builder.header(ExportApprovalService.HEADER_APPROVAL, approvalId);
            }
            return MockServerWebExchange.from(builder.build());
        }

        private QueryResult result() {
            return new QueryResult(
                    List.of(new Column("dt", "date"), new Column("gmv", "decimal(18,2)")),
                    List.of(List.of("2026-12-22", "123.45")),
                    1, false, 12, null);
        }
    }
}
