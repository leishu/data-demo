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
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.InvalidSemanticQueryException;
import com.demo.lake.server.query.service.QueryQuotaExceededException;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.query.service.SemanticExportWriter;
import com.demo.lake.server.query.service.TrinoUnavailableException;
import com.demo.lake.server.security.ApiPrincipal;
import com.demo.lake.server.support.StateDbDdl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SemanticControllerTest {

    private SemanticController controller() {
        return new SemanticController(PlatformConfig.load(), new LakeProperties(), null, null, null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
    }

    private SemanticController controller(
            QueryService queryService,
            AuditService auditService,
            AuditTextStore textStore) {
        return controller(new LakeProperties(), queryService, auditService, textStore);
    }

    private SemanticController controller(
            LakeProperties properties,
            QueryService queryService,
            AuditService auditService,
            AuditTextStore textStore) {
        return new SemanticController(PlatformConfig.load(), properties, queryService, auditService, textStore,
                new LakeMetrics(new SimpleMeterRegistry()), ExportTestSupport.noApproval(),
                Schedulers.immediate());
    }

    /** 测试替身：记录传下发的 SQL 与 limit，按预设返回结果/异常，不连 Trino、不占配额 */
    private static final class StubQueryService extends QueryService {
        private final List<String> executedSql = new ArrayList<>();
        private final List<Integer> executedLimits = new ArrayList<>();
        private Mono<QueryResult> answer = Mono.empty();

        StubQueryService() {
            super(null, null, new LakeProperties(), PlatformConfig.load(), null, null);
        }

        StubQueryService respondQueryResult(QueryResult queryResult) {
            this.answer = Mono.just(queryResult);
            return this;
        }

        StubQueryService respondError(Throwable error) {
            this.answer = Mono.error(error);
            return this;
        }

        @Override
        public Mono<QueryResult> queryWithQuota(
                String client,
                String sql,
                Integer maxRows) {
            executedSql.add(sql);
            executedLimits.add(maxRows);
            return answer;
        }
    }

    /** 测试替身：只记录保险箱 save 调用，不写库 */
    private static final class RecordingTextStore extends AuditTextStore {
        private final List<String> savedEventIds = new ArrayList<>();
        private final List<String> savedSql = new ArrayList<>();

        RecordingTextStore() {
            super(new LakeProperties(), null, null);
        }

        @Override
        public void save(
                String eventId,
                String actor,
                String clientIp,
                String sql) {
            savedEventIds.add(eventId);
            savedSql.add(sql);
        }
    }

    @Test
    void 非法维度映射成语义请求异常() {
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("secret_col"), List.of(), 10, "trino");
        assertThrows(InvalidSemanticQueryException.class, () -> controller().render(request).block());
    }

    @Test
    void 同一口径渲染成两种方言() {
        SemanticController.SemanticRequest base = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");
        String trino = (String) controller().render(base).block().get("sql");
        String spark = (String) controller().render(new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "spark")).block().get("sql");

        assertTrue(trino.contains("\"dt\""), trino);
        assertTrue(spark.contains("`dt`"), spark);
        assertTrue(trino.contains("SUM(gmv) AS \"gmv\""));
        assertTrue(spark.contains("SUM(gmv) AS `gmv`"));
    }

    @Test
    void 指标目录非空() {
        assertTrue(controller().definitions().block().stream()
                .anyMatch(m -> "refund_rate".equals(m.getName())));
    }

    @Test
    void 非法维度查询失败仍写审计且不存原文() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("secret_col"), List.of(), 10, "trino");
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(request, principal, null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("viewer", event.actor());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\nsecret_col\n\n10\ntrino"),
                event.fields().get("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertFalse(event.fields().containsKey("sql_len"));
    }

    @Test
    void 失败审计请求指纹按固定规范化规则拼接() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv",
                List.of("secret_col", "dt", "secret_col"),
                List.of(
                        new SemanticController.FilterItem("status", "eq", "PAID"),
                        new SemanticController.FilterItem("dt", "gte", "2026-01-01"),
                        new SemanticController.FilterItem("status", "eq", "PAID")),
                0, "spark");
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(request, principal, null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        String canonical = "gmv\ndt,secret_col\ndt=gte:2026-01-01,status=eq:PAID\n0\nspark";
        assertEquals(AuditService.fingerprint(canonical), event.fields().get("request_fp"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
    }

    @Test
    void 请求指纹空字段归一为空串() {
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                null, null, null, null, null);
        assertEquals(AuditService.fingerprint("\n\n\n\n"), SemanticController.requestFingerprint(request));
    }

    @Test
    void 过滤条件含null元素返回400并写校验失败审计() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of(), Arrays.asList((SemanticController.FilterItem) null), 10, "trino");
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        // render 同样走 sql()：不应出现 NullPointerException / 500
        assertThrows(InvalidSemanticQueryException.class, () -> controller.render(request).block());
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(request, principal, null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("viewer", event.actor());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\n\n\n10\ntrino"), event.fields().get("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
        assertFalse(event.fields().containsKey("sql_len"));
    }

    @Test
    void 校验失败审计的metric空值归一为空串() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        SemanticController.SemanticRequest metricNull = new SemanticController.SemanticRequest(
                null, null, null, null, null);
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(metricNull, principal, null, null).block());
        AuditEvent first = buffer.recent(1).getFirst();
        assertEquals("", first.fields().get("metric"));
        assertEquals("SEMANTIC_QUERY_INVALID", first.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("\n\n\n\n"), first.fields().get("request_fp"));

        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(null, principal, null, null).block());
        AuditEvent second = buffer.recent(1).getFirst();
        assertEquals("", second.fields().get("metric"));
        assertEquals("SEMANTIC_QUERY_INVALID", second.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("\n\n\n\n"), second.fields().get("request_fp"));
    }

    @Test
    void 批量查询空指标列表写入校验失败审计() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));
        SemanticController.BatchQueryRequest request = new SemanticController.BatchQueryRequest(
                List.of(), List.of(), List.of(), 10);

        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.queryBatch(request, principal, null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("", event.fields().get("metrics"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("\n\n\n10"), event.fields().get("request_fp"));
    }

    @Test
    void 批量查询拒绝未知重复超限指标与null过滤并留痕() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        SemanticController.BatchQueryRequest unknown = new SemanticController.BatchQueryRequest(
                List.of("gmv", "nope"), null, null, null);
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.queryBatch(unknown, principal, null, null).block());
        AuditEvent unknownEvent = buffer.recent(1).getFirst();
        assertEquals("gmv,nope", unknownEvent.fields().get("metrics"));
        assertEquals(AuditService.fingerprint("gmv,nope\n\n\n"), unknownEvent.fields().get("request_fp"));

        SemanticController.BatchQueryRequest duplicate = new SemanticController.BatchQueryRequest(
                List.of("gmv", "gmv"), null, null, 5);
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.queryBatch(duplicate, principal, null, null).block());
        assertEquals("gmv", buffer.recent(1).getFirst().fields().get("metrics"));

        SemanticController.BatchQueryRequest tooMany = new SemanticController.BatchQueryRequest(
                List.of("gmv", "orders", "buyers", "net_revenue", "refund_rate", "gmv"),
                null, null, null);
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.queryBatch(tooMany, principal, null, null).block());
        assertEquals("error", buffer.recent(1).getFirst().fields().get("outcome"));

        SemanticController.BatchQueryRequest nullFilter = new SemanticController.BatchQueryRequest(
                List.of("gmv"), List.of(), Arrays.asList((SemanticController.FilterItem) null), 10);
        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.queryBatch(nullFilter, principal, null, null).block());
        AuditEvent nullFilterEvent = buffer.recent(1).getFirst();
        assertEquals("SEMANTIC_QUERY_INVALID", nullFilterEvent.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\n\n\n10"), nullFilterEvent.fields().get("request_fp"));
    }

    @Test
    void 导出校验失败写semantic_export审计() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = new SemanticController(
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null,
                ExportTestSupport.noApproval(), Schedulers.immediate());
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("secret_col"), List.of(), 10, "trino");

        assertThrows(InvalidSemanticQueryException.class,
                () -> controller.export(request, principal, null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.export", event.event());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\nsecret_col\n\n10\ntrino"),
                event.fields().get("request_fp"));
    }

    @Test
    void 导出响应带截断标记与禁止缓存头() {
        QueryResult result = new QueryResult(
                List.of(new Column("gmv", "decimal(38,2)")),
                List.of(List.of("1.23")), 1, true, 5, null);
        ResponseEntity<byte[]> response = SemanticController.exportResponse(
                result, "semantic-gmv-20261222T000000Z.xlsx");

        assertEquals(200, response.getStatusCode().value());
        assertEquals("true", response.getHeaders().getFirst("X-Truncated"));
        assertEquals("no-store", response.getHeaders().getFirst(HttpHeaders.CACHE_CONTROL));
        assertEquals(SemanticExportWriter.CONTENT_TYPE, response.getHeaders().getContentType().toString());
        assertTrue(response.getHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION)
                .contains("semantic-gmv-20261222T000000Z.xlsx"));
        assertTrue(response.getBody() != null && response.getBody().length > 0);
    }

    @Test
    void 查询成功返回结果并写成功审计与原文保险箱() {
        AuditBuffer buffer = new AuditBuffer();
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(38,2)")),
                List.of(List.of("2026-12-22", "123.45")), 1, false, 8, null));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, new AuditService(buffer), textStore);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 5, "trino");

        QueryResult result = controller.query(request, new ApiPrincipal("viewer", List.of("QUERY")),
                null, null).block();

        assertEquals(1, result.rowCount());
        assertEquals(1, queryService.executedSql.size());
        assertTrue(queryService.executedSql.getFirst().endsWith("LIMIT 6"), queryService.executedSql.getFirst());
        assertEquals(List.of(5), queryService.executedLimits);
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("rows"));
        assertEquals(AuditService.fingerprint(queryService.executedSql.getFirst()),
                event.fields().get("sql_fp"));
        assertEquals(List.of(event.fields().get("event_id")), textStore.savedEventIds);
        assertEquals(queryService.executedSql, textStore.savedSql);
    }

    @Test
    void 查询limit超过maxRows时按上限夹取且SQL多取一行探测截断() {
        LakeProperties properties = new LakeProperties();
        properties.getQuery().setMaxRows(200);
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("gmv", "decimal(38,2)")),
                List.of(List.of("1.00")), 1, false, 3, null));
        SemanticController controller = controller(properties, queryService,
                new AuditService(new AuditBuffer()), new RecordingTextStore());
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of(), List.of(), 5000, "trino");

        controller.query(request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block();

        assertTrue(queryService.executedSql.getFirst().endsWith("LIMIT 201"), queryService.executedSql.getFirst());
        assertEquals(List.of(200), queryService.executedLimits);
    }

    @Test
    void 渲染预览与执行共用maxRows口径() {
        LakeProperties properties = new LakeProperties();
        properties.getQuery().setMaxRows(200);
        SemanticController controller = controller(properties, null, null, null);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 5000, "trino");

        String sql = (String) controller.render(request).block().get("sql");

        assertTrue(sql.endsWith("LIMIT 200"), sql);
    }

    @Test
    void 查询执行失败写失败审计并带错误码与指纹() {
        AuditBuffer buffer = new AuditBuffer();
        StubQueryService queryService = new StubQueryService().respondError(
                new QueryQuotaExceededException("查询配额已用尽"));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, new AuditService(buffer), textStore);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");

        assertThrows(QueryQuotaExceededException.class, () -> controller.query(
                request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUOTA_EXCEEDED", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\ndt\n\n10\ntrino"), event.fields().get("request_fp"));
        assertEquals(AuditService.fingerprint(queryService.executedSql.getFirst()),
                event.fields().get("sql_fp"));
        assertTrue(textStore.savedEventIds.isEmpty());
    }

    @Test
    void 审计事件未入队时不写原文保险箱() {
        AuditBuffer buffer = new AuditBuffer();
        AuditService auditService = new AuditService(buffer) {
            @Override
            public String recordIfEnqueued(
                    String event,
                    String actor,
                    Map<String, Object> fields,
                    AuditContext context) {
                return null;
            }
        };
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("gmv", "decimal(38,2)")),
                List.of(List.of("1.00")), 1, false, 2, null));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, auditService, textStore);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of(), List.of(), 10, "trino");

        controller.query(request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block();

        assertTrue(textStore.savedEventIds.isEmpty());
        assertTrue(textStore.savedSql.isEmpty());
    }

    @Test
    void 批量查询合成单条SQL只占一次配额并写成功审计() {
        AuditBuffer buffer = new AuditBuffer();
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(38,2)"),
                        new Column("orders", "bigint")),
                List.of(List.of("2026-12-22", "100.00", "2")), 1, false, 9, null));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, new AuditService(buffer), textStore);
        SemanticController.BatchQueryRequest request = new SemanticController.BatchQueryRequest(
                List.of("gmv", "orders"), List.of("dt"), List.of(), 10);

        controller.queryBatch(request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block();

        assertEquals(1, queryService.executedSql.size());
        String sql = queryService.executedSql.getFirst();
        assertTrue(sql.contains("SUM(gmv) AS \"gmv\", SUM(order_cnt) AS \"orders\""), sql);
        assertTrue(sql.endsWith("LIMIT 11"), sql);
        assertEquals(List.of(10), queryService.executedLimits);
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.query", event.event());
        assertEquals("gmv,orders", event.fields().get("metrics"));
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("rows"));
        assertEquals(AuditService.fingerprint(sql), event.fields().get("sql_fp"));
        assertEquals(1, textStore.savedSql.size());
    }

    @Test
    void 导出成功返回xlsx并带截断响应头与成功审计() throws Exception {
        AuditBuffer buffer = new AuditBuffer();
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(38,2)")),
                List.of(List.of("2026-12-22", "123.45")), 1, true, 6, null));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, new AuditService(buffer), textStore);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");

        ResponseEntity<byte[]> response = controller.export(request,
                new ApiPrincipal("viewer", List.of("QUERY")), null, null).block();

        assertEquals(200, response.getStatusCode().value());
        assertEquals("true", response.getHeaders().getFirst("X-Truncated"));
        assertEquals("no-store", response.getHeaders().getFirst(HttpHeaders.CACHE_CONTROL));
        assertEquals(SemanticExportWriter.CONTENT_TYPE, response.getHeaders().getContentType().toString());
        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(response.getBody()))) {
            Sheet sheet = workbook.getSheetAt(0);
            assertTrue(sheet.getRow(0).getCell(0).getStringCellValue().contains("viewer"),
                    "默认启用可见水印横幅");
            assertEquals("dt", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals("gmv", sheet.getRow(1).getCell(1).getStringCellValue());
            assertEquals(123.45, sheet.getRow(2).getCell(1).getNumericCellValue());
        }
        assertTrue(queryService.executedSql.getFirst().endsWith("LIMIT 11"),
                queryService.executedSql.getFirst());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.export", event.event());
        assertEquals("gmv", event.fields().get("metric"));
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("rows"));
        assertEquals(AuditService.fingerprint(queryService.executedSql.getFirst()),
                event.fields().get("sql_fp"));
        assertEquals(1, textStore.savedSql.size());
    }

    @Test
    void 导出执行失败写失败审计并带错误码与指纹() {
        AuditBuffer buffer = new AuditBuffer();
        StubQueryService queryService = new StubQueryService().respondError(
                new TrinoUnavailableException("查询引擎暂不可用"));
        RecordingTextStore textStore = new RecordingTextStore();
        SemanticController controller = controller(queryService, new AuditService(buffer), textStore);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");

        assertThrows(TrinoUnavailableException.class, () -> controller.export(
                request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("semantic.export", event.event());
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUERY_ENGINE_UNAVAILABLE", event.fields().get("error_code"));
        assertEquals(AuditService.fingerprint("gmv\ndt\n\n10\ntrino"), event.fields().get("request_fp"));
        assertEquals(AuditService.fingerprint(queryService.executedSql.getFirst()),
                event.fields().get("sql_fp"));
        assertTrue(textStore.savedEventIds.isEmpty());
    }

    @Test
    void dt日历非法时映射为语义请求异常并写校验失败审计() {
        AuditBuffer buffer = new AuditBuffer();
        SemanticController controller = controller(new StubQueryService(), new AuditService(buffer),
                new RecordingTextStore());
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"),
                List.of(new SemanticController.FilterItem("dt", "gte", "2026-13-99")), 10, "trino");

        InvalidSemanticQueryException error = assertThrows(InvalidSemanticQueryException.class,
                () -> controller.query(request, new ApiPrincipal("viewer", List.of("QUERY")), null, null).block());

        assertEquals(ErrorCode.SEMANTIC_QUERY_INVALID, error.code());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("SEMANTIC_QUERY_INVALID", event.fields().get("error_code"));
    }

    @Test
    void 缺少审批单时语义导出在参数校验前被拒绝且不执行查询() {
        H2ApprovalFixture fixture = new H2ApprovalFixture();
        StubQueryService queryService = new StubQueryService();
        SemanticController controller = fixture.controller(queryService);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "nope", List.of("secret_col"), List.of(), 10, "trino");

        ApiException rejected = assertThrows(ApiException.class,
                () -> controller.export(request, new ApiPrincipal("viewer", List.of("QUERY")), null,
                        fixture.exchange(null)).block());

        assertEquals(ErrorCode.EXPORT_APPROVAL_REQUIRED, rejected.code());
        assertTrue(queryService.executedSql.isEmpty(), "缺少审批单不能先做参数校验，更不能执行 SQL");
        AuditEvent event = fixture.buffer.recent(1).getFirst();
        assertEquals("export.approval.denied", event.event());
        assertEquals("missing-approval", event.fields().get("reason"));
    }

    @Test
    void 带已批准审批单语义导出带水印xlsx并一次性消费() throws Exception {
        H2ApprovalFixture fixture = new H2ApprovalFixture();
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(38,2)")),
                List.of(List.of("2026-12-22", "123.45")), 1, true, 6, null));
        SemanticController controller = fixture.controller(queryService);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");
        ExportApprovalView approval = fixture.approve(request);

        ResponseEntity<byte[]> response = controller.export(request,
                new ApiPrincipal("viewer", List.of("QUERY")), null,
                fixture.exchange(approval.approvalId())).block();

        assertEquals(200, response.getStatusCode().value());
        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(response.getBody()))) {
            assertTrue(workbook.getSheetAt(0).getRow(0).getCell(0).getStringCellValue()
                    .contains(approval.approvalId()), "可见水印横幅要含审批单号");
            assertTrue(workbook.getSheetAt(0).getHeader().getCenter().contains(approval.approvalId()));
            assertEquals("__watermark", workbook.getSheetName(1));
            assertTrue(workbook.isSheetHidden(1));
            assertEquals(approval.requestFp(),
                    workbook.getSheetAt(1).getRow(6).getCell(1).getStringCellValue());
        }
        assertEquals("CONSUMED", fixture.service().list("viewer", false, 10).getFirst().status());
        AuditEvent event = fixture.buffer.recent(1).getFirst();
        assertEquals("semantic.export", event.event());
        assertEquals(approval.approvalId(), event.fields().get("approval_id"));
        assertEquals("approver", event.fields().get("approver"));
        assertEquals("true", event.fields().get("watermark"));
        assertEquals(approval.requestFp(), event.fields().get("request_fp"));
    }

    @Test
    void 语义审批单绑定导出类型与请求指纹且过期被拒() {
        H2ApprovalFixture fixture = new H2ApprovalFixture();
        StubQueryService queryService = new StubQueryService().respondQueryResult(new QueryResult(
                List.of(new Column("gmv", "decimal(38,2)")),
                List.of(List.of("1.23")), 1, false, 5, null));
        SemanticController controller = fixture.controller(queryService);
        SemanticController.SemanticRequest request = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 10, "trino");
        ExportApprovalView approved = fixture.approve(request);

        SemanticController.SemanticRequest other = new SemanticController.SemanticRequest(
                "gmv", List.of("dt"), List.of(), 5, "trino");
        ApiException fingerprintMismatch = assertThrows(ApiException.class,
                () -> controller.export(other, new ApiPrincipal("viewer", List.of("QUERY")), null,
                        fixture.exchange(approved.approvalId())).block());
        assertEquals(ErrorCode.EXPORT_APPROVAL_INVALID, fingerprintMismatch.code());

        ExportApprovalView queryType = fixture.approveQuery("select 1");
        ApiException typeMismatch = assertThrows(ApiException.class,
                () -> controller.export(request, new ApiPrincipal("viewer", List.of("QUERY")), null,
                        fixture.exchange(queryType.approvalId())).block());
        assertEquals(ErrorCode.EXPORT_APPROVAL_INVALID, typeMismatch.code());

        fixture.expire(approved.approvalId());
        ApiException expired = assertThrows(ApiException.class,
                () -> controller.export(request, new ApiPrincipal("viewer", List.of("QUERY")), null,
                        fixture.exchange(approved.approvalId())).block());
        assertEquals(ErrorCode.EXPORT_APPROVAL_INVALID, expired.code());

        assertTrue(queryService.executedSql.isEmpty(), "审批被拒时不能占配额、不能执行 SQL");
    }

    @Test
    void 导出文件名只保留安全字符且带UTC时间戳() {
        String filename = SemanticController.exportFilename("refund_rate");
        assertTrue(filename.matches("semantic-refund_rate-\\d{8}T\\d{6}Z\\.xlsx"), filename);
        assertTrue(SemanticController.exportFilename("../x; y")
                .matches("semantic-___x__y-\\d{8}T\\d{6}Z\\.xlsx"));
        assertTrue(SemanticController.exportFilename(null)
                .matches("semantic-metric-\\d{8}T\\d{6}Z\\.xlsx"));
    }

    /** 真实 H2 状态库 + 真实审批服务，用来验证语义导出门控与审批消费不是空壳。 */
    private static final class H2ApprovalFixture {
        private final AuditBuffer buffer = new AuditBuffer();
        private final LakeProperties properties = new LakeProperties();
        private final JdbcTemplate jdbc;

        private H2ApprovalFixture() {
            JdbcDataSource dataSource = new JdbcDataSource();
            dataSource.setURL("jdbc:h2:mem:semantic-export-approval-" + UUID.randomUUID()
                    + ";DB_CLOSE_DELAY=-1");
            jdbc = new JdbcTemplate(dataSource);
            jdbc.execute(StateDbDdl.schemaBatch());
        }

        private ExportApprovalService service() {
            ExportApprovalService service = new ExportApprovalService(
                    jdbc, null, properties, new AuditService(buffer));
            service.init();
            return service;
        }

        private SemanticController controller(QueryService queryService) {
            return new SemanticController(
                    PlatformConfig.load(),
                    properties,
                    queryService,
                    new AuditService(buffer),
                    new AuditTextStore(properties, null, new SimpleMeterRegistry()),
                    new LakeMetrics(new SimpleMeterRegistry()),
                    service(),
                    Schedulers.immediate());
        }

        private ExportApprovalView approve(SemanticController.SemanticRequest request) {
            ExportApprovalView created = service().create("viewer",
                    new ExportApprovalRequest("SEMANTIC", null, null, request.metric(),
                            request.dimensions(), request.filters(), request.limit(), request.engine(), "测试"),
                    AuditContext.system());
            return service().decide("approver", created.approvalId(),
                    new ExportDecisionRequest(true, "同意"), AuditContext.system());
        }

        private ExportApprovalView approveQuery(String sql) {
            ExportApprovalView created = service().create("viewer",
                    new ExportApprovalRequest("QUERY", sql, 100, null, null, null, null, null, "测试"),
                    AuditContext.system());
            return service().decide("approver", created.approvalId(),
                    new ExportDecisionRequest(true, "同意"), AuditContext.system());
        }

        private void expire(String approvalId) {
            jdbc.update("UPDATE lake_batch.export_approvals SET expires_ms = ? WHERE approval_id = ?",
                    System.currentTimeMillis() - 1000L, approvalId);
        }

        private MockServerWebExchange exchange(String approvalId) {
            MockServerHttpRequest.BaseBuilder<?> builder = MockServerHttpRequest.post("/api/semantics/export");
            if (approvalId != null) {
                builder.header(ExportApprovalService.HEADER_APPROVAL, approvalId);
            }
            return MockServerWebExchange.from(builder.build());
        }
    }
}
