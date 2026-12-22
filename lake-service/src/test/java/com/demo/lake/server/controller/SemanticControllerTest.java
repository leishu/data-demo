package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.InvalidSemanticQueryException;
import com.demo.lake.server.query.service.SemanticExportWriter;
import com.demo.lake.server.security.ApiPrincipal;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SemanticControllerTest {

    private SemanticController controller() {
        return new SemanticController(PlatformConfig.load(), new LakeProperties(), null, null, null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
                PlatformConfig.load(), new LakeProperties(), null, new AuditService(buffer), null, null);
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
    void 导出文件名只保留安全字符且带UTC时间戳() {
        String filename = SemanticController.exportFilename("refund_rate");
        assertTrue(filename.matches("semantic-refund_rate-\\d{8}T\\d{6}Z\\.xlsx"), filename);
        assertTrue(SemanticController.exportFilename("../x; y")
                .matches("semantic-___x__y-\\d{8}T\\d{6}Z\\.xlsx"));
        assertTrue(SemanticController.exportFilename(null)
                .matches("semantic-metric-\\d{8}T\\d{6}Z\\.xlsx"));
    }
}
