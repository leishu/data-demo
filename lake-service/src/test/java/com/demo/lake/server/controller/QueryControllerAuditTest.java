package com.demo.lake.server.controller;

import com.demo.lake.common.governance.MaskingCatalog;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.security.ApiPrincipal;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 采样返回明细行（AUDITOR 档读基础表明文），成功与失败都必须写审计事件，
 * 且记录脱敏档位，便于事后确认是不是明文读取。
 */
class QueryControllerAuditTest {

    private static QueryController controller(AuditBuffer buffer, Mono<QueryResult> outcome) {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Mono<QueryResult> sampleWithQuota(String client, String table, int limit,
                                                     MaskingCatalog.Access access) {
                return outcome;
            }
        };
        return new QueryController(queryService, new AuditService(buffer), null, null, null, null, null,
                ExportTestSupport.noApproval());
    }

    @Test
    void 采样成功记录表与脱敏档位() {
        AuditBuffer buffer = new AuditBuffer();
        QueryController controller = controller(buffer,
                Mono.just(new QueryResult(List.of(), List.of(List.of("x")), 1, false, 0, null)));
        ApiPrincipal principal = new ApiPrincipal("auditor", List.of("AUDITOR"));

        controller.sample("silver_orders", 10, principal, null).block();

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("table.sample", event.event());
        assertEquals("auditor", event.actor());
        assertEquals("silver_orders", event.fields().get("table"));
        assertEquals("AUDITOR", event.fields().get("access"));
        assertEquals("10", event.fields().get("limit"));
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("1", event.fields().get("rows"));
        assertFalse(event.fields().containsKey("sql_fp"));
    }

    @Test
    void 采样失败也留痕() {
        AuditBuffer buffer = new AuditBuffer();
        QueryController controller = controller(buffer, Mono.error(new IllegalStateException("Trino 挂了")));
        ApiPrincipal principal = new ApiPrincipal("viewer", List.of("QUERY"));

        assertThrows(IllegalStateException.class,
                () -> controller.sample("bronze_orders", 5, principal, null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("table.sample", event.event());
        assertEquals("viewer", event.actor());
        assertEquals("bronze_orders", event.fields().get("table"));
        assertEquals("RESTRICTED", event.fields().get("access"));
        assertEquals("5", event.fields().get("limit"));
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("0", event.fields().get("rows"));
    }
}
