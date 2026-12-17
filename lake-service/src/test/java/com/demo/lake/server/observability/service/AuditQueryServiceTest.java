package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditPageView;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 审计列表查询（G04.8）：分页游标、上限与时间范围校验、降级到内存缓冲、每次查询记 audit.read。
 */
class AuditQueryServiceTest {

    private static final LocalDate DAY = LocalDate.of(2026, 12, 15);

    private AuditBuffer buffer;
    private AuditEventStore store;
    private AuditQueryService queryService;
    private LakeProperties properties;

    @BeforeEach
    void setUp() {
        properties = new LakeProperties();
        buffer = new AuditBuffer();
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-query-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new AuditEventStore(new JdbcTemplate(ds), properties);
        store.init();
        queryService = new AuditQueryService(store, buffer, new AuditService(buffer), properties);
    }

    private static AuditQueryRequest request(
            Integer limit,
            String cursor,
            String actor,
            String event,
            LocalDate from,
            LocalDate to) {
        return new AuditQueryRequest(limit, cursor, actor, event, null, null, from, to);
    }

    private void seed(int count) {
        long base = DAY.atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli();
        List<AuditEventRow> rows = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String id = String.format("evt-%03d", i);
            rows.add(new AuditEventRow(id, "chain-1", null, base + i * 1000L, "query.execute", "viewer",
                    "QUERY", "10.0.0.1", "trace-1", "success", null,
                    AuditEventStore.canonicalJson(Map.of("event_id", id, "outcome", "success")),
                    "chain-1", null, null, false));
        }
        store.insertBatch(rows);
    }

    @Test
    void 分页游标翻页无重复且超过两条也能一次返回() {
        seed(5);
        AuditPageView first = queryService.page(request(2, null, null, null, null, null), "viewer",
                AuditContext.system());
        assertEquals(2, first.items().size());
        assertEquals("db", first.source());
        assertFalse(first.degraded());
        assertNotNull(first.nextCursor());
        assertEquals("evt-005", first.items().getFirst().fields().get("event_id"));

        AuditPageView second = queryService.page(request(2, first.nextCursor(), null, null, null, null),
                "viewer", AuditContext.system());
        assertEquals("evt-003", second.items().getFirst().fields().get("event_id"));
        assertEquals(2, second.items().size());
    }

    @Test
    void limit超过上限时仍能正常返回() {
        seed(3);
        AuditPageView page = queryService.page(request(9999, null, null, null, null, null), "viewer",
                AuditContext.system());
        assertEquals(3, page.items().size());
        assertNull(page.nextCursor());
    }

    @Test
    void 时间范围非法或超九十天返回范围过宽() {
        ApiException reversed = assertThrows(ApiException.class, () ->
                queryService.page(request(10, null, null, null, DAY, DAY.minusDays(1)), "viewer",
                        AuditContext.system()));
        assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE, reversed.code());

        ApiException tooWide = assertThrows(ApiException.class, () ->
                queryService.page(request(10, null, null, null, DAY.minusDays(90), DAY), "viewer",
                        AuditContext.system()));
        assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE, tooWide.code());
        assertEquals(91L, tooWide.details().get("days"));
    }

    @Test
    void 只传from或只传to也受九十天上限约束() {
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        ApiException fromOnly = assertThrows(ApiException.class, () ->
                queryService.page(request(10, null, null, null, today.minusDays(120), null), "viewer",
                        AuditContext.system()));
        assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE, fromOnly.code());

        // 只传 to：自动补成 [to-89, to] 的有界窗口，不再扫全量历史
        AuditPageView toOnly = queryService.page(
                request(10, null, null, null, null, today.minusDays(120)), "viewer", AuditContext.system());
        assertEquals(0, toOnly.items().size());

        // 窗口内只传一端可以正常查
        AuditPageView recent = queryService.page(
                request(10, null, null, null, today.minusDays(2), null), "viewer", AuditContext.system());
        assertEquals("db", recent.source());
    }

    @Test
    void 每次查询都记一条audit_read() {
        seed(1);
        queryService.page(request(10, null, null, null, null, null), "auditor", AuditContext.system());

        List<AuditEvent> recent = buffer.recent(10);
        assertEquals("audit.read", recent.getFirst().event());
        assertEquals("auditor", recent.getFirst().actor());
        assertEquals("1", recent.getFirst().fields().get("rows"));
        assertEquals("db", recent.getFirst().fields().get("source"));
    }

    @Test
    void audit_read记录解析后的limit() {
        seed(1);
        queryService.page(request(9999, null, null, null, null, null), "auditor", AuditContext.system());
        assertEquals("500", buffer.recent(1).getFirst().fields().get("limit"));
        queryService.page(request(null, null, null, null, null, null), "auditor", AuditContext.system());
        assertEquals("100", buffer.recent(1).getFirst().fields().get("limit"));
    }

    @Test
    void 库不可用时降级到内存缓冲并标degraded() {
        AuditEventStore broken = new AuditEventStore(new JdbcTemplate(), properties) {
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
        AuditBuffer localBuffer = new AuditBuffer();
        AuditService auditService = new AuditService(localBuffer);
        auditService.record("query.execute", "viewer", Map.of("outcome", "success"));
        auditService.record("table.sample", "auditor", Map.of("outcome", "success"));
        AuditQueryService degrading = new AuditQueryService(broken, localBuffer, auditService, properties);

        AuditPageView page = degrading.page(request(10, null, "auditor", null, null, null), "auditor",
                AuditContext.system());
        assertEquals("buffer", page.source());
        assertTrue(page.degraded());
        assertEquals(1, page.items().size());
        assertEquals("table.sample", page.items().getFirst().event());
        assertNull(page.nextCursor());
    }

    @Test
    void 降级到缓冲时仍按游标翻页不重复第一页() {
        AuditEventStore broken = new AuditEventStore(new JdbcTemplate(), properties) {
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
        AuditBuffer localBuffer = new AuditBuffer();
        AuditService auditService = new AuditService(localBuffer);
        for (int i = 1; i <= 5; i++) {
            auditService.record("query.execute", "u" + i, Map.of("event_id", "evt-" + i, "outcome", "success"));
        }
        AuditQueryService degrading = new AuditQueryService(broken, localBuffer, auditService, properties);

        AuditPageView first = degrading.page(request(2, null, null, null, null, null), "auditor",
                AuditContext.system());
        assertEquals(2, first.items().size());
        assertTrue(first.degraded());
        assertNotNull(first.nextCursor());

        AuditPageView second = degrading.page(
                request(2, first.nextCursor(), null, null, null, null), "auditor", AuditContext.system());
        List<String> firstActors = first.items().stream().map(AuditEvent::actor).toList();
        assertTrue(second.items().stream().noneMatch(item -> firstActors.contains(item.actor())));
        assertEquals(2, second.items().size());
    }

    @Test
    void 新列并回fields且保持对外事件形状() {
        seed(1);
        AuditPageView page = queryService.page(request(10, null, null, null, null, null), "viewer",
                AuditContext.system());
        AuditEvent event = page.items().getFirst();
        assertEquals("query.execute", event.event());
        assertEquals("viewer", event.actor());
        assertEquals("QUERY", event.fields().get("roles"));
        assertEquals("10.0.0.1", event.fields().get("client_ip"));
        assertEquals("trace-1", event.fields().get("request_id"));
        assertEquals("1", event.fields().get("seq"));
        assertEquals("evt-001", event.fields().get("event_id"));
    }
}
