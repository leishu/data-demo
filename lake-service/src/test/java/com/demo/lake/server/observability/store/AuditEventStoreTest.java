package com.demo.lake.server.observability.store;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditCursor;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.service.AuditChainService;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * lake_audit.events 的 SQL 行为（H2）：插入、主键冲突幂等、keyset 分页、过滤、时间范围，
 * 以及链列（seq / prev_hash / hash）在入库时按链顺序分配。
 */
class AuditEventStoreTest {

    private JdbcDataSource ds;
    private AuditEventStore store;
    private LakeProperties properties;

    @BeforeEach
    void setUp() {
        properties = new LakeProperties();
        ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new AuditEventStore(new JdbcTemplate(ds), properties);
        store.init();
    }

    private static AuditEventRow row(
            String eventId,
            String chainId,
            long atMs,
            String event,
            String actor,
            String outcome) {
        return new AuditEventRow(eventId, chainId, null, atMs, event, actor, "QUERY", "10.0.0.1",
                "trace-1", outcome, null, AuditEventStore.canonicalJson(Map.of("event_id", eventId)),
                "instance-a", null, null, false);
    }

    @Test
    void 插入后按链分配序号与哈希() {
        List<AuditEventRow> inserted = store.insertBatch(List.of(
                row("e1", "chain-1", 1000, "query.execute", "viewer", "success"),
                row("e2", "chain-1", 2000, "table.sample", "auditor", "success")));

        assertEquals(2, inserted.size());
        assertEquals(1L, inserted.get(0).seq());
        assertEquals(AuditChainService.GENESIS_HASH, inserted.get(0).prevHash());
        assertEquals(2L, inserted.get(1).seq());
        assertEquals(inserted.get(0).hash(), inserted.get(1).prevHash());
        assertEquals(AuditChainService.hash(inserted.get(1)), inserted.get(1).hash());

        AuditEventRow stored = store.findById("e2").orElseThrow();
        assertEquals("table.sample", stored.event());
        assertEquals("auditor", stored.actor());
        assertEquals("QUERY", stored.roles());
        assertEquals(2L, stored.seq());
        assertTrue(store.isReady());
    }

    @Test
    void 主键冲突幂等且不覆盖已入库的行() {
        store.insertBatch(List.of(row("dup", "chain-1", 1000, "query.execute", "viewer", "success")));
        List<AuditEventRow> second = store.insertBatch(
                List.of(row("dup", "chain-1", 9999, "table.sample", "auditor", "error")));

        assertTrue(second.isEmpty());
        AuditEventRow stored = store.findById("dup").orElseThrow();
        assertEquals("query.execute", stored.event());
        assertEquals(1000, stored.atMs());
    }

    @Test
    void 首次写链头撞序号冲突会重试而不是静默丢弃() {
        AuditEventStore other = new AuditEventStore(new JdbcTemplate(ds), properties);
        other.init();
        store.insertBatch(List.of(row("dup", "chain-1", 1000, "query.execute", "viewer", "success")));
        // 让 other 在 chain-2 第一次写就撞主键：链头缓存仍停在 seq=0
        assertTrue(other.insertBatch(List.of(
                row("dup", "chain-2", 2000, "query.execute", "viewer", "success"))).isEmpty());
        // 另一个写者先写入 chain-2 的 seq=1
        List<AuditEventRow> first = store.insertBatch(List.of(
                row("e-new1", "chain-2", 3000, "query.execute", "viewer", "success")));
        assertEquals(1L, first.getFirst().seq());

        // other 缓存还是 seq=0，撞 (chain_id, seq) 后应丢掉缓存重试到 seq=2
        List<AuditEventRow> inserted = other.insertBatch(List.of(
                row("e-new2", "chain-2", 4000, "query.execute", "viewer", "success")));
        assertEquals(1, inserted.size());
        assertEquals(2L, inserted.getFirst().seq());
        assertEquals(first.getFirst().hash(), inserted.getFirst().prevHash());
        assertTrue(other.findById("e-new2").isPresent());
    }

    @Test
    void 重启后从库里续上链头() {
        store.insertBatch(List.of(row("e1", "chain-1", 1000, "query.execute", "viewer", "success")));
        // 新 Store 实例模拟重启：内存里的链头缓存为空
        AuditEventStore restarted = new AuditEventStore(new JdbcTemplate(ds), properties);
        restarted.init();
        List<AuditEventRow> inserted = restarted.insertBatch(
                List.of(row("e2", "chain-1", 2000, "query.execute", "viewer", "success")));

        assertEquals(2L, inserted.getFirst().seq());
        assertEquals(store.findById("e1").orElseThrow().hash(), inserted.getFirst().prevHash());
    }

    @Test
    void outcome过滤不区分大小写() {
        store.insertBatch(List.of(
                row("e1", "chain-1", 1000, "query.execute", "viewer", "success"),
                row("e2", "chain-1", 2000, "query.execute", "viewer", "error")));
        AuditQueryRequest request = new AuditQueryRequest(10, null, null, null, "SUCCESS", null, null, null);
        List<AuditEventRow> rows = store.query(request, null, null, null, 10);
        assertEquals(1, rows.size());
        assertEquals("e1", rows.getFirst().eventId());
    }

    @Test
    void keyset分页无重复无遗漏() {
        List<AuditEventRow> rows = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            rows.add(row("e" + i, "chain-1", i * 1000L, "query.execute", "viewer", "success"));
        }
        store.insertBatch(rows);
        AuditQueryRequest request = new AuditQueryRequest(2, null, null, null, null, null, null, null);

        List<String> seen = new ArrayList<>();
        AuditCursor cursor = null;
        while (true) {
            List<AuditEventRow> page = store.query(request, cursor, null, null, 3);
            boolean hasMore = page.size() > 2;
            List<AuditEventRow> kept = hasMore ? page.subList(0, 2) : page;
            kept.forEach(item -> seen.add(item.eventId()));
            if (!hasMore) {
                break;
            }
            AuditEventRow last = kept.getLast();
            cursor = new AuditCursor(last.atMs(), last.eventId());
        }
        assertEquals(List.of("e5", "e4", "e3", "e2", "e1"), seen);
    }

    @Test
    void 过滤条件与时间范围组合生效() {
        store.insertBatch(List.of(
                row("e1", "chain-1", 1000, "query.execute", "viewer", "success"),
                row("e2", "chain-1", 2000, "table.sample", "auditor", "success"),
                row("e3", "chain-1", 3000, "table.sample", "viewer", "error")));

        AuditQueryRequest sampleOnly = new AuditQueryRequest(10, null, null, "table.sample", null, null,
                null, null);
        assertEquals(2, store.query(sampleOnly, null, null, null, 10).size());

        AuditQueryRequest actorAndEvent = new AuditQueryRequest(10, null, "viewer", "table.sample",
                "error", null, null, null);
        List<AuditEventRow> matched = store.query(actorAndEvent, null, null, null, 10);
        assertEquals(1, matched.size());
        assertEquals("e3", matched.getFirst().eventId());

        AuditQueryRequest windowed = new AuditQueryRequest(10, null, null, null, null, null, null, null);
        List<AuditEventRow> inWindow = store.query(windowed, null, 1500L, 3000L, 10);
        assertEquals(1, inWindow.size());
        assertEquals("e2", inWindow.getFirst().eventId());

        AuditQueryRequest byId = new AuditQueryRequest(10, null, null, null, null, "e1", null, null);
        assertEquals("viewer", store.query(byId, null, null, null, 10).getFirst().actor());
    }

    @Test
    void 窗口内取链与链头哈希() {
        store.insertBatch(List.of(
                row("e1", "chain-1", 1000, "query.execute", "viewer", "success"),
                row("e2", "chain-1", 2000, "query.execute", "viewer", "success")));
        store.insertBatch(List.of(row("e3", "chain-2", 3000, "query.execute", "viewer", "success")));

        assertEquals(List.of("chain-1", "chain-2"), store.chainIdsInWindow(0, 5000));
        assertEquals(1, store.chainRowsInWindow("chain-1", 1500, 5000).size());
        String firstHash = store.findById("e1").orElseThrow().hash();
        assertEquals(firstHash, store.hashAt("chain-1", 1).orElseThrow());
        assertTrue(store.hashAt("chain-1", 99).isEmpty());
    }

    @Test
    void 字段JSON规范化后可按key排序并读回() {
        String json = AuditEventStore.canonicalJson(Map.of("b", "2", "a", "1"));
        assertEquals("{\"a\":\"1\",\"b\":\"2\"}", json);
        Map<String, String> parsed = AuditEventStore.parseFields(json);
        assertEquals("1", parsed.get("a"));
        assertNotNull(parsed.get("b"));
        assertTrue(AuditEventStore.parseFields("not-json").isEmpty());
        assertTrue(AuditEventStore.parseFields(null).isEmpty());
    }
}
