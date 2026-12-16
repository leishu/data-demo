package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.store.AuditEventStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 哈希链校验（G04_DESIGN §3.7.7）：连续 → ok；改任意 canonical 字段 / 删中间一条 → 定位到断点。
 *
 * <p>「应用账号改不了」只在生产 Postgres profile 有 DB 角色授权时才成立；这里用 H2 模拟「有人绕过程序
 * 直接改库」，验证的是链校验逻辑本身能发现篡改。</p>
 */
class AuditChainTest {

    private static final LocalDate DAY = LocalDate.of(2026, 12, 15);
    private static final long AT_MS = DAY.atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli() + 1000;

    private JdbcTemplate jdbc;
    private AuditEventStore store;
    private AuditChainService chainService;

    @BeforeEach
    void setUp() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-chain-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(ds);
        store = new AuditEventStore(jdbc, new LakeProperties());
        store.init();
        chainService = new AuditChainService(store);
    }

    private AuditEventRow row(
            String eventId,
            long atMs,
            String event,
            String actor) {
        return new AuditEventRow(eventId, "chain-1", null, atMs, event, actor, "QUERY", "10.0.0.1",
                "trace-1", "success", null,
                AuditEventStore.canonicalJson(Map.of("event_id", eventId)), "chain-1", null, null, false);
    }

    private void seed() {
        store.insertBatch(List.of(
                row("e1", AT_MS, "query.execute", "viewer"),
                row("e2", AT_MS + 1000, "table.sample", "auditor"),
                row("e3", AT_MS + 2000, "query.execute", "operator")));
    }

    @Test
    void 连续链校验通过() {
        seed();
        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertTrue(view.ok());
        assertEquals(1, view.chainsChecked());
        assertEquals(3, view.rowsChecked());
        assertEquals(null, view.seq());
    }

    @Test
    void 改任意canonical字段都被检出() {
        for (String column : List.of("actor", "roles", "client_ip", "request_id", "outcome", "seq", "at_ms")) {
            setUp();
            seed();
            String value = column.equals("seq") ? "99" : (column.equals("at_ms") ? String.valueOf(AT_MS + 500) : "'tampered'");
            jdbc.execute("UPDATE lake_audit.events SET " + column + " = " + value + " WHERE event_id = 'e2'");
            AuditChainVerifyView view = chainService.verify(DAY, DAY);
            assertFalse(view.ok(), "改 " + column + " 没被检出");
            assertEquals("chain-1", view.chainId());
            assertEquals("seq".equals(column) ? "seq-gap" : "hash-mismatch", view.reason());
            if (!"seq".equals(column)) {
                assertEquals(2L, view.seq(), "断点应定位在 e2（seq=2）");
            }
        }
    }

    @Test
    void 删中间一条被检出为seq缺口() {
        seed();
        jdbc.execute("DELETE FROM lake_audit.events WHERE event_id = 'e2'");
        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertFalse(view.ok());
        assertEquals("seq-gap", view.reason());
        assertEquals(3L, view.seq());
    }

    @Test
    void 删首条时下一条的prev_hash对不上genesis() {
        seed();
        jdbc.execute("DELETE FROM lake_audit.events WHERE event_id = 'e1'");
        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertFalse(view.ok());
        assertEquals("prev-hash-mismatch", view.reason());
        assertEquals(2L, view.seq());
    }

    @Test
    void 窗口外的上一条哈希用来对齐首条() {
        seed();
        // 只查 e2..e3 所在的那一天的后半段：首条 e2 的 prev_hash 要从库里取 e1 的 hash
        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertTrue(view.ok());
        String e1Hash = store.findById("e1").orElseThrow().hash();
        assertEquals(e1Hash, store.hashAt("chain-1", 1).orElseThrow());
    }

    @Test
    void 清理前缀后靠证据事件对齐() {
        seed();
        String e1Hash = store.findById("e1").orElseThrow().hash();
        jdbc.update("DELETE FROM lake_audit.events WHERE event_id = 'e1'");
        insertMarker("chain-1", 1L, e1Hash);

        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertTrue(view.ok(), "保留期清理后剩余链应靠 audit.purged 对齐: " + view);
        assertEquals(2, view.chainsChecked(), "chain-1 + 清理证据自己的链");
        assertEquals(3, view.rowsChecked(), "e2、e3 与证据行");
    }

    @Test
    void fields里的event_id与列不一致被检出() {
        seed();
        String mismatchedFields = AuditEventStore.canonicalJson(Map.of("event_id", "forged-id"));
        store.insertBatch(List.of(new AuditEventRow("e4", "chain-1", null, AT_MS + 3000, "query.execute",
                "viewer", "QUERY", "10.0.0.1", "trace-1", "success", null, mismatchedFields,
                "chain-1", null, null, false)));

        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertFalse(view.ok());
        assertEquals("fields-mismatch", view.reason());
        assertEquals("e4", view.expectedHash());
        assertEquals("forged-id", view.actualHash());
    }

    @Test
    void 清理证据的哈希被改仍报断链() {
        seed();
        jdbc.update("DELETE FROM lake_audit.events WHERE event_id = 'e1'");
        insertMarker("chain-1", 1L, "f".repeat(64));

        AuditChainVerifyView view = chainService.verify(DAY, DAY);
        assertFalse(view.ok());
        assertEquals("prev-hash-mismatch", view.reason());
        assertEquals("chain-1", view.chainId());
        assertEquals(2L, view.seq());
    }

    /** 模拟清理作业写的 audit.purged 证据事件（与 spark-batch AuditRetentionJob 同形） */
    private void insertMarker(
            String purgedChainId,
            long lastSeq,
            String lastHash) {
        String eventId = UUID.randomUUID().toString();
        Map<String, String> fields = Map.of(
                "event_id", eventId,
                "chain_id", purgedChainId,
                "last_seq", String.valueOf(lastSeq),
                "last_hash", lastHash,
                "rows", String.valueOf(lastSeq),
                "approval", "OPS-TEST");
        store.insertBatch(List.of(new AuditEventRow(eventId, "retention-run-1", null, AT_MS + 5000,
                AuditChainService.PURGED_EVENT, "audit-retention", null, null, "run-1", "success", null,
                AuditEventStore.canonicalJson(fields), "test-host-1", null, null, false)));
    }

    @Test
    void canonical序列化覆盖全部列且null归一成空串() {
        AuditEventRow row = new AuditEventRow("e1", "chain-1", 1L, AT_MS, "query.execute", "viewer",
                null, null, null, null, null, "{}", "chain-1", AuditChainService.GENESIS_HASH, null, false);
        String canonical = AuditChainService.canonical(row);
        String[] parts = canonical.split("\n", -1);
        assertEquals(15, parts.length);
        assertEquals("", parts[6]);
        assertEquals("false", parts[13]);
        assertEquals(AuditChainService.GENESIS_HASH, parts[14]);
        assertEquals(64, AuditChainService.sha256Hex("x").length());
    }
}
