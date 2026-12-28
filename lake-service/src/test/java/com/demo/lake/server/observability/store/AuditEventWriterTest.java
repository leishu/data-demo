package com.demo.lake.server.observability.store;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEventRow;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 审计写队列：批量 flush、高价值事件同步写、队列满丢弃计数、库异常降级。 */
class AuditEventWriterTest {

    private static AuditEventRow row(String eventId, String event) {
        return new AuditEventRow(eventId, "chain-1", null, System.currentTimeMillis(), event, "viewer",
                "QUERY", "10.0.0.1", "trace-1", "success", null,
                AuditEventStore.canonicalJson(Map.of("event_id", eventId)), "chain-1", null, null, false);
    }

    private static AuditEventStore h2Store(LakeProperties properties) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:audit-writer-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        AuditEventStore store = new AuditEventStore(new JdbcTemplate(ds), properties);
        store.init();
        return store;
    }

    @Test
    void 普通事件异步入库且可按链查到() {
        LakeProperties properties = new LakeProperties();
        AuditEventStore store = h2Store(properties);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditEventWriter writer = new AuditEventWriter(store, properties, registry);
        writer.init();
        try {
            for (int i = 0; i < 5; i++) {
                assertTrue(writer.append(row("e" + i, "query.execute")));
            }
            assertTrue(writer.awaitIdle(5000));
            assertEquals(5, store.query(new com.demo.lake.server.observability.model.AuditQueryRequest(
                    10, null, null, null, null, null, null, null), null, null, null, 10).size());
            assertEquals(5.0, registry.get("lake_audit_written_total").counter().count());
            assertFalse(writer.isDegraded());
        } finally {
            writer.shutdown();
        }
    }

    @Test
    void 高价值事件同步等写入结果() {
        LakeProperties properties = new LakeProperties();
        AuditEventStore store = h2Store(properties);
        AuditEventWriter writer = new AuditEventWriter(store, properties, new SimpleMeterRegistry());
        writer.init();
        try {
            assertTrue(AuditEventWriter.isHighValue("auth.denied"));
            assertTrue(AuditEventWriter.isHighValue("table.sample"));
            assertTrue(AuditEventWriter.isHighValue("dsar.erased"));
            assertTrue(AuditEventWriter.isHighValue("semantic.export"));
            assertTrue(AuditEventWriter.isHighValue("audit.report.export"));
            assertTrue(AuditEventWriter.isHighValue("query.export"));
            assertTrue(AuditEventWriter.isHighValue("export.approval.decided"));
            assertTrue(AuditEventWriter.isHighValue("export.approval.consumed"));
            assertTrue(AuditEventWriter.isHighValue("export.approval.denied"));
            assertFalse(AuditEventWriter.isHighValue("query.execute"));
            assertFalse(AuditEventWriter.isHighValue("report.query"));

            assertTrue(writer.appendSync(row("e1", "auth.denied")));
            assertTrue(store.findById("e1").isPresent());
        } finally {
            writer.shutdown();
        }
    }

    @Test
    void 队列满时丢弃并计数且不抛异常() {
        LakeProperties properties = new LakeProperties();
        properties.getAudit().setQueueCapacity(1);
        properties.getAudit().setBatchSize(1);
        properties.getAudit().setFlushMs(50);
        properties.getAudit().setWriteTimeoutMs(20);
        // 不 init：没有消费线程，队列会一直满着
        AuditEventStore store = h2Store(properties);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditEventWriter writer = new AuditEventWriter(store, properties, registry);
        assertTrue(writer.append(row("e1", "query.execute")));
        assertFalse(writer.append(row("e2", "query.execute")));
        assertEquals(1.0, registry.get("lake_audit_dropped_total").counter().count());
    }

    @Test
    void 同步等待超时后队列项被取消且不双计() {
        LakeProperties properties = new LakeProperties();
        properties.getAudit().setWriteTimeoutMs(20);
        AuditEventStore store = h2Store(properties);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditEventWriter writer = new AuditEventWriter(store, properties, registry);
        // 不 init：等待窗口内不会有消费线程取走队列项，必然走取消分支
        assertFalse(writer.appendSync(row("e1", "auth.denied")));
        assertEquals(0, writer.pendingCount());
        assertEquals(1.0, registry.get("lake_audit_write_failed_total").counter().count());
        assertEquals(0.0, registry.get("lake_audit_written_total").counter().count());
        assertTrue(writer.isDegraded());

        writer.init();
        try {
            assertTrue(writer.appendSync(row("e2", "auth.denied")));
            assertTrue(store.findById("e1").isEmpty(), "超时取消的事件不应在之后被消费线程写入");
            assertTrue(store.findById("e2").isPresent());
            assertEquals(1.0, registry.get("lake_audit_written_total").counter().count());
            assertEquals(1.0, registry.get("lake_audit_write_failed_total").counter().count());
            assertFalse(writer.isDegraded());
        } finally {
            writer.shutdown();
        }
    }

    @Test
    void 库异常时降级并计数高价值事件返回失败() {
        LakeProperties properties = new LakeProperties();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        CountDownLatch attempted = new CountDownLatch(1);
        AtomicBoolean fail = new AtomicBoolean(true);
        AuditEventStore brokenStore = new AuditEventStore(new JdbcTemplate(), properties) {
            @Override
            public InsertBatchResult insertBatchTracked(java.util.List<AuditEventRow> rows) {
                attempted.countDown();
                if (fail.get()) {
                    return new InsertBatchResult(java.util.List.of(),
                            new DataAccessResourceFailureException("db down"));
                }
                return new InsertBatchResult(rows, null);
            }
        };
        AuditEventWriter writer = new AuditEventWriter(brokenStore, properties, registry);
        writer.init();
        try {
            assertFalse(writer.appendSync(row("e1", "auth.denied")));
            assertTrue(attempted.await(2, TimeUnit.SECONDS));
            assertTrue(writer.isDegraded());
            assertEquals(1.0, registry.get("lake_audit_write_failed_total").counter().count());

            // 库恢复后下一个事件成功、降级标记清掉
            fail.set(false);
            assertTrue(writer.appendSync(row("e2", "auth.denied")));
            assertFalse(writer.isDegraded());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } finally {
            writer.shutdown();
        }
    }

    @Test
    void 批次中途失败时已写入的行不算失败() {
        LakeProperties properties = new LakeProperties();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditEventRow firstRow = row("e1", "auth.denied");
        AuditEventRow secondRow = row("e2", "auth.denied");
        AuditEventStore partialStore = new AuditEventStore(new JdbcTemplate(), properties) {
            @Override
            public InsertBatchResult insertBatchTracked(java.util.List<AuditEventRow> rows) {
                java.util.List<AuditEventRow> inserted = rows.stream()
                        .filter(item -> "e1".equals(item.eventId()))
                        .toList();
                if (inserted.size() == rows.size()) {
                    return new InsertBatchResult(inserted, null);
                }
                return new InsertBatchResult(inserted, new DataAccessResourceFailureException("db down"));
            }
        };
        AuditEventWriter writer = new AuditEventWriter(partialStore, properties, registry);
        writer.init();
        try {
            assertTrue(writer.appendSync(firstRow));
            assertFalse(writer.appendSync(secondRow));
            assertEquals(1.0, registry.get("lake_audit_written_total").counter().count());
            assertEquals(1.0, registry.get("lake_audit_write_failed_total").counter().count());
        } finally {
            writer.shutdown();
        }
    }

    @Test
    void file模式不入库() {
        LakeProperties properties = new LakeProperties();
        properties.getAudit().setStore("file");
        assertFalse(properties.getAudit().isEventStoreDb());
        AuditEventWriter writer = new AuditEventWriter(h2Store(properties), properties, new SimpleMeterRegistry());
        writer.init();
        assertFalse(writer.enabled());
        assertFalse(writer.append(row("e1", "query.execute")));
        assertFalse(writer.appendSync(row("e2", "auth.denied")));
        writer.shutdown();
    }
}
