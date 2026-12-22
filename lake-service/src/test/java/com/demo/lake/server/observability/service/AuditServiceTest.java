package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditEventWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AuditServiceTest {

    @Test
    void 审计只留指纹不泄露SQL原文() {
        AuditBuffer buffer = new AuditBuffer();
        AuditService auditService = new AuditService(buffer);
        String sql = "select * from gold_daily_revenue where dt = '2026-11-20'";

        auditService.record("query.execute", "operator", Map.of(
                "sql_fp", AuditService.fingerprint(sql), "rows", 42, "outcome", "success"));

        List<AuditEvent> events = buffer.recent(10);
        assertEquals(1, events.size());
        AuditEvent event = events.getFirst();
        assertEquals("query.execute", event.event());
        assertEquals("operator", event.actor());
        assertEquals("42", event.fields().get("rows"));
        assertEquals(16, event.fields().get("sql_fp").length());
        assertFalse(event.fields().toString().contains("gold_daily_revenue"));
        assertEquals(AuditService.fingerprint(sql), AuditService.fingerprint(sql));
        assertTrue(AuditService.fingerprint(null).equals("-"));
    }

    @Test
    void recordIfEnqueued在无库与入队成功与file和队列满时的返回值约定() {
        AuditBuffer buffer = new AuditBuffer();
        AuditService noWriter = new AuditService(buffer);
        String acceptedId = noWriter.recordIfEnqueued("report.query", "viewer",
                Map.of("outcome", "success"), null);
        assertTrue(acceptedId != null && !acceptedId.isBlank());
        assertEquals("report.query", buffer.recent(1).getFirst().event());

        LakeProperties dbProps = new LakeProperties();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuditEventWriter dbWriter = new AuditEventWriter(null, dbProps, registry);
        AuditService dbService = new AuditService(buffer, dbWriter);
        String enqueuedId = dbService.recordIfEnqueued("report.query", "viewer",
                Map.of("outcome", "success"), null);
        assertTrue(enqueuedId != null && !enqueuedId.isBlank(), "成功入队应返回 eventId");

        LakeProperties fileProps = new LakeProperties();
        fileProps.getAudit().setStore("file");
        AuditEventWriter fileWriter = new AuditEventWriter(null, fileProps, new SimpleMeterRegistry());
        AuditService fileService = new AuditService(buffer, fileWriter);
        assertEquals(null, fileService.recordIfEnqueued("report.query", "viewer",
                Map.of("outcome", "success"), null));
        assertEquals("report.query", buffer.recent(1).getFirst().event(), "未入队仍进内存缓冲");

        LakeProperties fullProps = new LakeProperties();
        fullProps.getAudit().setQueueCapacity(1);
        SimpleMeterRegistry fullRegistry = new SimpleMeterRegistry();
        AuditEventWriter fullWriter = new AuditEventWriter(null, fullProps, fullRegistry);
        assertTrue(fullWriter.append(row("fill", "query.execute")));
        AuditService fullService = new AuditService(buffer, fullWriter);
        assertEquals(null, fullService.recordIfEnqueued("report.query", "viewer",
                Map.of("outcome", "success"), null));
        assertEquals(1.0, fullRegistry.get("lake_audit_dropped_total").counter().count());
        assertEquals("report.query", buffer.recent(1).getFirst().event());
    }

    private static AuditEventRow row(
            String eventId,
            String event) {
        return new AuditEventRow(eventId, "chain-1", null, System.currentTimeMillis(), event, "viewer",
                "QUERY", "10.0.0.1", "trace-1", "success", null,
                AuditEventStore.canonicalJson(Map.of("event_id", eventId)), "chain-1", null, null, false);
    }

    @Test
    void 环形缓冲只保留最近N条() {
        AuditBuffer buffer = new AuditBuffer();
        AuditService auditService = new AuditService(buffer);
        for (int i = 0; i < 205; i++) {
            auditService.record("event." + i, "tester", Map.of("i", i));
        }
        List<AuditEvent> events = buffer.recent(500);
        assertEquals(200, events.size());
        // 时间倒序：最新的在前
        assertEquals("event.204", events.getFirst().event());
        assertEquals("event.5", events.get(199).event());
    }
}
