package com.demo.lake.server.observability.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditCursor;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.model.AuditReportRequest;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayInputStream;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AuditReportServiceTest {

    private static final long BASE_MS = LocalDate.of(2026, 12, 1)
            .atStartOfDay(java.time.ZoneOffset.UTC).toInstant().toEpochMilli();

    @Test
    void 导出三章节并留痕且不含SQL原文() {
        List<Map<String, Object>> recorded = new ArrayList<>();
        FakeStore store = new FakeStore(List.of(
                row("ev-1", "query.execute", "success",
                        Map.of("event_id", "ev-1", "sql_fp", "a1b2c3d4")),
                row("ev-2", "audit.text_access", "success",
                        Map.of("event_id", "ev-2", "reason", "compliance-review",
                                "client_ip", "10.0.0.1", "redacted", "true", "key_id", "v1",
                                "sql", "SELECT * FROM secret"))));
        AuditReportService service = service(store, recorded);

        AuditReportService.RenderedReport report = service.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 7),
                        null, "json"),
                "auditor", AuditContext.system()).block();

        String json = new String(report.body(), java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(json.contains("\"events\""));
        assertTrue(json.contains("\"verify\""));
        assertTrue(json.contains("\"textAccess\""));
        assertTrue(json.contains("compliance-review"));
        assertFalse(json.contains("SELECT * FROM secret"));
        assertFalse(report.truncated());
        assertEquals("compliance-report-2026-12-01-2026-12-07.json", report.filename());
        assertEquals("application/json;charset=UTF-8", report.contentType());
        assertEquals(1, recorded.size());
        assertEquals("audit.report.export", recorded.getFirst().get("event"));
        assertEquals("auditor", recorded.getFirst().get("actor"));
        assertEquals("json", recorded.getFirst().get("fields") instanceof Map<?, ?> fields
                ? fields.get("format") : null);
    }

    @Test
    void html转义与xlsx三张工作表() {
        FakeStore store = new FakeStore(List.of(
                row("ev-1", "query.execute", "success",
                        Map.of("event_id", "ev-1")),
                row("ev-2", "audit.text_access", "success",
                        Map.of("event_id", "ev-2", "reason", "<script>alert(1)</script>"))));
        AuditReportService service = service(store, new ArrayList<>());

        AuditReportService.RenderedReport html = service.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 2),
                        List.of("events", "textAccess"), "html"),
                "auditor", AuditContext.system()).block();
        String text = new String(html.body(), java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(text.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assertFalse(text.contains("<script>alert(1)</script>"));
        assertFalse(text.contains("哈希链校验结果"));

        AuditReportService.RenderedReport xlsx = service.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 2),
                        null, "xlsx"),
                "auditor", AuditContext.system()).block();
        try (Workbook workbook = new XSSFWorkbook(new ByteArrayInputStream(xlsx.body()))) {
            assertEquals(3, workbook.getNumberOfSheets());
            Sheet events = workbook.getSheet("审计事件");
            assertEquals("ev-1", events.getRow(1).getCell(6).getStringCellValue());
            assertEquals("哈希链校验结果", workbook.getSheetName(1));
            assertEquals("原文访问记录", workbook.getSheetName(2));
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void 长窗口按页上限分段查询并标记截断() {
        FakeStore store = new FakeStore(List.of(row("ev-1", "query.execute", "success", Map.of())));
        AuditReportService service = service(store, new ArrayList<>());

        AuditReportService.RenderedReport report = service.export(
                new AuditReportRequest(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 12, 1),
                        List.of("events"), "json"),
                "auditor", AuditContext.system()).block();

        // 335 天按 90 天上限至少分 4 段；全文段都命中同一条模拟行
        assertTrue(store.queryCount >= 4);
        assertFalse(report.truncated());
    }


    @Test
    void 事件明细或原文访问记录超过五千行都会标记截断() {
        List<AuditEventRow> manyEvents = new ArrayList<>();
        for (int i = 0; i < 5001; i++) {
            manyEvents.add(row("ev-e-" + i, "query.execute", "success", Map.of()));
        }
        FakeStore eventStore = new FakeStore(manyEvents);
        List<Map<String, Object>> recorded = new ArrayList<>();
        AuditReportService eventService = service(eventStore, recorded);

        AuditReportService.RenderedReport eventsReport = eventService.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 1),
                        List.of("events"), "json"),
                "auditor", AuditContext.system()).block();

        assertTrue(eventsReport.truncated());
        assertTrue(new String(eventsReport.body(), java.nio.charset.StandardCharsets.UTF_8)
                .contains("\"truncated\":true"));
        assertEquals("true", ((Map<?, ?>) recorded.getFirst().get("fields")).get("truncated"));
        assertEquals("true", ((Map<?, ?>) recorded.getFirst().get("fields")).get("events_truncated"));

        List<AuditEventRow> manyText = new ArrayList<>();
        manyText.add(row("ev-q-1", "query.execute", "success", Map.of()));
        for (int i = 0; i < 5001; i++) {
            manyText.add(row("ev-t-" + i, "audit.text_access", "success",
                    Map.of("event_id", "ev-t-" + i, "reason", "compliance-review")));
        }
        FakeStore textStore = new FakeStore(manyText);
        List<Map<String, Object>> textRecorded = new ArrayList<>();
        AuditReportService textService = service(textStore, textRecorded);

        AuditReportService.RenderedReport textReport = textService.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 1),
                        List.of("textAccess"), "json"),
                "auditor", AuditContext.system()).block();

        assertTrue(textReport.truncated(), "原文访问记录超过 5000 行同样要标截断");
        assertEquals("true", ((Map<?, ?>) textRecorded.getFirst().get("fields")).get("truncated"));
        assertEquals("true", ((Map<?, ?>) textRecorded.getFirst().get("fields"))
                .get("text_access_truncated"));
        assertEquals("false", ((Map<?, ?>) textRecorded.getFirst().get("fields"))
                .get("events_truncated"));
    }

    @Test
    void 章节混入非法值与格式前后空白被正确校验() {
        AuditReportService service = service(new FakeStore(List.of()), new ArrayList<>());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, assertThrows(ApiException.class, () -> service.export(
                new AuditReportRequest(null, null, List.of("events", "unknown"), "json"),
                "auditor", AuditContext.system()).block()).code());
        AuditReportService.RenderedReport ok = service.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 1),
                        List.of("events", "events"), " JSON "),
                "auditor", AuditContext.system()).block();
        assertTrue(ok.filename().endsWith(".json"));
        assertFalse(ok.truncated());
    }

    @Test
    void 参数越界与非法章节格式返回明确错误码() {
        AuditReportService service = service(new FakeStore(List.of()), new ArrayList<>());
        assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE, assertThrows(ApiException.class, () -> service.export(
                new AuditReportRequest(LocalDate.of(2026, 12, 9), LocalDate.of(2026, 12, 1),
                        null, "json"), "auditor", AuditContext.system()).block()).code());
        assertEquals(ErrorCode.AUDIT_RANGE_TOO_WIDE, assertThrows(ApiException.class, () -> service.export(
                new AuditReportRequest(LocalDate.of(2025, 1, 1), LocalDate.of(2026, 12, 1),
                        null, "json"), "auditor", AuditContext.system()).block()).code());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, assertThrows(ApiException.class, () -> service.export(
                new AuditReportRequest(null, null, List.of("unknown"), "json"),
                "auditor", AuditContext.system()).block()).code());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, assertThrows(ApiException.class, () -> service.export(
                new AuditReportRequest(null, null, null, "csv"),
                "auditor", AuditContext.system()).block()).code());
    }

    private static AuditEventRow row(
            String eventId,
            String event,
            String outcome,
            Map<String, String> fields) {
        return new AuditEventRow(eventId, "chain-1", 1L, BASE_MS, event, "auditor",
                "AUDITOR", "10.0.0.1", "req-1", outcome, "fp1234567890abcdef",
                AuditEventStore.canonicalJson(fields), "svc-01", null, null, false);
    }

    private static AuditReportService service(FakeStore store, List<Map<String, Object>> recorded) {
        LakeProperties properties = new LakeProperties();
        AuditChainService chain = new AuditChainService(store) {
            @Override
            public AuditChainVerifyView verify(LocalDate from, LocalDate to) {
                return AuditChainVerifyView.continuous(2, 1482);
            }
        };
        AuditService auditService = new AuditService(new AuditBuffer()) {
            @Override
            public String record(
                    String event,
                    String actor,
                    Map<String, Object> fields,
                    AuditContext context) {
                recorded.add(Map.of("event", event, "actor", actor, "fields", fields));
                return "ev-report";
            }
        };
        return new AuditReportService(store, chain, auditService, properties, Schedulers.immediate());
    }

    private static class FakeStore extends AuditEventStore {
        private final List<AuditEventRow> rows;
        private int queryCount;

        private FakeStore(List<AuditEventRow> rows) {
            super(null, new LakeProperties());
            this.rows = rows;
        }

        @Override
        public List<AuditEventRow> query(
                AuditQueryRequest request,
                AuditCursor cursor,
                Long fromMs,
                Long toMs,
                int limit) {
            queryCount += 1;
            List<AuditEventRow> out = new ArrayList<>();
            for (AuditEventRow row : rows) {
                if (request.event() == null || request.event().equals(row.event())) {
                    out.add(row);
                }
            }
            return out.size() > limit ? out.subList(0, limit) : out;
        }
    }
}
