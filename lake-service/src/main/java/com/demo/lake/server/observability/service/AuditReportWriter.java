package com.demo.lake.server.observability.service;

import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditReportRequest;
import com.demo.lake.server.observability.model.AuditReportView;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellStyle;
import org.apache.poi.ss.usermodel.Font;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 合规报告渲染：把 {@link AuditReportView} 写成 json / html / xlsx。
 *
 * <p>只输出审计元信息，绝不读原文保险箱、不写 SQL 原文，避免报告二次扩散；
 * HTML 侧所有动态值都做转义，Excel 侧按字符串写入避免精度丢失。</p>
 */
public final class AuditReportWriter {

    public static final String JSON_CONTENT_TYPE = "application/json;charset=UTF-8";
    public static final String HTML_CONTENT_TYPE = "text/html;charset=UTF-8";
    public static final String XLSX_CONTENT_TYPE =
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int COLUMN_WIDTH_CHARS = 20;

    private AuditReportWriter() {
    }

    public static String contentType(String format) {
        return switch (format) {
            case AuditReportRequest.FORMAT_HTML -> HTML_CONTENT_TYPE;
            case AuditReportRequest.FORMAT_XLSX -> XLSX_CONTENT_TYPE;
            default -> JSON_CONTENT_TYPE;
        };
    }

    public static String extension(String format) {
        return switch (format) {
            case AuditReportRequest.FORMAT_HTML -> "html";
            case AuditReportRequest.FORMAT_XLSX -> "xlsx";
            default -> "json";
        };
    }

    public static byte[] render(AuditReportView view, String format) {
        return switch (format) {
            case AuditReportRequest.FORMAT_HTML -> toHtml(view).getBytes(StandardCharsets.UTF_8);
            case AuditReportRequest.FORMAT_XLSX -> toXlsx(view);
            default -> toJson(view);
        };
    }

    private static byte[] toJson(AuditReportView view) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("from", view.from().toString());
        payload.put("to", view.to().toString());
        payload.put("truncated", view.truncated());
        if (view.includeEvents()) {
            payload.put("events", view.events().stream()
                    .map(AuditReportWriter::eventMap).toList());
        }
        if (view.includeVerify()) {
            payload.put("verify", view.verify() == null ? null : verifyMap(view.verify()));
        }
        if (view.includeTextAccess()) {
            payload.put("textAccess", view.textAccess().stream()
                    .map(AuditReportWriter::textAccessMap).toList());
        }
        return JSON.writeValueAsBytes(payload);
    }

    private static Map<String, Object> eventMap(AuditReportView.EventRow row) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("at", row.at());
        map.put("event", row.event());
        map.put("actor", row.actor());
        map.put("roles", row.roles());
        map.put("outcome", row.outcome());
        map.put("sql_fp", row.sqlFp());
        map.put("event_id", row.eventId());
        map.put("client_ip", row.clientIp());
        map.put("request_id", row.requestId());
        return map;
    }

    private static Map<String, Object> verifyMap(AuditChainVerifyView verify) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("ok", verify.ok());
        map.put("chainsChecked", verify.chainsChecked());
        map.put("rowsChecked", verify.rowsChecked());
        map.put("chainId", verify.chainId());
        map.put("seq", verify.seq());
        map.put("expectedHash", verify.expectedHash());
        map.put("actualHash", verify.actualHash());
        map.put("reason", verify.reason());
        return map;
    }

    private static Map<String, Object> textAccessMap(AuditReportView.TextAccessRow row) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("at", row.at());
        map.put("event_id", row.eventId());
        map.put("actor", row.actor());
        map.put("reason", row.reason());
        map.put("client_ip", row.clientIp());
        map.put("redacted", row.redacted());
        map.put("key_id", row.keyId());
        return map;
    }

    private static String toHtml(AuditReportView view) {
        StringBuilder html = new StringBuilder();
        html.append("<!doctype html><html lang=\"zh\"><head><meta charset=\"utf-8\">")
                .append("<title>合规报告 ").append(esc(view.from().toString()))
                .append(" ~ ").append(esc(view.to().toString())).append("</title>")
                .append("<style>body{font-family:system-ui,sans-serif;margin:24px;color:#222}")
                .append("h1{font-size:20px}h2{font-size:15px;margin-top:24px}")
                .append("table{border-collapse:collapse;width:100%;font-size:12px}")
                .append("th,td{border:1px solid #ddd;padding:5px 7px;text-align:left}")
                .append("th{background:#f4f6f8}.meta{color:#666;font-size:12px}")
                .append("</style></head><body>")
                .append("<h1>合规报告</h1>")
                .append("<p class=\"meta\">窗口（UTC）：").append(esc(view.from().toString()))
                .append(" ~ ").append(esc(view.to().toString()))
                .append(" · 明细章节截断：").append(view.truncated() ? "是" : "否")
                .append(" · 不含 SQL 原文</p>");

        if (view.includeEvents()) {
            html.append("<h2>审计事件明细</h2><table><thead><tr>")
                    .append("<th>时间</th><th>动作</th><th>身份</th><th>角色</th>")
                    .append("<th>结果</th><th>SQL 指纹</th><th>事件 ID</th><th>客户端 IP</th>")
                    .append("</tr></thead><tbody>");
            for (AuditReportView.EventRow row : view.events()) {
                html.append("<tr>")
                        .append(td(row.at())).append(td(row.event())).append(td(row.actor()))
                        .append(td(row.roles())).append(td(row.outcome())).append(td(row.sqlFp()))
                        .append(td(row.eventId())).append(td(row.clientIp()))
                        .append("</tr>");
            }
            html.append("</tbody></table>");
        }
        if (view.includeVerify()) {
            html.append("<h2>哈希链校验结果</h2><table><tbody>");
            AuditChainVerifyView verify = view.verify();
            if (verify != null) {
                html.append(kv("ok", String.valueOf(verify.ok())))
                        .append(kv("chainsChecked", String.valueOf(verify.chainsChecked())))
                        .append(kv("rowsChecked", String.valueOf(verify.rowsChecked())))
                        .append(kv("chainId", verify.chainId()))
                        .append(kv("seq", verify.seq() == null ? null : String.valueOf(verify.seq())))
                        .append(kv("reason", verify.reason()))
                        .append(kv("expectedHash", verify.expectedHash()))
                        .append(kv("actualHash", verify.actualHash()));
            }
            html.append("</tbody></table>");
        }
        if (view.includeTextAccess()) {
            html.append("<h2>原文访问记录（仅元信息，不含 SQL）</h2><table><thead><tr>")
                    .append("<th>时间</th><th>事件 ID</th><th>调阅人</th><th>理由</th>")
                    .append("<th>客户端 IP</th><th>已脱敏</th><th>密钥 ID</th>")
                    .append("</tr></thead><tbody>");
            for (AuditReportView.TextAccessRow row : view.textAccess()) {
                html.append("<tr>")
                        .append(td(row.at())).append(td(row.eventId())).append(td(row.actor()))
                        .append(td(row.reason())).append(td(row.clientIp()))
                        .append(td(row.redacted())).append(td(row.keyId()))
                        .append("</tr>");
            }
            html.append("</tbody></table>");
        }
        return html.append("</body></html>").toString();
    }

    private static String kv(String key, String value) {
        return "<tr><th>" + esc(key) + "</th>" + td(value) + "</tr>";
    }

    private static String td(String value) {
        return "<td>" + esc(value == null ? "—" : value) + "</td>";
    }

    private static String esc(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&#39;");
    }

    private static byte[] toXlsx(AuditReportView view) {
        try (XSSFWorkbook workbook = new XSSFWorkbook();
             ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            CellStyle headerStyle = workbook.createCellStyle();
            Font headerFont = workbook.createFont();
            headerFont.setBold(true);
            headerStyle.setFont(headerFont);

            if (view.includeEvents()) {
                writeSheet(workbook, headerStyle, "审计事件",
                        List.of("时间", "动作", "身份", "角色", "结果", "SQL 指纹", "事件 ID", "客户端 IP"),
                        view.events().stream().map(row -> Arrays.asList(
                                row.at(), row.event(), row.actor(), row.roles(), row.outcome(),
                                row.sqlFp(), row.eventId(), row.clientIp())).toList());
            }
            if (view.includeVerify()) {
                AuditChainVerifyView verify = view.verify();
                List<List<String>> rows = verify == null ? List.of() : List.of(
                        List.of("ok", String.valueOf(verify.ok())),
                        List.of("chainsChecked", String.valueOf(verify.chainsChecked())),
                        List.of("rowsChecked", String.valueOf(verify.rowsChecked())),
                        List.of("chainId", nullToEmpty(verify.chainId())),
                        List.of("seq", verify.seq() == null ? "" : String.valueOf(verify.seq())),
                        List.of("reason", nullToEmpty(verify.reason())),
                        List.of("expectedHash", nullToEmpty(verify.expectedHash())),
                        List.of("actualHash", nullToEmpty(verify.actualHash())));
                writeSheet(workbook, headerStyle, "哈希链校验结果", List.of("字段", "值"), rows);
            }
            if (view.includeTextAccess()) {
                writeSheet(workbook, headerStyle, "原文访问记录",
                        List.of("时间", "事件 ID", "调阅人", "理由", "客户端 IP", "已脱敏", "密钥 ID"),
                        view.textAccess().stream().map(row -> Arrays.asList(
                                row.at(), row.eventId(), row.actor(), row.reason(),
                                row.clientIp(), row.redacted(), row.keyId())).toList());
            }
            workbook.write(output);
            return output.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("生成 Excel 报告失败", e);
        }
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    private static void writeSheet(
            XSSFWorkbook workbook,
            CellStyle headerStyle,
            String name,
            List<String> headers,
            List<List<String>> rows) {
        Sheet sheet = workbook.createSheet(name);
        Row header = sheet.createRow(0);
        for (int i = 0; i < headers.size(); i++) {
            Cell cell = header.createCell(i);
            cell.setCellValue(headers.get(i));
            cell.setCellStyle(headerStyle);
            sheet.setColumnWidth(i, COLUMN_WIDTH_CHARS * 256);
        }
        for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
            Row row = sheet.createRow(rowIndex + 1);
            List<String> values = rows.get(rowIndex);
            for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
                String value = values.get(columnIndex);
                if (value != null) {
                    row.createCell(columnIndex).setCellValue(value);
                }
            }
        }
    }

    /**
     * 章节清单，供接口审计与前端校验对齐。缺省或空列表表示全部章节；
     * 任一未知章节直接抛 {@link IllegalArgumentException}，不再静默丢弃。
     */
    public static List<String> resolvedParts(AuditReportRequest request) {
        List<String> parts = request.parts() == null || request.parts().isEmpty()
                ? AuditReportRequest.ALL_PARTS : request.parts();
        List<String> out = new ArrayList<>();
        for (String part : parts) {
            if (part == null || !AuditReportRequest.ALL_PARTS.contains(part)) {
                throw new IllegalArgumentException("非法报告章节: " + part);
            }
            if (!out.contains(part)) {
                out.add(part);
            }
        }
        return List.copyOf(out);
    }
}
