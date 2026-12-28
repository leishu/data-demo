package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellStyle;
import org.apache.poi.ss.usermodel.Font;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;

/**
 * 把查询结果写成 Excel（.xlsx）：首行是列名，之后按行写单元格值。
 *
 * <p>值按字符串原样写入（服务端返回的 DECIMAL/DATE 已经是字符串），不在导出时转数值，
 * 避免 DECIMAL(38,2) 之类的精度在 double 里丢位；null 单元格留空。语义查询与即席查询共用这一份实现。</p>
 *
 * <p>带 {@link Watermark} 时额外写入三层溯源标识（PRD Q7）：数据页眉/页脚的可见水印、
 * 文档核心属性、以及最后一张隐藏的 {@code __watermark} 溯源表。数据首行列名与行值不受影响。</p>
 */
public final class ResultExportWriter {

    /** .xlsx 的 MIME 类型 */
    public static final String CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    private static final int COLUMN_WIDTH_CHARS = 20;
    private static final String WATERMARK_SHEET = "__watermark";

    private ResultExportWriter() {
    }

    /** 导出溯源水印（PRD Q7）：谁导出、谁批准、哪张审批单、何时、对应哪个请求指纹。 */
    public record Watermark(
            String actor,
            String approver,
            String approvalId,
            String exportedAtUtc,
            String requestFp,
            String notice) {
    }

    /**
     * @param result    查询结果（列定义 + 字符串化行）
     * @param sheetName 工作表名（只放安全字符，Excel 最多 31 字符）
     */
    public static byte[] toXlsx(
            QueryResult result,
            String sheetName) {
        return toXlsx(result, sheetName, null);
    }

    /** 带合规水印导出；{@code watermark == null} 时与无参版本完全一致。 */
    public static byte[] toXlsx(
            QueryResult result,
            String sheetName,
            Watermark watermark) {
        try (XSSFWorkbook workbook = new XSSFWorkbook();
             ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            Sheet sheet = workbook.createSheet(safeSheetName(sheetName));
            CellStyle headerStyle = workbook.createCellStyle();
            Font headerFont = workbook.createFont();
            headerFont.setBold(true);
            headerStyle.setFont(headerFont);

            List<Column> columns = result.columns();
            Row header = sheet.createRow(0);
            for (int i = 0; i < columns.size(); i++) {
                Cell cell = header.createCell(i);
                cell.setCellValue(columns.get(i).name());
                cell.setCellStyle(headerStyle);
                sheet.setColumnWidth(i, COLUMN_WIDTH_CHARS * 256);
            }
            List<List<String>> rows = result.rows();
            for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
                Row row = sheet.createRow(rowIndex + 1);
                List<String> values = rows.get(rowIndex);
                for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
                    String value = values.get(columnIndex);
                    if (value == null) {
                        continue;
                    }
                    row.createCell(columnIndex).setCellValue(value);
                }
            }
            if (watermark != null) {
                applyWatermark(workbook, sheet, result, watermark);
            }
            workbook.write(output);
            return output.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("生成 Excel 失败", e);
        }
    }

    private static void applyWatermark(
            XSSFWorkbook workbook,
            Sheet sheet,
            QueryResult result,
            Watermark watermark) {
        String actor = empty(watermark.actor());
        String approver = empty(watermark.approver());
        String approvalId = empty(watermark.approvalId());
        String exportedAt = empty(watermark.exportedAtUtc());
        String notice = empty(watermark.notice());
        String requestFp = empty(watermark.requestFp());
        String stamp = notice + " | 导出人: " + actor + " | 审批人: " + approver
                + " | 审批单: " + approvalId + " | 请求指纹: " + requestFp
                + " | " + exportedAt + " UTC";

        // 打印/页面预览时可见的水印；Excel 页眉最多 255 字符，& 是它的格式控制码需转义
        String printable = escapeHeader(stamp);
        if (printable.length() <= 240) {
            sheet.getHeader().setCenter(printable);
            sheet.getFooter().setRight(printable);
        } else {
            sheet.getHeader().setCenter(printable.substring(0, 240));
            sheet.getFooter().setRight(printable.substring(0, 240));
        }

        var core = workbook.getProperties().getCoreProperties();
        core.setCreator(actor);
        core.setTitle("Lakehouse 授权导出 " + approvalId);
        core.setSubjectProperty(notice);
        core.setKeywords("approval=" + approvalId + ";actor=" + actor
                + ";approver=" + approver + ";fp=" + requestFp);
        core.setDescription(stamp + ";request_fp=" + requestFp
                + ";rows=" + result.rows().size() + ";columns=" + result.columns().size());

        // 隐藏溯源表：即使页眉被删，仍可从文件里还原导出人、审批单与请求指纹
        Sheet hidden = workbook.createSheet(WATERMARK_SHEET);
        hidden.createRow(0).createCell(0).setCellValue("field");
        hidden.getRow(0).createCell(1).setCellValue("value");
        String[][] entries = {
                {"notice", notice},
                {"actor", actor},
                {"approver", approver},
                {"approval_id", approvalId},
                {"exported_at_utc", exportedAt},
                {"request_fp", requestFp},
                {"rows", String.valueOf(result.rows().size())},
                {"columns", String.valueOf(result.columns().size())}
        };
        for (int i = 0; i < entries.length; i++) {
            Row row = hidden.createRow(i + 1);
            row.createCell(0).setCellValue(entries[i][0]);
            row.createCell(1).setCellValue(entries[i][1]);
        }
        hidden.setColumnWidth(0, 20 * 256);
        hidden.setColumnWidth(1, 80 * 256);
        workbook.setSheetHidden(workbook.getSheetIndex(hidden), true);
    }

    /** 防 Excel 页眉里的 & 被当成格式控制码。 */
    private static String escapeHeader(String value) {
        return value == null ? "" : value.replace("&", "&&");
    }

    private static String empty(String value) {
        return value == null ? "" : value;
    }

    private static String safeSheetName(String raw) {
        if (raw == null || raw.isBlank()) {
            return "query";
        }
        String cleaned = raw.replaceAll("[\\\\/?*\\[\\]:]", "_").trim();
        if (cleaned.isEmpty()) {
            return "query";
        }
        return cleaned.length() <= 31 ? cleaned : cleaned.substring(0, 31);
    }
}
