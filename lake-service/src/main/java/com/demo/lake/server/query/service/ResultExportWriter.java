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
 */
public final class ResultExportWriter {

    /** .xlsx 的 MIME 类型 */
    public static final String CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    private static final int COLUMN_WIDTH_CHARS = 20;

    private ResultExportWriter() {
    }

    /**
     * @param result    查询结果（列定义 + 字符串化行）
     * @param sheetName 工作表名（只放安全字符，Excel 最多 31 字符）
     */
    public static byte[] toXlsx(
            QueryResult result,
            String sheetName) {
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
            workbook.write(output);
            return output.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("生成 Excel 失败", e);
        }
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
