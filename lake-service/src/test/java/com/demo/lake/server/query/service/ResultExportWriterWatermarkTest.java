package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import org.apache.poi.ss.usermodel.DataFormatter;
import org.apache.poi.ss.usermodel.HorizontalAlignment;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 导出水印（PRD Q7）与金额格式：普通视图可见的工作表背景水印与顶部横幅、页眉/页脚、文档属性、
 * 隐藏溯源表；金额/小数列带千分位并右对齐，整数列只右对齐不加千分位。
 */
class ResultExportWriterWatermarkTest {

    private static final DataFormatter FORMATTER = new DataFormatter(Locale.US);

    private static QueryResult sample() {
        return new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(18,2)")),
                List.of(List.of("2026-12-22", "123.45")),
                1, false, 12, null);
    }

    @Test
    void 带水印导出保留数据并写入四层溯源信息() throws Exception {
        ResultExportWriter.Watermark watermark = new ResultExportWriter.Watermark(
                "viewer", "approver", "approval-123", "20261228T030000Z", "fp-abc", "机密 & 内部数据");
        byte[] bytes = ResultExportWriter.toXlsx(sample(), "query", watermark);

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            var sheet = workbook.getSheetAt(0);
            String banner = sheet.getRow(0).getCell(0).getStringCellValue();
            assertTrue(banner.contains("机密 & 内部数据"), "可见横幅要含机密提示");
            assertTrue(banner.contains("viewer"), "可见横幅要含导出人");
            assertTrue(banner.contains("approver"), "可见横幅要含审批人");
            assertTrue(banner.contains("approval-123"), "可见横幅要含审批单号");
            assertTrue(banner.contains("fp-abc"), "可见横幅要含请求指纹");
            assertEquals("A1:B1", sheet.getMergedRegion(0).formatAsString(), "横幅合并整行");
            assertEquals(1, sheet.getNumMergedRegions());
            assertTrue(sheet.getCTWorksheet().isSetPicture(), "普通视图要有工作表背景水印");
            assertFalse(workbook.getAllPictures().isEmpty(), "背景水印 PNG 要写入包内");
            var bannerStyle = sheet.getRow(0).getCell(0).getCellStyle();
            assertTrue(workbook.getFontAt(bannerStyle.getFontIndex()).getBold(), "横幅加粗");

            assertEquals("dt", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals("gmv", sheet.getRow(1).getCell(1).getStringCellValue());
            assertEquals("2026-12-22", sheet.getRow(2).getCell(0).getStringCellValue());
            assertEquals(123.45, sheet.getRow(2).getCell(1).getNumericCellValue());

            String header = sheet.getHeader().getCenter();
            assertTrue(header.contains("viewer"), "页眉要含导出人");
            assertTrue(header.contains("approver"), "页眉要含审批人");
            assertTrue(header.contains("approval-123"), "页眉要含审批单号");
            assertTrue(header.contains("机密 && 内部数据"), "页眉里的 & 要转义");
            assertTrue(header.contains("fp-abc"), "页眉要含请求指纹");
            assertTrue(sheet.getFooter().getRight().contains("approval-123"));
            assertTrue(sheet.getFooter().getRight().contains("fp-abc"));

            var core = workbook.getProperties().getCoreProperties();
            assertEquals("viewer", core.getCreator());
            assertTrue(core.getKeywords().contains("approval=approval-123"));
            assertTrue(core.getDescription().contains("fp-abc"));

            assertEquals(2, workbook.getNumberOfSheets());
            assertEquals("__watermark", workbook.getSheetName(1));
            assertTrue(workbook.isSheetHidden(1));
            var hidden = workbook.getSheetAt(1);
            assertEquals("approval-123", hidden.getRow(4).getCell(1).getStringCellValue());
            assertEquals("fp-abc", hidden.getRow(6).getCell(1).getStringCellValue());
        }
    }

    @Test
    void 金额列带千分位右对齐而整数列不加千分位() throws Exception {
        QueryResult result = new QueryResult(
                List.of(new Column("dt", "date"), new Column("order_cnt", "bigint"),
                        new Column("gmv", "decimal(18,2)"), new Column("note", "varchar")),
                List.of(List.of("2026-12-22", "1234567", "1234567.8", "ok"),
                        List.of("2026-12-21", "0", "98765432101234567890123456.78", "big")),
                2, false, 12, null);
        byte[] bytes = ResultExportWriter.toXlsx(result, "query");

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            var sheet = workbook.getSheetAt(0);
            assertEquals("order_cnt", sheet.getRow(0).getCell(1).getStringCellValue());
            assertEquals(HorizontalAlignment.RIGHT, sheet.getRow(0).getCell(1).getCellStyle().getAlignment());
            assertEquals(HorizontalAlignment.LEFT, sheet.getRow(0).getCell(0).getCellStyle().getAlignment());

            // 订单数这类整数列只右对齐，不能加千分位
            var cnt = sheet.getRow(1).getCell(1);
            assertEquals("General", cnt.getCellStyle().getDataFormatString());
            assertEquals(HorizontalAlignment.RIGHT, cnt.getCellStyle().getAlignment());
            assertEquals(1234567, cnt.getNumericCellValue());
            assertEquals("1234567", FORMATTER.formatCellValue(cnt));

            var gmv = sheet.getRow(1).getCell(2);
            assertEquals("#,##0.00", gmv.getCellStyle().getDataFormatString());
            assertEquals(1234567.8, gmv.getNumericCellValue());
            assertEquals("1,234,567.80", FORMATTER.formatCellValue(gmv));
            assertEquals(HorizontalAlignment.RIGHT, gmv.getCellStyle().getAlignment());

            // 超 double 精度的 DECIMAL 退化为带千分位的字符串，右对齐且不丢精度
            var huge = sheet.getRow(2).getCell(2);
            assertEquals("98,765,432,101,234,567,890,123,456.78", huge.getStringCellValue());
            assertEquals(HorizontalAlignment.RIGHT, huge.getCellStyle().getAlignment());

            var note = sheet.getRow(1).getCell(3);
            assertEquals("ok", note.getStringCellValue());
            assertEquals(HorizontalAlignment.LEFT, note.getCellStyle().getAlignment());
        }
    }

    @Test
    void 无水印导出仍是单表且无页眉() throws Exception {
        byte[] bytes = ResultExportWriter.toXlsx(sample(), "query");

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            assertEquals(1, workbook.getNumberOfSheets());
            assertEquals("dt", workbook.getSheetAt(0).getRow(0).getCell(0).getStringCellValue());
            assertEquals("", workbook.getSheetAt(0).getHeader().getCenter());
            assertFalse(workbook.isSheetHidden(0));
            assertEquals(0, workbook.getSheetAt(0).getNumMergedRegions());
            assertFalse(workbook.getSheetAt(0).getCTWorksheet().isSetPicture(), "无水印不写背景图");
        }
    }
}
