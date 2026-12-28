package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 导出水印（PRD Q7）：可见页眉/页脚、文档属性、隐藏溯源表，且不破坏数据首行列名与行值。 */
class ResultExportWriterWatermarkTest {

    private static QueryResult sample() {
        return new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(18,2)")),
                List.of(List.of("2026-12-22", "123.45")),
                1, false, 12, null);
    }

    @Test
    void 带水印导出保留数据并写入三层溯源信息() throws Exception {
        ResultExportWriter.Watermark watermark = new ResultExportWriter.Watermark(
                "viewer", "approver", "approval-123", "20261228T030000Z", "fp-abc", "机密 & 内部数据");
        byte[] bytes = ResultExportWriter.toXlsx(sample(), "query", watermark);

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            var sheet = workbook.getSheetAt(0);
            assertEquals("dt", sheet.getRow(0).getCell(0).getStringCellValue());
            assertEquals("2026-12-22", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals("123.45", sheet.getRow(1).getCell(1).getStringCellValue());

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
    void 无水印导出仍是单表且无页眉() throws Exception {
        byte[] bytes = ResultExportWriter.toXlsx(sample(), "query");

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            assertEquals(1, workbook.getNumberOfSheets());
            assertEquals("dt", workbook.getSheetAt(0).getRow(0).getCell(0).getStringCellValue());
            assertEquals("", workbook.getSheetAt(0).getHeader().getCenter());
            assertFalse(workbook.isSheetHidden(0));
        }
    }
}
