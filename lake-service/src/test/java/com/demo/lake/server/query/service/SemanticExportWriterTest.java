package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Excel 导出：列名作表头、数值列写数字并加千分位、null 单元格留空。 */
class SemanticExportWriterTest {

    @Test
    void 导出xlsx包含表头与行值且null留空() throws Exception {
        QueryResult result = new QueryResult(
                List.of(new Column("dt", "date"), new Column("gmv", "decimal(38,2)")),
                List.of(List.of("2026-12-22", "123.45"), Arrays.asList("2026-12-21", null)),
                2, false, 12, null);

        byte[] bytes = SemanticExportWriter.toXlsx(result);

        assertTrue(bytes.length > 0);
        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(bytes))) {
            Sheet sheet = workbook.getSheetAt(0);
            assertEquals("dt", sheet.getRow(0).getCell(0).getStringCellValue());
            assertEquals("gmv", sheet.getRow(0).getCell(1).getStringCellValue());
            assertEquals("2026-12-22", sheet.getRow(1).getCell(0).getStringCellValue());
            assertEquals(123.45, sheet.getRow(1).getCell(1).getNumericCellValue());
            assertEquals("2026-12-21", sheet.getRow(2).getCell(0).getStringCellValue());
            assertNull(sheet.getRow(2).getCell(1), "null 单元格留空");
        }
    }
}
