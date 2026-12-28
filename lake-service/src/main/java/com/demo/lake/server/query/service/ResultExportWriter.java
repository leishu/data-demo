package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellStyle;
import org.apache.poi.ss.usermodel.FillPatternType;
import org.apache.poi.ss.usermodel.Font;
import org.apache.poi.ss.usermodel.HorizontalAlignment;
import org.apache.poi.ss.usermodel.IndexedColors;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.VerticalAlignment;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.util.CellRangeAddress;
import org.apache.poi.xssf.usermodel.XSSFPictureData;
import org.apache.poi.xssf.usermodel.XSSFRelation;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * 把查询结果写成 Excel（.xlsx）：首行是列名，之后按行写单元格值。
 *
 * <p>数值类型列（与前端 {@code isNumericType} 同口径）都按数字单元格右对齐，但只有小数/金额列
 * （DECIMAL/DOUBLE/FLOAT 等）套千分位格式（{@code #,##0.00} 按列内最大小数位扩展）；整数列
 * （订单数、行数这类计数）只右对齐、不加千分位。超过 double 精确范围的小数退化为带千分位的
 * 字符串并右对齐，避免精度丢位；整数超精度退化为原样数字字符串。无法解析为数字的值原样字符串
 * 写出。null 单元格留空。语义查询与即席查询共用这一份实现。</p>
 *
 * <p>带 {@link Watermark} 时写入多层溯源标识（PRD Q7）：工作表背景的斜向平铺水印（Excel/WPS
 * 普通视图直接可见）、顶部高对比水印横幅行、打印/页面预览时的页眉页脚、文档核心属性、
 * 以及最后一张隐藏的 {@code __watermark} 溯源表。</p>
 */
public final class ResultExportWriter {

    /** .xlsx 的 MIME 类型 */
    public static final String CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

    private static final int COLUMN_WIDTH_CHARS = 20;
    private static final String WATERMARK_SHEET = "__watermark";
    private static final Pattern NUMERIC_TYPE = Pattern.compile(
            "^(bigint|integer|int|smallint|tinyint|double|real|decimal|numeric|float)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern INTEGER_TYPE = Pattern.compile(
            "^(bigint|integer|int|smallint|tinyint)", Pattern.CASE_INSENSITIVE);
    /** double 能精确表示的最大有效十进制位数 */
    private static final int SAFE_SIGNIFICANT_DIGITS = 15;
    private static final int MAX_DECIMALS = 8;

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

    /** 带合规水印导出；{@code watermark == null} 时数据区从首行开始且无水印。 */
    public static byte[] toXlsx(
            QueryResult result,
            String sheetName,
            Watermark watermark) {
        try (XSSFWorkbook workbook = new XSSFWorkbook();
             ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            XSSFSheet sheet = workbook.createSheet(safeSheetName(sheetName));
            List<Column> columns = result.columns();
            List<List<String>> rows = result.rows();
            String stamp = watermark == null ? null : watermarkStamp(watermark, result);

            int dataStartRow = stamp == null ? 0 : 1;
            int headerRowIndex = dataStartRow;
            int firstDataRow = dataStartRow + 1;
            int columnCount = columns.size();

            CellStyle headerLeft = headerStyle(workbook, HorizontalAlignment.LEFT);
            CellStyle headerRight = headerStyle(workbook, HorizontalAlignment.RIGHT);
            CellStyle textLeft = plainStyle(workbook, HorizontalAlignment.LEFT);
            CellStyle textRight = plainStyle(workbook, HorizontalAlignment.RIGHT);
            // 按列预计算格式与样式（每列复用同一 CellStyle，避免大导出创建海量样式）
            boolean[] numericCols = new boolean[columnCount];
            boolean[] groupedCols = new boolean[columnCount];
            int[] scales = new int[columnCount];
            CellStyle[] dataStyles = new CellStyle[columnCount];
            for (int i = 0; i < columnCount; i++) {
                Column column = columns.get(i);
                numericCols[i] = isNumericType(column.type());
                if (numericCols[i]) {
                    // 整数列只右对齐不加千分位（订单数等计数列保持 1727 而不是 1,727）
                    groupedCols[i] = !isIntegerType(column.type());
                    if (groupedCols[i]) {
                        scales[i] = decimalScale(column, rows, i);
                        dataStyles[i] = numericStyle(workbook, "#,##0." + "0".repeat(scales[i]));
                    } else {
                        dataStyles[i] = textRight;
                    }
                } else {
                    dataStyles[i] = textLeft;
                }
            }

            Row header = sheet.createRow(headerRowIndex);
            for (int i = 0; i < columnCount; i++) {
                Cell cell = header.createCell(i);
                cell.setCellValue(columns.get(i).name());
                cell.setCellStyle(numericCols[i] ? headerRight : headerLeft);
                sheet.setColumnWidth(i, COLUMN_WIDTH_CHARS * 256);
            }

            for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
                Row row = sheet.createRow(firstDataRow + rowIndex);
                List<String> values = rows.get(rowIndex);
                for (int columnIndex = 0; columnIndex < values.size(); columnIndex++) {
                    String value = values.get(columnIndex);
                    if (value == null) {
                        continue;
                    }
                    Cell cell = row.createCell(columnIndex);
                    if (columnIndex < columnCount && numericCols[columnIndex]) {
                        writeNumericCell(cell, value, groupedCols[columnIndex], scales[columnIndex],
                                dataStyles[columnIndex], textRight);
                    } else {
                        cell.setCellValue(value);
                        cell.setCellStyle(columnIndex < columnCount ? dataStyles[columnIndex] : textLeft);
                    }
                }
            }
            if (stamp != null) {
                applyWatermark(workbook, sheet, result, watermark, stamp, dataStartRow);
            } else {
                sheet.createFreezePane(0, 1);
            }
            workbook.write(output);
            return output.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("生成 Excel 失败", e);
        }
    }

    private static void writeNumericCell(
            Cell cell,
            String value,
            boolean grouped,
            int scale,
            CellStyle numericStyle,
            CellStyle textRight) {
        BigDecimal parsed;
        try {
            parsed = new BigDecimal(value.trim());
        } catch (NumberFormatException e) {
            cell.setCellValue(value);
            cell.setCellStyle(textRight);
            return;
        }
        cell.setCellStyle(grouped ? numericStyle : textRight);
        if (safeAsDouble(parsed)) {
            cell.setCellValue(parsed.doubleValue());
        } else if (grouped) {
            // 超高精度 DECIMAL 不转 double，用 BigDecimal 格式化出千分位字符串保精度
            cell.setCellValue(grouped(parsed, scale));
        } else {
            cell.setCellValue(parsed.toPlainString());
        }
    }

    /** 小数列的小数位：至少 2 位，按列内实际最大小数位扩展（最多 8 位）。 */
    private static int decimalScale(
            Column column,
            List<List<String>> rows,
            int columnIndex) {
        int max = 2;
        String type = empty(column.type()).toLowerCase(Locale.ROOT);
        int idx = type.indexOf(',');
        if (idx > 0) {
            try {
                max = Math.max(max, Integer.parseInt(type.substring(idx + 1).replaceAll("[^0-9]", "")));
            } catch (NumberFormatException ignored) {
                // 类型里没有小数位定义，回退扫描数据
            }
        }
        for (List<String> row : rows) {
            if (columnIndex >= row.size() || row.get(columnIndex) == null) {
                continue;
            }
            try {
                max = Math.max(max, new BigDecimal(row.get(columnIndex).trim()).scale());
            } catch (NumberFormatException ignored) {
                // 非数字值不影响格式推断
            }
        }
        return Math.min(max, MAX_DECIMALS);
    }

    private static boolean safeAsDouble(BigDecimal value) {
        BigDecimal stripped = value.stripTrailingZeros();
        return stripped.precision() <= SAFE_SIGNIFICANT_DIGITS
                && stripped.abs().compareTo(BigDecimal.TEN.pow(SAFE_SIGNIFICANT_DIGITS)) < 0;
    }

    private static String grouped(BigDecimal value, int scale) {
        DecimalFormat format = new DecimalFormat("#,##0" + (scale > 0 ? "." + "0".repeat(scale) : ""),
                DecimalFormatSymbols.getInstance(Locale.US));
        return format.format(value);
    }

    private static boolean isNumericType(String type) {
        return type != null && NUMERIC_TYPE.matcher(type).find();
    }

    private static boolean isIntegerType(String type) {
        return type != null && INTEGER_TYPE.matcher(type).find();
    }

    private static CellStyle headerStyle(XSSFWorkbook workbook, HorizontalAlignment alignment) {
        CellStyle style = workbook.createCellStyle();
        Font font = workbook.createFont();
        font.setBold(true);
        style.setFont(font);
        style.setAlignment(alignment);
        style.setVerticalAlignment(VerticalAlignment.CENTER);
        return style;
    }

    private static CellStyle plainStyle(XSSFWorkbook workbook, HorizontalAlignment alignment) {
        CellStyle style = workbook.createCellStyle();
        style.setAlignment(alignment);
        return style;
    }

    private static CellStyle numericStyle(XSSFWorkbook workbook, String format) {
        CellStyle style = workbook.createCellStyle();
        style.setAlignment(HorizontalAlignment.RIGHT);
        style.setDataFormat(workbook.createDataFormat().getFormat(format));
        return style;
    }

    private static String watermarkStamp(Watermark watermark, QueryResult result) {
        String actor = empty(watermark.actor());
        String approver = empty(watermark.approver());
        String approvalId = empty(watermark.approvalId());
        String exportedAt = empty(watermark.exportedAtUtc());
        String notice = empty(watermark.notice());
        String requestFp = empty(watermark.requestFp());
        return notice + " | 导出人: " + actor + " | 审批人: " + approver
                + " | 审批单: " + approvalId + " | 请求指纹: " + requestFp
                + " | " + exportedAt + " UTC | 行数: " + result.rows().size();
    }

    private static void applyWatermark(
            XSSFWorkbook workbook,
            XSSFSheet sheet,
            QueryResult result,
            Watermark watermark,
            String stamp,
            int headerRowIndex) {
        String actor = empty(watermark.actor());
        String approver = empty(watermark.approver());
        String approvalId = empty(watermark.approvalId());
        String exportedAt = empty(watermark.exportedAtUtc());
        String notice = empty(watermark.notice());
        String requestFp = empty(watermark.requestFp());

        // 第一层：工作表背景斜向平铺水印（普通视图整张表可见）
        applyBackgroundImage(workbook, sheet, watermark);

        // 第二层：普通单元格视图即可见的顶部水印横幅（Excel 页眉默认不显示，必须有可见行）
        visibleBanner(workbook, sheet, result.columns().size(), stamp);

        // 第三层：打印/页面预览时的页眉页脚；Excel 页眉最多 255 字符，& 是它的格式控制码需转义
        String printable = escapeHeader(stamp);
        if (printable.length() <= 240) {
            sheet.getHeader().setCenter(printable);
            sheet.getFooter().setRight(printable);
        } else {
            sheet.getHeader().setCenter(printable.substring(0, 240));
            sheet.getFooter().setRight(printable.substring(0, 240));
        }

        // 第四层：文档核心属性
        var core = workbook.getProperties().getCoreProperties();
        core.setCreator(actor);
        core.setTitle("Lakehouse 授权导出 " + approvalId);
        core.setSubjectProperty(notice);
        core.setKeywords("approval=" + approvalId + ";actor=" + actor
                + ";approver=" + approver + ";fp=" + requestFp);
        core.setDescription(stamp + ";request_fp=" + requestFp
                + ";rows=" + result.rows().size() + ";columns=" + result.columns().size());

        // 第五层：隐藏溯源表：即使横幅与页眉被删，仍可从文件里还原导出人、审批单与请求指纹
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
        sheet.createFreezePane(0, headerRowIndex + 1);
    }

    private static void applyBackgroundImage(
            XSSFWorkbook workbook,
            XSSFSheet sheet,
            Watermark watermark) {
        byte[] png = WatermarkBackground.render(watermark);
        if (png == null || png.length == 0) {
            return;
        }
        try {
            int index = workbook.addPicture(png, Workbook.PICTURE_TYPE_PNG);
            XSSFPictureData picture = workbook.getAllPictures().get(index);
            String relId = sheet.addRelation(null, XSSFRelation.IMAGES, picture)
                    .getRelationship().getId();
            sheet.getCTWorksheet().addNewPicture().setId(relId);
        } catch (RuntimeException | LinkageError ignored) {
            // 背景图只是增强层：环境不支持时静默降级，其余水印层仍在
        }
    }

    private static void visibleBanner(
            XSSFWorkbook workbook,
            XSSFSheet sheet,
            int columnCount,
            String stamp) {
        CellStyle style = workbook.createCellStyle();
        Font font = workbook.createFont();
        font.setBold(true);
        font.setItalic(true);
        font.setColor(IndexedColors.DARK_RED.getIndex());
        style.setFont(font);
        // 高对比黄底深红字，普通视图一眼可见；同时写 bgColor 兼容只认背景色的查看器
        style.setFillForegroundColor(IndexedColors.YELLOW.getIndex());
        style.setFillBackgroundColor(IndexedColors.YELLOW.getIndex());
        style.setFillPattern(FillPatternType.SOLID_FOREGROUND);
        style.setAlignment(HorizontalAlignment.LEFT);
        style.setVerticalAlignment(VerticalAlignment.CENTER);
        style.setWrapText(true);

        Row row = sheet.createRow(0);
        row.setHeightInPoints(42);
        int lastColumn = Math.max(0, columnCount - 1);
        for (int i = 0; i <= lastColumn; i++) {
            row.createCell(i).setCellStyle(style);
        }
        row.getCell(0).setCellValue(stamp);
        if (lastColumn > 0) {
            sheet.addMergedRegion(new CellRangeAddress(0, 0, 0, lastColumn));
        }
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
