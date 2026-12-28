package com.demo.lake.server.query.service;

import com.demo.lake.server.query.model.QueryResult;

/**
 * 语义查询结果的 Excel 导出（对外保留原类名与常量，实际写出复用 {@link ResultExportWriter}）。
 */
public final class SemanticExportWriter {

    /** .xlsx 的 MIME 类型 */
    public static final String CONTENT_TYPE = ResultExportWriter.CONTENT_TYPE;

    private static final String SHEET_NAME = "semantic-query";

    private SemanticExportWriter() {
    }

    public static byte[] toXlsx(QueryResult result) {
        return ResultExportWriter.toXlsx(result, SHEET_NAME);
    }

    /** 带合规水印（PRD Q7）的语义结果导出。 */
    public static byte[] toXlsx(QueryResult result, ResultExportWriter.Watermark watermark) {
        return ResultExportWriter.toXlsx(result, SHEET_NAME, watermark);
    }
}
