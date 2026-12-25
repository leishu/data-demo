package com.demo.lake.server.observability.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;
import java.util.List;

/**
 * 合规报告导出请求（PRD §3.6 功能 6）：时间窗 + 章节 + 格式。
 *
 * <p>缺省窗口为近 7 天（UTC）、全部三章节、json 格式。报告不含 SQL 原文，
 * 只含审计事件元信息、哈希链校验结果与原文访问记录（调阅理由 / 脱敏标记）。</p>
 */
public record AuditReportRequest(
        @Schema(description = "起始 UTC 日 YYYY-MM-DD；缺省为 to - 6 天")
        LocalDate from,
        @Schema(description = "结束 UTC 日 YYYY-MM-DD；缺省为今天（UTC）")
        LocalDate to,
        @Schema(description = "报告章节：events / verify / textAccess；缺省全部")
        List<String> parts,
        @Schema(description = "导出格式：json / html / xlsx；缺省 json")
        String format) {

    public static final String PART_EVENTS = "events";
    public static final String PART_VERIFY = "verify";
    public static final String PART_TEXT_ACCESS = "textAccess";
    public static final List<String> ALL_PARTS =
            List.of(PART_EVENTS, PART_VERIFY, PART_TEXT_ACCESS);
    public static final String FORMAT_JSON = "json";
    public static final String FORMAT_HTML = "html";
    public static final String FORMAT_XLSX = "xlsx";
    public static final List<String> ALL_FORMATS =
            List.of(FORMAT_JSON, FORMAT_HTML, FORMAT_XLSX);
}
