package com.demo.lake.common.catalog;

import lombok.experimental.UtilityClass;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * 从 {@code SHOW CREATE TABLE} 文本里读 Iceberg 的分区字段。
 *
 * <p>为什么只能靠文本：Spark 4 的 V2 表没有「分区字段是否已存在」的查询接口——
 * {@code spark.table(...).schema()} 不带分区信息，{@code DESCRIBE EXTENDED} 的排版又随引擎版本变，
 * 而分区演进（{@code ADD PARTITION FIELD}）<b>不是幂等的</b>：重复执行会抛
 * {@code Cannot add redundant partition field}。所以 init 需要先判断「这条 spec 里有没有这个字段」，
 * 唯一稳定的出处是 {@code SHOW CREATE TABLE} 的 {@code PARTITIONED BY (...)} 子句。</p>
 *
 * <p>解析只做两件事：找到 {@code PARTITIONED BY} 后按括号配对取出子句，再按顶层逗号切字段
 * （{@code days(event_time)} 里的括号与逗号不能被当成分隔符）。字段保留原文，
 * 比较时忽略大小写、反引号与空白——所以 {@code dt} 与 {@code `dt`} 是同一个字段，
 * 而 {@code days(event_time)} 与 {@code dt} 不是（哪怕两者取值一一对应，谓词裁剪能力不同）。</p>
 */
@UtilityClass
public final class TablePartitioning {

    private static final String KEYWORD = "PARTITIONED BY";

    /** 分区字段原文列表（如 {@code ["days(event_time)", "source_dt"]}）；没有分区子句时返回空列表。 */
    public static List<String> fields(String showCreateTable) {
        List<String> fields = new ArrayList<>();
        if (showCreateTable == null || showCreateTable.isBlank()) {
            return fields;
        }
        int keyword = showCreateTable.toUpperCase(Locale.ROOT).indexOf(KEYWORD);
        if (keyword < 0) {
            return fields;
        }
        int open = showCreateTable.indexOf('(', keyword + KEYWORD.length());
        if (open < 0) {
            return fields;
        }
        int close = matchingParen(showCreateTable, open);
        if (close < 0) {
            return fields;
        }
        for (String field : splitTopLevel(showCreateTable.substring(open + 1, close))) {
            String normalized = normalize(field);
            if (!normalized.isEmpty()) {
                fields.add(normalized);
            }
        }
        return fields;
    }

    /** 该表的分区 spec 里是否已有 {@code field}（忽略大小写/反引号/空白）。 */
    public static boolean hasField(String showCreateTable, String field) {
        String expected = normalize(field);
        for (String candidate : fields(showCreateTable)) {
            if (candidate.equals(expected)) {
                return true;
            }
        }
        return false;
    }

    private static int matchingParen(String text, int open) {
        int depth = 0;
        for (int i = open; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '(') {
                depth++;
            } else if (ch == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    /** 按顶层逗号切分：括号内的逗号属于函数参数（如 {@code bucket(8, user_id)}），不是字段分隔符。 */
    private static List<String> splitTopLevel(String body) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < body.length(); i++) {
            char ch = body.charAt(i);
            if (ch == '(') {
                depth++;
            } else if (ch == ')') {
                depth--;
            } else if (ch == ',' && depth == 0) {
                parts.add(body.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(body.substring(start));
        return parts;
    }

    private static String normalize(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replace("`", "").replace("\"", "").replaceAll("\\s+", "").trim().toLowerCase(Locale.ROOT);
    }
}
