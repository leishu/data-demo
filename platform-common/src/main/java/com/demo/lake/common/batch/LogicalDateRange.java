package com.demo.lake.common.batch;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * 逻辑日的读写范围：半开区间 {@code [start, endExclusive)}。
 *
 * <p>把「重算业务日 D」表示成区间而不是单个日期，是为了让 silver / gold / quality 用同一个范围键，
 * 也让将来的多日回填（{@code --dt-range}）只改 CLI 解析，不改 SQL 渲染 API。</p>
 *
 * <p>时间字面量按 UTC 生成，与 {@code platform.spark.timezone=UTC} 的契约一致；改时区必须同步改这里。
 * 本类只生成 SQL 片段，列名由调用方传入固定常量，不接收外部输入。</p>
 */
public record LogicalDateRange(LocalDate start, LocalDate endExclusive) {

    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    public LogicalDateRange {
        if (start == null || endExclusive == null) {
            throw new IllegalArgumentException("逻辑日范围不能为空");
        }
        if (!endExclusive.isAfter(start)) {
            throw new IllegalArgumentException("逻辑日范围必须是非空半开区间: "
                    + start + " ~ " + endExclusive);
        }
    }

    /** 单日回填：{@code [D, D+1)}。 */
    public static LogicalDateRange ofDay(LocalDate day) {
        if (day == null) {
            throw new IllegalArgumentException("逻辑日不能为空");
        }
        return new LogicalDateRange(day, day.plusDays(1));
    }

    /** 解析 {@code YYYY-MM-DD}；拒绝晚于 UTC 今天的日期，尽早暴露手滑。 */
    public static LogicalDateRange parse(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("--logical-date 不能为空，格式 YYYY-MM-DD");
        }
        LocalDate day;
        try {
            day = LocalDate.parse(value.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("--logical-date 必须是 YYYY-MM-DD: " + value, e);
        }
        if (day.isAfter(LocalDate.now(ZoneOffset.UTC))) {
            throw new IllegalArgumentException("--logical-date 不能晚于今天(UTC): " + day);
        }
        return ofDay(day);
    }

    /** 生成半开区间谓词，例如 {@code event_time >= TIMESTAMP '...' AND event_time < TIMESTAMP '...'}。 */
    public String eventTimeFilter(
            String column) {
        return column + " >= TIMESTAMP '" + TIMESTAMP.format(start.atStartOfDay()) + "' AND "
                + column + " < TIMESTAMP '" + TIMESTAMP.format(endExclusive.atStartOfDay()) + "'";
    }

    /** 起始日的 DATE 字面量，例如 {@code DATE '2026-12-01'}。 */
    public String startDateLiteral() {
        return "DATE '" + start + "'";
    }
}
