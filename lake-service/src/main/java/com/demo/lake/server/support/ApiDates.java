package com.demo.lake.server.support;

import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Map;

/**
 * HTTP 日期参数的唯一解析口径：统一用 {@link LocalDate}，非法日期映射到 BATCH_KEY_INVALID。
 *
 * <p>请求边界（JSON body 字段、path/query 参数）统一声明为 {@code LocalDate}，
 * 反序列化器与 Spring 转换器都走这里，避免「String 在各处重复 parse 又各写一份错误文案」。
 * 空白/null 表示「调用方省略」，由上层 service 派生缺省值（如 UTC 今天），不在这里猜。</p>
 *
 * <p>错误码沿用历史契约：改造前 service 层用 String 接收、自己 parse，失败抛 BATCH_KEY_INVALID；
 * 改成 LocalDate 后解析提前到绑定阶段，但对外错误码与文案不变，前端与 smoke 无感。</p>
 */
public final class ApiDates {

    private ApiDates() {
    }

    /**
     * 解析业务日期：null/空白 → {@code null}（留给上层派生缺省）；非法 → BATCH_KEY_INVALID。
     *
     * @param raw   原始字符串，可为 null
     * @param field 字段名，只用于错误文案（如 from / to / date / logicalDate）
     */
    public static LocalDate parse(String raw, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String value = raw.trim();
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException e) {
            throw invalid(field, raw);
        }
    }

    /** 非空的严格解析：{@code @PathVariable} 必填日期用，空白也判非法。 */
    public static LocalDate parseRequired(String raw, String field) {
        LocalDate date = parse(raw, field);
        if (date == null) {
            throw invalid(field, raw);
        }
        return date;
    }

    private static ApiException invalid(String field, String raw) {
        return new ApiException(ErrorCode.BATCH_KEY_INVALID,
                field + " 必须是 YYYY-MM-DD: " + raw,
                Map.of("field", field));
    }
}
