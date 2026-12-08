package com.demo.lake.server.exception;

import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

/**
 * 所有 HTTP 出口共用的错误体序列化与写回：Controller 异常、鉴权过滤器短路、404、SSE 首帧前失败。
 *
 * <p>错误体字段固定、顺序要求稳定（details 的键按字典序），所以手写 JSON 而不走 Jackson 反射；
 * 但只有一个地方写——之前过滤器和 {@code @RestControllerAdvice} 各写一份，加字段必然漂移。</p>
 *
 * <p>429 / 503 用 HTTP 原生的 {@code Retry-After} 表达退避，不往 body 里塞 retryable 布尔值。</p>
 */
public final class ApiErrorWriter {

    private static final String RETRY_AFTER_RATE_LIMITED = "1";
    private static final String RETRY_AFTER_UNAVAILABLE = "5";

    private ApiErrorWriter() {
    }

    /** 写出统一错误体：状态码、Content-Type、Retry-After 与 body 全部从这里决定。 */
    public static Mono<Void> write(
            ServerWebExchange exchange,
            ErrorMapper.Mapped mapped,
            String traceId) {
        ApiError error = mapped.body(traceId);
        var response = exchange.getResponse();
        response.setStatusCode(mapped.status());
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        String retryAfter = retryAfter(mapped.status().value());
        if (retryAfter != null) {
            response.getHeaders().set(HttpHeaders.RETRY_AFTER, retryAfter);
        }
        byte[] bytes = json(error).getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
    }

    /** 把错误体序列化成 JSON；字段顺序固定，details 的键按字典序排，便于 diff 和断言。 */
    static String json(ApiError error) {
        StringBuilder out = new StringBuilder(192).append('{');
        field(out, "code", quote(error.code()), true);
        field(out, "status", String.valueOf(error.status()), false);
        field(out, "error", quote(error.error()), false);
        field(out, "message", quote(error.message()), false);
        field(out, "hint", quote(error.hint()), false);
        field(out, "details", details(error.details()), false);
        field(out, "traceId", quote(error.traceId()), false);
        return out.append('}').toString();
    }

    /** 错误文案会被塞进 JSON，引号、反斜杠和控制字符必须转义。 */
    static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder out = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        out.append(String.format("\\u%04x", (int) ch));
                    } else {
                        out.append(ch);
                    }
                }
            }
        }
        return out.append('"').toString();
    }

    private static String details(Map<String, Object> values) {
        if (values == null || values.isEmpty()) {
            return "{}";
        }
        StringBuilder out = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Object> entry : new TreeMap<>(values).entrySet()) {
            field(out, entry.getKey(), valueOf(entry.getValue()), first);
            first = false;
        }
        return out.append('}').toString();
    }

    /** 数字与布尔保持原生类型，其余一律转成字符串，避免调用方去猜中文里的数量。 */
    private static String valueOf(Object value) {
        if (value == null) {
            return "null";
        }
        return value instanceof Number || value instanceof Boolean
                ? value.toString()
                : quote(String.valueOf(value));
    }

    private static void field(
            StringBuilder out,
            String key,
            String value,
            boolean first) {
        if (!first) {
            out.append(',');
        }
        out.append(quote(key)).append(':').append(value);
    }

    private static String retryAfter(int status) {
        return switch (status) {
            case 429 -> RETRY_AFTER_RATE_LIMITED;
            case 503 -> RETRY_AFTER_UNAVAILABLE;
            default -> null;
        };
    }
}
