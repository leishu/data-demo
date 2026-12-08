package com.demo.lake.server.exception;

import java.util.Map;

/**
 * 统一错误响应体：机器判断看 {@code code}，人看 {@code message} / {@code hint}。
 *
 * <p>字段约定见 docs/ARCHITECTURE.md「对外错误码」：</p>
 * <ul>
 *   <li>{@code code} 是契约，前端和外部调用方只按它分支；</li>
 *   <li>{@code status} / {@code error} 保留给网关与旧客户端，{@code error} 不再作为判断依据；</li>
 *   <li>{@code details} 放结构化参数（如 sqlState / limit），没内容时是空对象；</li>
 *   <li>{@code traceId} 与访问日志对齐，5xx 排障时让调用方直接报这个值。</li>
 * </ul>
 */
public record ApiError(
        String code,
        int status,
        String error,
        String message,
        String hint,
        Map<String, Object> details,
        String traceId) {
}
