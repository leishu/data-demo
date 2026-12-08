package com.demo.lake.server.filter;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.regex.Pattern;

/**
 * 给每个请求分配 traceId：写进 {@code X-Request-Id} 响应头与 exchange attribute。
 *
 * <p>排在访问日志之前，这样日志、错误体和响应头里的 traceId 是同一个值。
 * 网关已经带了合法的 {@code X-Request-Id} 就沿用，便于跨服务串联；非法值（过长、带分隔符）
 * 直接丢弃，避免把换行之类的内容写进响应头。</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class RequestIdFilter implements WebFilter {

    public static final String HEADER_REQUEST_ID = "X-Request-Id";
    public static final String ATTRIBUTE_REQUEST_ID = "lake.requestId";

    private static final Pattern SAFE_REQUEST_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String requestId = requestId(exchange);
        exchange.getAttributes().put(ATTRIBUTE_REQUEST_ID, requestId);
        exchange.getResponse().getHeaders().set(HEADER_REQUEST_ID, requestId);
        return chain.filter(exchange);
    }

    /** 没有经过过滤器时（比如单测直接调 handler）回落到 Spring 的请求 ID，保证错误体始终有值。 */
    public static String requestId(ServerWebExchange exchange) {
        Object existing = exchange.getAttributes().get(ATTRIBUTE_REQUEST_ID);
        if (existing instanceof String text && !text.isBlank()) {
            return text;
        }
        String incoming = exchange.getRequest().getHeaders().getFirst(HEADER_REQUEST_ID);
        if (incoming != null && SAFE_REQUEST_ID.matcher(incoming).matches()) {
            return incoming;
        }
        return exchange.getRequest().getId();
    }
}
