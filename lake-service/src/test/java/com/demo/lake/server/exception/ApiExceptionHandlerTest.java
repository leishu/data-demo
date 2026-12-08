package com.demo.lake.server.exception;

import com.demo.lake.server.filter.RequestIdFilter;
import com.demo.lake.server.query.service.QueryFailedException;
import com.demo.lake.server.query.service.QueryQuotaExceededException;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.reactive.resource.NoResourceFoundException;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 异常出口的形状：缺静态资源仍是 404、5xx 脱敏、领域异常带 details。
 *
 * <p>WebFlux 下缺资源异常换到了 {@code org.springframework.web.reactive.resource}，
 * 且构造参数是 (资源根 URI, 相对路径)。</p>
 */
class ApiExceptionHandlerTest {

    private final ApiExceptionHandler handler = new ApiExceptionHandler();

    @Test
    void 缺失资源返回404而不是500() {
        NoResourceFoundException e =
                new NoResourceFoundException(URI.create("file:/tmp/static/"), "ui/assets/not-exist.js");
        MockServerWebExchange exchange = exchangeFor("/ui/assets/not-exist.js");

        handler.onError(e, exchange).block();

        assertEquals(404, exchange.getResponse().getStatusCode().value());
        String body = body(exchange);
        assertTrue(body.contains("\"code\":\"CLIENT_NOT_FOUND\""), body);
        assertTrue(body.contains("\"status\":404"), body);
        assertTrue(body.contains("\"message\":\"资源不存在\""), body);
        assertFalse(body.contains("No static resource"),
                "框架的英文原因不能透给调用方：" + body);
        assertFalse(body.contains("\"error\":"), "错误体不再带冗余的 reason phrase：" + body);
        assertTrue(body.contains("\"details\":{}"), "details 永远不能是 null，没有内容就是空对象");
    }

    @Test
    void 未归类异常对外脱敏但仍带traceId() {
        IllegalStateException e = new IllegalStateException("连接串 jdbc:postgresql://db:5432 密码错误");
        MockServerWebExchange exchange = exchangeFor("/api/query");
        exchange.getAttributes().put(RequestIdFilter.ATTRIBUTE_REQUEST_ID, "trace-123");

        handler.onError(e, exchange).block();

        String body = body(exchange);
        assertEquals(500, exchange.getResponse().getStatusCode().value());
        assertTrue(body.contains("\"code\":\"SYS_UNEXPECTED\""), body);
        assertFalse(body.contains("jdbc:postgresql"), "5xx 不能把内部细节交给调用方：" + body);
        assertTrue(body.contains("\"traceId\":\"trace-123\""),
                "traceId 必须与访问日志、X-Request-Id 一致：" + body);
    }

    @Test
    void 领域异常带出错误码与结构化字段() {
        QueryFailedException e = new QueryFailedException(
                "Table 'lake.silver_orders' does not exist",
                "42S02",
                1003,
                null);
        MockServerWebExchange exchange = exchangeFor("/api/query");

        handler.onError(e, exchange).block();

        String body = body(exchange);
        assertTrue(body.contains("\"code\":\"QUERY_SQL_FAILED\""), body);
        assertTrue(body.contains("\"status\":400"), body);
        assertTrue(body.contains("\"sqlState\":\"42S02\""), body);
        assertTrue(body.contains("\"errorCode\":1003"), body);
    }

    @Test
    void 限流时写出RetryAfter响应头() {
        MockServerWebExchange limited = exchangeFor("/api/query");

        handler.onError(new QueryQuotaExceededException("太频繁"), limited).block();

        assertEquals("1", limited.getResponse().getHeaders().getFirst("Retry-After"));
    }

    private static MockServerWebExchange exchangeFor(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path).build());
    }

    private static String body(MockServerWebExchange exchange) {
        return exchange.getResponse().getBodyAsString().block();
    }
}
