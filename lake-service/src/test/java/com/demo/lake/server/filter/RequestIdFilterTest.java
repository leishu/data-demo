package com.demo.lake.server.filter;

import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** traceId 必须同时进响应头与 exchange attribute，错误体才能和访问日志对上。 */
class RequestIdFilterTest {

    private final RequestIdFilter filter = new RequestIdFilter();

    @Test
    void 沿用网关带来的合法请求ID() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/query")
                        .header(RequestIdFilter.HEADER_REQUEST_ID, "gateway-123")
                        .build());

        filter.filter(exchange, next -> reactor.core.publisher.Mono.empty()).block();

        assertEquals("gateway-123", RequestIdFilter.requestId(exchange));
        assertEquals("gateway-123",
                exchange.getResponse().getHeaders().getFirst(RequestIdFilter.HEADER_REQUEST_ID));
        assertEquals("gateway-123", exchange.getAttributes().get(RequestIdFilter.ATTRIBUTE_REQUEST_ID));
    }

    @Test
    void 非法请求ID被换成服务端生成的值() {
        String unsafe = "bad\nid";
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/query")
                        .header(RequestIdFilter.HEADER_REQUEST_ID, unsafe)
                        .build());

        filter.filter(exchange, next -> reactor.core.publisher.Mono.empty()).block();

        String requestId = RequestIdFilter.requestId(exchange);
        assertNotEquals(unsafe, requestId);
        assertTrue(requestId.matches("[A-Za-z0-9._:-]{1,64}"), requestId);
        assertEquals(requestId,
                exchange.getResponse().getHeaders().getFirst(RequestIdFilter.HEADER_REQUEST_ID));
    }

    @Test
    void 未经过过滤器时回落到请求ID() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/query").build());

        assertEquals(exchange.getRequest().getId(), RequestIdFilter.requestId(exchange));
    }
}
