package com.demo.lake.server.filter;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SecurityHeadersFilterTest {

    private final SecurityHeadersFilter filter = new SecurityHeadersFilter();

    @Test
    void 正常响应带全套安全头() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/config").build());

        filter.filter(exchange, next -> next.getResponse().setComplete()).block();

        HttpHeaders headers = exchange.getResponse().getHeaders();
        String csp = headers.getFirst("Content-Security-Policy");
        assertTrue(csp != null && csp.contains("default-src 'self'"), csp);
        assertTrue(csp.contains("frame-ancestors 'none'"), csp);
        assertTrue(csp.contains("script-src 'self'"), csp);
        assertEquals("nosniff", headers.getFirst("X-Content-Type-Options"));
        assertEquals("no-referrer", headers.getFirst("Referrer-Policy"));
        assertEquals("DENY", headers.getFirst("X-Frame-Options"));
    }

    @Test
    void 下游报错时安全头也已经设置() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/query").build());

        Throwable error = null;
        try {
            filter.filter(exchange, next -> Mono.error(new IllegalStateException("boom"))).block();
        } catch (RuntimeException e) {
            error = e;
        }

        assertTrue(error instanceof IllegalStateException);
        assertEquals("nosniff", exchange.getResponse().getHeaders().getFirst("X-Content-Type-Options"));
        assertTrue(exchange.getResponse().getHeaders().getFirst("Content-Security-Policy") != null);
    }
}
