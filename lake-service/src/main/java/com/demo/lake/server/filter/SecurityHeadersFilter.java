package com.demo.lake.server.filter;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * 全局安全响应头。
 *
 * <p>控制台把 Basic 凭据放在浏览器内存里，由脚本附到每个请求上；一旦有 XSS，这些凭据就会被读走。
 * CSP 是这层的主要防线，另外补上 nosniff / Referrer-Policy / X-Frame-Options（后者兼容老浏览器，
 * 现代浏览器以 CSP 的 frame-ancestors 为准）。</p>
 *
 * <p>策略只放行同源资源；Element Plus 的定位样式依赖内联 style，所以 style-src 保留 unsafe-inline，
 * 但 script-src 不放宽，页面脚本全部来自构建产物的同源静态文件。</p>
 */
@Component
// 必须是链首：鉴权/访问日志短路时（401/403）响应也由它先挂上安全头
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SecurityHeadersFilter implements WebFilter {

    private static final String CONTENT_SECURITY_POLICY = String.join("; ",
            "default-src 'self'",
            "base-uri 'none'",
            "object-src 'none'",
            "frame-ancestors 'none'",
            "script-src 'self'",
            "style-src 'self' 'unsafe-inline'",
            "img-src 'self' data:",
            "font-src 'self' data:",
            "connect-src 'self'",
            "worker-src 'self' blob:");

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        HttpHeaders headers = exchange.getResponse().getHeaders();
        // 在 chain 之前设置：鉴权失败、404、SSE、静态资源都带上同一套头。
        headers.set("Content-Security-Policy", CONTENT_SECURITY_POLICY);
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set("Referrer-Policy", "no-referrer");
        headers.set("X-Frame-Options", "DENY");
        return chain.filter(exchange);
    }
}
