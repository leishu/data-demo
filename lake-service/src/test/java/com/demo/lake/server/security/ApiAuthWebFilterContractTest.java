package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.support.TrustedProxyCatalog;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.InetSocketAddress;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 认证头契约（G04_DESIGN §3.1.6 fail-closed 矩阵）：external 下无密钥 / 错密钥 / 无身份头全 401，
 * 错密钥按 IP 限速 429，未知角色丢弃并记审计，可信代理才解析转发头。
 */
class ApiAuthWebFilterContractTest {

    private static final String SECRET = "gateway-shared-secret-0123456789abcdef";

    private final LakeProperties properties = new LakeProperties();
    private final AuditBuffer buffer = new AuditBuffer();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AuthAttemptGuard guard = new AuthAttemptGuard(properties, new LakeMetrics(registry));

    /** 可信代理列表是构造时快照：每个用例都按当时的配置重建过滤器 */
    private ApiAuthWebFilter filter() {
        return new ApiAuthWebFilter(properties, new AuditService(buffer), new LakeMetrics(registry), guard,
                new TrustedProxyCatalog(properties), Schedulers.immediate());
    }

    private ServerWebExchange exchange(MockServerHttpRequest.BaseBuilder<?> builder) {
        return exchange(builder, "10.1.2.3");
    }

    private ServerWebExchange exchange(
            MockServerHttpRequest.BaseBuilder<?> builder,
            String remoteIp) {
        return MockServerWebExchange.from(builder.remoteAddress(new InetSocketAddress(remoteIp, 50000)).build());
    }

    private HttpStatus status(ServerWebExchange exchange) {
        WebFilterChain chain = ignored -> Mono.empty();
        filter().filter(exchange, chain).block();
        return exchange.getResponse().getStatusCode() == null
                ? HttpStatus.OK : HttpStatus.valueOf(exchange.getResponse().getStatusCode().value());
    }

    private void external() {
        properties.getSecurity().setMode("external");
        properties.getSecurity().setSharedSecret(SECRET);
    }

    @Test
    void 无共享密钥返回missingSharedSecret并记审计() {
        external();
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Forwarded-User", "alice"));
        assertEquals(HttpStatus.UNAUTHORIZED, status(exchange));

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("auth.denied", event.event());
        assertEquals("missing-shared-secret", event.fields().get("reason"));
        assertEquals("10.1.2.3", event.fields().get("client_ip"));
    }

    @Test
    void 错误共享密钥按IP限速并最终返回429() {
        external();
        HttpStatus last = HttpStatus.OK;
        for (int i = 0; i < 6; i++) {
            last = status(exchange(MockServerHttpRequest.get("/api/config")
                    .header("X-Auth-Shared-Secret", "wrong-secret")
                    .header("X-Forwarded-User", "alice")
                    .header("X-Forwarded-Roles", "QUERY")));
        }
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, last);
        assertTrue(buffer.recent(20).stream().anyMatch(item -> "rate-limited".equals(item.fields().get("reason"))));
    }

    @Test
    void 一个IP错误密钥被限速不影响其他IP() {
        external();
        for (int i = 0; i < 5; i++) {
            assertEquals(HttpStatus.UNAUTHORIZED, status(exchange(
                    MockServerHttpRequest.get("/api/config")
                            .header("X-Auth-Shared-Secret", "wrong-secret")
                            .header("X-Forwarded-User", "alice")
                            .header("X-Forwarded-Roles", "QUERY"),
                    "10.1.2.3")));
        }
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, status(exchange(
                MockServerHttpRequest.get("/api/config")
                        .header("X-Auth-Shared-Secret", "wrong-secret")
                        .header("X-Forwarded-User", "alice")
                        .header("X-Forwarded-Roles", "QUERY"),
                "10.1.2.3")));

        // 另一个 IP 的合法请求不能被第一个 IP 的失败连坐
        assertEquals(HttpStatus.OK, status(exchange(
                MockServerHttpRequest.get("/api/config")
                        .header("X-Auth-Shared-Secret", SECRET)
                        .header("X-Forwarded-User", "alice")
                        .header("X-Forwarded-Roles", "QUERY"),
                "10.1.2.4")));
    }

    @Test
    void 合法请求不会清掉同IP的错误密钥计数() {
        external();
        for (int i = 0; i < 4; i++) {
            assertEquals(HttpStatus.UNAUTHORIZED, status(exchange(
                    MockServerHttpRequest.get("/api/config")
                            .header("X-Auth-Shared-Secret", "wrong-secret")
                            .header("X-Forwarded-User", "alice")
                            .header("X-Forwarded-Roles", "QUERY"),
                    "10.1.2.9")));
        }
        assertEquals(HttpStatus.OK, status(exchange(
                MockServerHttpRequest.get("/api/config")
                        .header("X-Auth-Shared-Secret", SECRET)
                        .header("X-Forwarded-User", "alice")
                        .header("X-Forwarded-Roles", "QUERY"),
                "10.1.2.9")));
        assertEquals(HttpStatus.UNAUTHORIZED, status(exchange(
                MockServerHttpRequest.get("/api/config")
                        .header("X-Auth-Shared-Secret", "wrong-secret")
                        .header("X-Forwarded-User", "alice")
                        .header("X-Forwarded-Roles", "QUERY"),
                "10.1.2.9")));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, status(exchange(
                MockServerHttpRequest.get("/api/config")
                        .header("X-Auth-Shared-Secret", "wrong-secret")
                        .header("X-Forwarded-User", "alice")
                        .header("X-Forwarded-Roles", "QUERY"),
                "10.1.2.9")));
    }

    @Test
    void 合法密钥但无身份头返回401() {
        external();
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Auth-Shared-Secret", SECRET));
        assertEquals(HttpStatus.UNAUTHORIZED, status(exchange));
        assertEquals("missing-identity", buffer.recent(1).getFirst().fields().get("reason"));
    }

    @Test
    void 未知角色被丢弃且只剩合法角色放行() {
        external();
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Auth-Shared-Secret", SECRET)
                .header("X-Forwarded-User", "alice")
                .header("X-Forwarded-Roles", "QUERY, SUPERADMIN"));
        assertEquals(HttpStatus.OK, status(exchange));
        AuditEvent denied = buffer.recent(1).getFirst();
        assertEquals("auth.denied", denied.event());
        assertEquals("unknown-role", denied.fields().get("reason"));
        assertEquals("SUPERADMIN", denied.fields().get("unknown_roles"));
        // 上下文里的角色只有允许列表内的值
        assertEquals(List.of("QUERY"), exchange.getAttributes().get(AuditContext.ATTR_ROLES));
    }

    @Test
    void 只带未知角色时按无角色处理返回403并记insufficientRole() {
        external();
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Auth-Shared-Secret", SECRET)
                .header("X-Forwarded-User", "alice")
                .header("X-Forwarded-Roles", "SUPERADMIN"));
        assertEquals(HttpStatus.FORBIDDEN, status(exchange));
        AuditEvent denied = buffer.recent(10).stream()
                .filter(item -> "auth.denied".equals(item.event())
                        && "insufficient-role".equals(item.fields().get("reason")))
                .findFirst().orElseThrow();
        assertEquals("QUERY", denied.fields().get("required_role"));
        assertEquals("alice", denied.actor());
    }

    @Test
    void 身份头超长或含控制字符直接拒绝且不进入审计actor() {
        external();
        String controlChars = "alice\nX-Injected: 1";
        ServerWebExchange badControl = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Auth-Shared-Secret", SECRET)
                .header("X-Forwarded-User", controlChars)
                .header("X-Forwarded-Roles", "QUERY"));
        assertEquals(HttpStatus.UNAUTHORIZED, status(badControl));
        AuditEvent deniedControl = buffer.recent(1).getFirst();
        assertEquals("auth.denied", deniedControl.event());
        assertEquals("anonymous", deniedControl.actor());
        assertEquals("invalid-identity", deniedControl.fields().get("reason"));

        ServerWebExchange tooLong = exchange(MockServerHttpRequest.get("/api/config")
                .header("X-Auth-Shared-Secret", SECRET)
                .header("X-Forwarded-User", "a".repeat(65))
                .header("X-Forwarded-Roles", "QUERY"));
        assertEquals(HttpStatus.UNAUTHORIZED, status(tooLong));
        assertEquals("invalid-identity", buffer.recent(1).getFirst().fields().get("reason"));
    }

    @Test
    void 不信任代理时转发头不生效() {
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("Authorization", basic("viewer", "viewer"))
                .header("X-Forwarded-For", "1.2.3.4"));
        assertEquals(HttpStatus.OK, status(exchange));
        assertEquals("10.1.2.3", exchange.getAttributes().get(AuditContext.ATTR_CLIENT_IP));
        assertEquals(AuditContext.IP_SOURCE_SOCKET, exchange.getAttributes().get(AuditContext.ATTR_CLIENT_IP_SOURCE));
    }

    @Test
    void 信任代理时取最右侧非可信跳作为客户端地址() {
        properties.getSecurity().setTrustedProxies(List.of("10.1.0.0/16"));
        ServerWebExchange exchange = exchange(MockServerHttpRequest.get("/api/config")
                .header("Authorization", basic("viewer", "viewer"))
                .header("X-Forwarded-For", "1.2.3.4, 10.1.2.3"));
        assertEquals(HttpStatus.OK, status(exchange));
        assertEquals("1.2.3.4", exchange.getAttributes().get(AuditContext.ATTR_CLIENT_IP));
        assertEquals(AuditContext.IP_SOURCE_FORWARDED,
                exchange.getAttributes().get(AuditContext.ATTR_CLIENT_IP_SOURCE));
    }

    @Test
    void 百分号编码路径不能绕过角色限制() {
        // MockServerHttpRequest.get(String) 会把 % 再编码成 %25，这里用已编码的 URI 直接构造
        ServerWebExchange encoded = exchange(MockServerHttpRequest.method(
                        org.springframework.http.HttpMethod.GET,
                        java.net.URI.create("/api/%61udit/sql/e1"))
                .header("Authorization", basic("viewer", "viewer")));
        assertEquals(HttpStatus.FORBIDDEN, status(encoded));

        ServerWebExchange matrix = exchange(MockServerHttpRequest.method(
                        org.springframework.http.HttpMethod.GET,
                        java.net.URI.create("/api/audit;v=1/sql/e1"))
                .header("Authorization", basic("viewer", "viewer")));
        assertEquals(HttpStatus.FORBIDDEN, status(matrix));
    }

    @Test
    void 报表接口需要QUERY角色无角色返回403() {
        assertEquals(HttpStatus.FORBIDDEN, status(exchange(MockServerHttpRequest.post("/api/reports/overview")
                .header("Authorization", basic("auditor", "auditor")))));
        assertEquals(HttpStatus.FORBIDDEN, status(exchange(MockServerHttpRequest.get("/api/reports/merchants")
                .header("Authorization", basic("auditor", "auditor")))));
        assertEquals(HttpStatus.FORBIDDEN, status(exchange(MockServerHttpRequest.get("/api/reports/categories")
                .header("Authorization", basic("auditor", "auditor")))));
        assertEquals(HttpStatus.OK, status(exchange(MockServerHttpRequest.post("/api/reports/overview")
                .header("Authorization", basic("viewer", "viewer")))));
    }

    @Test
    void 链校验端点只给AUDITOR() {
        assertEquals(List.of("AUDITOR"), ApiAuthWebFilter.requiredRoles("/api/audit/verify", null));
        assertEquals(List.of("QUERY", "AUDITOR"), ApiAuthWebFilter.requiredRoles("/api/audit", null));
        assertEquals(List.of("AUDITOR"), ApiAuthWebFilter.requiredRoles("/api/audit/sql/abc", null));
        assertEquals(List.of("AUDITOR"),
                ApiAuthWebFilter.requiredRoles("/api/audit/report/export",
                        org.springframework.http.HttpMethod.POST));
    }

    @Test
    void 角色允许列表过滤保留合法值并返回未知值() {
        ApiAuthWebFilter.RoleParse parsed = ApiAuthWebFilter.parseAllowedRoles(
                " QUERY, BATCH ,QUERY, ROOT ", List.of("QUERY", "BATCH"));
        assertEquals(List.of("QUERY", "BATCH"), parsed.roles());
        assertEquals(List.of("ROOT"), parsed.unknown());

        ApiAuthWebFilter.RoleParse empty = ApiAuthWebFilter.parseAllowedRoles(null, List.of());
        assertTrue(empty.roles().isEmpty());
        assertTrue(empty.unknown().isEmpty());
        assertFalse(ApiAuthWebFilter.parseAllowedRoles("query", LakeProperties.Security.DEFAULT_ROLES)
                .roles().contains("QUERY"), "角色名大小写敏感，小写不是合法值");
        assertNull(ApiAuthWebFilter.parseAllowedRoles("QUERY", LakeProperties.Security.DEFAULT_ROLES)
                .unknown().isEmpty() ? null : "unexpected");
    }

    private static String basic(String user, String password) {
        String encoded = java.util.Base64.getEncoder()
                .encodeToString((user + ":" + password).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return "Basic " + encoded;
    }
}
