package com.demo.lake.server.support;

import com.demo.lake.server.observability.model.AuditContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;

import java.net.InetSocketAddress;
import java.security.Principal;
import java.util.ArrayList;
import java.util.List;

/**
 * 从请求入参提取调用方身份：审计 actor 与客户端地址。
 *
 * <p>原先三个控制器各写了一份「principal 为空就落 anonymous」的判断，访问日志过滤器又独立解析一次 IP，
 * 语义收口到此处：唯一的提取入口是 {@link #remoteAddress(ServerHttpRequest)}，两种呈现策略各自只做格式化——
 * 审计用可空的 {@link #clientIp(ServerHttpRequest)}（原文保险箱允许空 IP），
 * 日志用带兜底的 {@link #clientAddress(ServerHttpRequest)}。</p>
 *
 * <p>真实客户端地址（G04_DESIGN §3.1.5）：只有直连方命中 {@link TrustedProxyCatalog} 时才解析
 * {@code Forwarded} / {@code X-Forwarded-For}，取**最右侧非可信跳**作为客户端地址；解析失败回退
 * socket 地址并把来源标成 {@code socket}（审计 {@code client_ip_source} 字段）。
 * 不信任任何代理（默认）时转发头完全被忽略——否则客户端自带一个头就能伪造审计 IP。</p>
 */
public final class ClientIdentity {

    private ClientIdentity() {
    }

    /** 审计 actor / 配额分桶键；Principal 缺失时退回 anonymous */
    public static String actor(Principal principal) {
        return principal == null || principal.getName() == null ? "anonymous" : principal.getName();
    }

    /** 审计 IP：远端地址解析不到时返回 null（只取 socket 地址，不解析转发头） */
    public static String clientIp(ServerHttpRequest http) {
        InetSocketAddress remote = remoteAddress(http);
        return remote == null || remote.getAddress() == null ? null : remote.getAddress().getHostAddress();
    }

    /** 审计 IP（信任代理版）：可信代理 + 转发头可解析时取真实客户端地址 */
    public static String clientIp(
            ServerHttpRequest http,
            TrustedProxyCatalog trustedProxies) {
        return resolve(http, trustedProxies).ip();
    }

    /** 客户端地址与来源（socket / forwarded）；两者永远同时给出，审计不会出现「有 IP 没来源」 */
    public static ClientAddress resolve(
            ServerHttpRequest http,
            TrustedProxyCatalog trustedProxies) {
        InetSocketAddress remote = remoteAddress(http);
        String socketIp = remote == null || remote.getAddress() == null
                ? null : remote.getAddress().getHostAddress();
        if (socketIp == null || trustedProxies == null || trustedProxies.isEmpty()
                || !trustedProxies.contains(socketIp)) {
            return new ClientAddress(socketIp, AuditContext.IP_SOURCE_SOCKET);
        }
        List<String> forwarded = forwardedChain(http);
        if (forwarded.isEmpty()) {
            return new ClientAddress(socketIp, AuditContext.IP_SOURCE_SOCKET);
        }
        // 从右往左跳过可信代理，第一个非可信跳就是客户端
        for (int i = forwarded.size() - 1; i >= 0; i--) {
            String hop = forwarded.get(i);
            if (hop != null && !trustedProxies.contains(hop)) {
                return new ClientAddress(hop, AuditContext.IP_SOURCE_FORWARDED);
            }
        }
        // 整条链都是可信代理：取最左一跳（最靠近客户端的那跳）作为来源
        return new ClientAddress(forwarded.getFirst(), AuditContext.IP_SOURCE_FORWARDED);
    }

    /** 访问日志地址：没有远端地址时回落 "-"，地址未解析（仅有主机名）时用主机名 */
    public static String clientAddress(ServerHttpRequest http) {
        InetSocketAddress remote = remoteAddress(http);
        if (remote == null) {
            return "-";
        }
        return remote.getAddress() != null ? remote.getAddress().getHostAddress() : remote.getHostString();
    }

    /** 访问日志地址（信任代理版）：解析不到时同样回落 "-" */
    public static String clientAddress(
            ServerHttpRequest http,
            TrustedProxyCatalog trustedProxies) {
        String ip = clientIp(http, trustedProxies);
        if (ip != null) {
            return ip;
        }
        String fallback = clientAddress(http);
        return fallback == null ? "-" : fallback;
    }

    /** 唯一的远端地址提取入口；请求或地址缺失时返回 null */
    private static InetSocketAddress remoteAddress(ServerHttpRequest http) {
        return http == null ? null : http.getRemoteAddress();
    }

    /**
     * 转发头里的地址链（左 = 客户端，右 = 最近一跳）。
     * 优先 {@code X-Forwarded-For}，其次 RFC 7239 的 {@code Forwarded: for=...}；
     * 非法条目（主机名、垃圾串）直接丢弃。
     */
    private static List<String> forwardedChain(ServerHttpRequest http) {
        if (http == null) {
            return List.of();
        }
        HttpHeaders headers = http.getHeaders();
        String xff = headers.getFirst("X-Forwarded-For");
        List<String> chain = new ArrayList<>();
        if (xff != null && !xff.isBlank()) {
            for (String part : xff.split(",")) {
                String hop = normalizeHop(part);
                if (hop != null) {
                    chain.add(hop);
                }
            }
            if (!chain.isEmpty()) {
                return chain;
            }
        }
        String forwarded = headers.getFirst("Forwarded");
        if (forwarded != null && !forwarded.isBlank()) {
            for (String element : forwarded.split(",")) {
                for (String directive : element.split(";")) {
                    int equals = directive.indexOf('=');
                    if (equals <= 0) {
                        continue;
                    }
                    if (!"for".equalsIgnoreCase(directive.substring(0, equals).trim())) {
                        continue;
                    }
                    String hop = normalizeHop(directive.substring(equals + 1));
                    if (hop != null) {
                        chain.add(hop);
                    }
                }
            }
        }
        return chain;
    }

    /** 去掉引号、端口与 IPv6 方括号；非法 IP 字面量返回 null */
    private static String normalizeHop(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw.trim();
        if (value.startsWith("\"") && value.endsWith("\"") && value.length() > 1) {
            value = value.substring(1, value.length() - 1).trim();
        }
        if (value.startsWith("[")) {
            int end = value.indexOf(']');
            if (end < 0) {
                return null;
            }
            value = value.substring(1, end);
        } else if (value.indexOf(':') >= 0 && value.indexOf('.') >= 0) {
            // IPv4:port → 去掉端口；IPv6 字面量带多个冒号，不动
            value = value.substring(0, value.indexOf(':'));
        }
        if (value.isEmpty() || "unknown".equalsIgnoreCase(value)) {
            return null;
        }
        return TrustedProxyCatalog.parseIp(value) == null ? null : value;
    }

    /** 解析出的客户端地址 + 来源（socket / forwarded） */
    public record ClientAddress(String ip, String source) {
    }
}
