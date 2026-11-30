package com.demo.lake.server.support;

import org.springframework.http.server.reactive.ServerHttpRequest;

import java.net.InetSocketAddress;
import java.security.Principal;

/**
 * 从请求入参提取调用方身份：审计 actor 与客户端地址。
 *
 * <p>原先三个控制器各写了一份「principal 为空就落 anonymous」的判断，访问日志过滤器又独立解析一次 IP，
 * 语义收口到此处：唯一的提取入口是 {@link #remoteAddress(ServerHttpRequest)}，两种呈现策略各自只做格式化——
 * 审计用可空的 {@link #clientIp(ServerHttpRequest)}（原文保险箱允许空 IP），
 * 日志用带兜底的 {@link #clientAddress(ServerHttpRequest)}。</p>
 */
public final class ClientIdentity {

    private ClientIdentity() {
    }

    /** 审计 actor / 配额分桶键；Principal 缺失时退回 anonymous */
    public static String actor(Principal principal) {
        return principal == null || principal.getName() == null ? "anonymous" : principal.getName();
    }

    /** 审计 IP：远端地址解析不到时返回 null */
    public static String clientIp(ServerHttpRequest http) {
        InetSocketAddress remote = remoteAddress(http);
        return remote == null || remote.getAddress() == null ? null : remote.getAddress().getHostAddress();
    }

    /** 访问日志地址：没有远端地址时回落 "-"，地址未解析（仅有主机名）时用主机名 */
    public static String clientAddress(ServerHttpRequest http) {
        InetSocketAddress remote = remoteAddress(http);
        if (remote == null) {
            return "-";
        }
        return remote.getAddress() != null ? remote.getAddress().getHostAddress() : remote.getHostString();
    }

    /** 唯一的远端地址提取入口；请求或地址缺失时返回 null */
    private static InetSocketAddress remoteAddress(ServerHttpRequest http) {
        return http == null ? null : http.getRemoteAddress();
    }
}
