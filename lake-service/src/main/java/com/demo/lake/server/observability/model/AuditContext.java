package com.demo.lake.server.observability.model;

import com.demo.lake.server.support.InstanceIdentity;
import org.springframework.web.server.ServerWebExchange;

import java.util.List;
import java.util.Map;

/**
 * 一条审计事件的写入上下文：哪些请求属性的值会提升为 {@code lake_audit.events} 的列
 * （G04_DESIGN §3.8.3）。
 *
 * <p>由 {@code RequestIdFilter}（request_id / instance_id）与 {@code ApiAuthWebFilter}
 * （roles / client_ip / client_ip_source / gateway）写进 exchange attribute，控制器与
 * {@code ClientIdentity} 读出来交给 {@code AuditService.record(..., context)}。
 * 用 exchange attribute 而不是 ThreadLocal：WebFlux 的阻塞段会切到虚拟线程，
 * ThreadLocal 在 {@code subscribeOn(blocking)} 之后读不到；attribute 本身是并发安全的 Map。</p>
 *
 * <p>没有请求上下文的调用方（批作业后台线程等）用 {@link #system()}：只带 instance_id，
 * 其余列为空，事件照常入库并进链。</p>
 */
public record AuditContext(
        List<String> roles,
        String clientIp,
        String clientIpSource,
        String requestId,
        String instanceId,
        String gateway) {

    /** 客户端地址来源：只取 socket 地址（默认，未信任代理或没带转发头） */
    public static final String IP_SOURCE_SOCKET = "socket";
    /** 客户端地址来源：可信代理的 Forwarded / X-Forwarded-For */
    public static final String IP_SOURCE_FORWARDED = "forwarded";

    public static final String ATTR_ROLES = "lake.audit.roles";
    public static final String ATTR_CLIENT_IP = "lake.audit.clientIp";
    public static final String ATTR_CLIENT_IP_SOURCE = "lake.audit.clientIpSource";
    public static final String ATTR_REQUEST_ID = "lake.audit.requestId";
    public static final String ATTR_GATEWAY = "lake.audit.gateway";

    /** 批作业 / 定时任务等没有 HTTP 请求的调用方 */
    public static AuditContext system() {
        return new AuditContext(List.of(), null, IP_SOURCE_SOCKET, null, InstanceIdentity.id(), null);
    }

    /** 控制器侧读取当前请求的上下文；attribute 缺失时按系统上下文兜底 */
    public static AuditContext of(ServerWebExchange exchange) {
        if (exchange == null) {
            return system();
        }
        Map<String, Object> attributes = exchange.getAttributes();
        List<String> roles = attributes.get(ATTR_ROLES) instanceof List<?> raw
                ? raw.stream().map(String::valueOf).toList() : List.of();
        String clientIp = attributes.get(ATTR_CLIENT_IP) instanceof String ip ? ip : null;
        String clientIpSource = attributes.get(ATTR_CLIENT_IP_SOURCE) instanceof String source
                ? source : IP_SOURCE_SOCKET;
        String requestId = attributes.get(ATTR_REQUEST_ID) instanceof String id ? id : null;
        String gateway = attributes.get(ATTR_GATEWAY) instanceof String value ? value : null;
        return new AuditContext(roles, clientIp, clientIpSource, requestId, InstanceIdentity.id(), gateway);
    }

    /** roles 列存逗号分隔（与接口 X-Forwarded-Roles 一致），不建关联表 */
    public String rolesText() {
        return roles == null || roles.isEmpty() ? null : String.join(",", roles);
    }
}
