package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ApiErrorWriter;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.exception.ErrorMapper;
import com.demo.lake.server.filter.RequestIdFilter;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.support.ClientIdentity;
import com.demo.lake.server.support.TrustedProxyCatalog;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.util.UriUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * API 鉴权：HTTP Basic + 静态账号，无会话（每次请求都带凭据）。
 *
 * <p>为什么不上 Spring Security：本项目为了离线可构建锁定了 Boot 4 + Spring Security 7.0.x，
 * 本地仓库里没有完全对齐的 starter；对 demo 来说一个无状态 Basic 过滤器足够，而且行为完全可控。
 * 生产环境把 {@code lake.security.mode} 设为 external：网关完成认证后注入身份头，
 * 服务只认带共享密钥的请求；没配密钥时一律拒绝（fail closed）。见 docs/SECURITY.md。</p>
 *
 * <p>角色是接口级的：QUERY 能查表和跑 SQL，审计事件列表 QUERY / AUDITOR 都能看，BATCH 才能触发作业和看 actuator 指标；
 * 静态页面与健康检查公开，否则 K8s 探针和浏览器入口都会 401。</p>
 *
 * <p>G04.1 加固（docs/G04_DESIGN.md §3.1）：</p>
 * <ul>
 *   <li>{@code X-Forwarded-Roles} 只保留 {@code lake.security.roles-allowed} 里的值，未知值丢弃并记
 *       {@code auth.denied{reason=unknown-role}}，不 500、也不静默当管理员；</li>
 *   <li>客户端地址经 {@link TrustedProxyCatalog} 解析（只有可信代理的转发头才算数），
 *       写进 exchange attribute 供审计用；</li>
 *   <li>认证失败限速按「账号 + IP」与「IP」两个维度，{@code local} 与 {@code external} 都接入——
 *       external 下错误共享密钥按 IP 限速，否则网关密钥可被在线爆破。</li>
 * </ul>
 */
@Component
// 排在安全响应头、requestId 与访问日志之后：401/403 也要带安全头、进访问日志、带 traceId
@Order(Ordered.HIGHEST_PRECEDENCE + 3)
@Slf4j
@RequiredArgsConstructor
public class ApiAuthWebFilter implements WebFilter {

    /** external 模式：只有带正确共享密钥的请求，身份头才会被信任 */
    public static final String HEADER_SHARED_SECRET = "X-Auth-Shared-Secret";
    public static final String HEADER_FORWARDED_USER = "X-Forwarded-User";
    public static final String HEADER_OAUTH_USER = "X-Auth-Request-User";
    public static final String HEADER_FORWARDED_ROLES = "X-Forwarded-Roles";
    /** 网关实例标识（可选）：写进审计的 gateway 字段，排查是哪台网关转发的 */
    public static final String HEADER_GATEWAY = "X-Gateway-Id";

    /** 网关身份头白名单（G04_DESIGN §3.1.2 / §3.2.3）：非空、最长 64、只允许常见用户名安全字符 */
    private static final Pattern IDENTITY_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private final LakeProperties properties;
    private final AuditService auditService;
    private final LakeMetrics metrics;
    private final AuthAttemptGuard authAttemptGuard;
    private final TrustedProxyCatalog trustedProxies;
    private final Scheduler blocking;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        LakeProperties.Security conf = properties.getSecurity();
        if (!conf.isEnabled()) {
            return chain.filter(exchange);
        }

        // 角色匹配必须用与 Spring 路由同一口径的解码后路径：原始 path 上的 %61 / ;matrix 参数
        // 能绕过前缀匹配（/api/%61udit/sql/... 路由到审计原文，却匹配到兜底的无角色要求）。
        String path = canonicalPath(exchange.getRequest().getPath().value());
        ClientIdentity.ClientAddress clientAddress =
                ClientIdentity.resolve(exchange.getRequest(), trustedProxies);
        // 审计上下文先进 exchange attribute：公开端点与任何拒绝分支记的事件都带真实客户端地址
        exchange.getAttributes().put(AuditContext.ATTR_REQUEST_ID, RequestIdFilter.requestId(exchange));
        exchange.getAttributes().put(AuditContext.ATTR_CLIENT_IP, clientAddress.ip());
        exchange.getAttributes().put(AuditContext.ATTR_CLIENT_IP_SOURCE, clientAddress.source());
        if (exchange.getRequest().getHeaders().getFirst(HEADER_GATEWAY) != null) {
            exchange.getAttributes().put(AuditContext.ATTR_GATEWAY,
                    exchange.getRequest().getHeaders().getFirst(HEADER_GATEWAY));
        }
        if (path == null) {
            // 编码非法、包含 . / .. 段或解码后带路径分隔符：直接拒绝，避免鉴权与路由口径不一致
            return ApiErrorWriter.write(exchange,
                    ErrorMapper.map(new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "请求路径不合法",
                            Map.of("reason", "invalid-path"))),
                    RequestIdFilter.requestId(exchange));
        }
        if (isPublic(path)) {
            return chain.filter(exchange);
        }

        HttpMethod requestMethod = exchange.getRequest().getMethod();
        List<String> required = requiredRoles(path, requestMethod);

        String user;
        List<String> roles;
        AuditContext auditContext = AuditContext.of(exchange);
        Mono<Void> pendingAudit = Mono.empty();

        if (isExternal(conf)) {
            var headers = exchange.getRequest().getHeaders();
            String ip = clientAddress.ip();
            // external 下认证前没有可信账号：只查 IP 桶，不能用固定账号桶否则一个 IP 锁死所有 IP
            if (authAttemptGuard.isLimited(null, ip)) {
                return auditThenDeny("auth.denied", "anonymous",
                        Map.of("path", path, "reason", "rate-limited"), auditContext,
                        exchange, ErrorCode.AUTH_RATE_LIMITED, "认证失败次数过多，请稍后再试",
                        Map.of("reason", "rate-limited"));
            }
            String presentedSecret = headers.getFirst(HEADER_SHARED_SECRET);
            if (presentedSecret == null || presentedSecret.isBlank()) {
                log.debug("网关共享密钥缺失: path={}", path);
                return auditThenDeny("auth.denied", "anonymous",
                        Map.of("path", path, "reason", "missing-shared-secret"), auditContext,
                        exchange, ErrorCode.AUTH_GATEWAY_CREDENTIALS_INVALID, "缺少网关凭据",
                        Map.of("reason", "missing-shared-secret"));
            }
            // 密钥没配或不对就一律拒绝：绝不能因为「两边都是 null」而放过去
            if (conf.getSharedSecret() == null || conf.getSharedSecret().isBlank()
                    || !constantEquals(conf.getSharedSecret(), presentedSecret)) {
                authAttemptGuard.recordFailure(null, ip);
                log.debug("网关共享密钥校验失败: path={}", path);
                return auditThenDeny("auth.denied", "anonymous",
                        Map.of("path", path, "reason", "bad-shared-secret"), auditContext,
                        exchange, ErrorCode.AUTH_GATEWAY_CREDENTIALS_INVALID, "网关凭据无效",
                        Map.of("reason", "bad-shared-secret"));
            }
            String candidateUser = firstNonBlank(
                    headers.getFirst(HEADER_FORWARDED_USER), headers.getFirst(HEADER_OAUTH_USER));
            if (candidateUser == null) {
                authAttemptGuard.recordFailure(null, ip);
                return auditThenDeny("auth.denied", "anonymous",
                        Map.of("path", path, "reason", "missing-identity"), auditContext,
                        exchange, ErrorCode.AUTH_MISSING_IDENTITY, "缺少身份头",
                        Map.of("reason", "missing-identity"));
            }
            if (!isValidIdentity(candidateUser)) {
                authAttemptGuard.recordFailure(null, ip);
                log.warn("网关注入的身份头不合法: path={} length={}", path, candidateUser.length());
                return auditThenDeny("auth.denied", "anonymous",
                        Map.of("path", path, "reason", "invalid-identity"), auditContext,
                        exchange, ErrorCode.AUTH_MISSING_IDENTITY, "身份头不合法",
                        Map.of("reason", "invalid-identity"));
            }
            user = candidateUser;
            RoleParse parsed = parseAllowedRoles(headers.getFirst(HEADER_FORWARDED_ROLES),
                    conf.getRolesAllowed());
            roles = parsed.roles();
            if (!parsed.unknown().isEmpty()) {
                // 未知角色丢弃 + 告警：不 500，也不把未知名当管理员
                // external 只消费 IP 桶（isLimited(null, ip)），不要写入没有消费方的账号桶
                authAttemptGuard.recordFailure(null, ip);
                log.warn("丢弃未知角色: user={} unknown={}", user, parsed.unknown());
                pendingAudit = recordAsync("auth.denied", user,
                        Map.of("path", path, "reason", "unknown-role",
                                "unknown_roles", String.join(",", parsed.unknown())),
                        auditContext);
            }
        } else {
            Credentials credentials = parseBasic(exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
            if (credentials == null) {
                return deny(exchange, ErrorCode.AUTH_MISSING_CREDENTIALS, "需要登录",
                        Map.of("reason", "missing-credentials"));
            }
            String ip = clientAddress.ip();
            if (authAttemptGuard.isLimited(credentials.username(), ip)) {
                return auditThenDeny("auth.denied", credentials.username(),
                        Map.of("path", path, "reason", "rate-limited"), auditContext,
                        exchange, ErrorCode.AUTH_RATE_LIMITED, "登录失败次数过多，请稍后再试",
                        Map.of("reason", "rate-limited"));
            }
            LakeProperties.Security.Account account = conf.getAccounts().stream()
                    .filter(candidate -> constantEquals(candidate.getUsername(), credentials.username()))
                    .filter(candidate -> passwordMatches(candidate.getPassword(), credentials.password()))
                    .findFirst().orElse(null);
            if (account == null) {
                authAttemptGuard.recordFailure(credentials.username(), ip);
                log.debug("认证失败: path={} user={}", path, credentials.username());
                return auditThenDeny("auth.failed", credentials.username(),
                        Map.of("path", path, "reason", "bad-credentials"), auditContext,
                        exchange, ErrorCode.AUTH_BAD_CREDENTIALS, "用户名或密码错误",
                        Map.of("reason", "bad-credentials"));
            }
            authAttemptGuard.clear(credentials.username());
            user = account.getUsername();
            roles = account.getRoles();
        }

        exchange.getAttributes().put(AuditContext.ATTR_ROLES, List.copyOf(roles));
        String actor = user;
        List<String> grantedRoles = List.copyOf(roles);
        Mono<Void> auditGate = pendingAudit;
        return auditGate.then(Mono.defer(() -> {
            if (!required.isEmpty() && required.stream().noneMatch(grantedRoles::contains)) {
                String need = String.join("/", required);
                log.debug("权限不足: path={} user={} need={}", path, actor, need);
                return auditThenDeny("auth.denied", actor,
                        Map.of("path", path, "reason", "insufficient-role", "required_role", need),
                        auditContext, exchange, ErrorCode.AUTH_INSUFFICIENT_ROLE,
                        "账号没有 " + String.join(" 或 ", required) + " 权限",
                        Map.of("reason", "insufficient-role", "required_roles", need));
            }

            ApiPrincipal principal = new ApiPrincipal(actor, grantedRoles);
            // 下游控制器通过 Principal 拿到用户名，查询配额按账号分桶
            Mono<Void> chainResult = chain.filter(exchange.mutate().principal(Mono.just(principal)).build());
            if (path.startsWith("/actuator/")
                    && !HttpMethod.GET.equals(requestMethod) && !HttpMethod.HEAD.equals(requestMethod)) {
                // 运维写操作成功也留痕；权限不足的尝试已由上面的 auth.denied 记录
                return chainResult.then(recordAsync("actuator.write", actor,
                        Map.of("path", path, "method", requestMethod.name()), auditContext));
            }
            return chainResult;
        }));
    }

    /**
     * 静态页面、健康检查、错误页、接口文档与登录入口公开；其余一律要认证。
     *
     * <p>/api/auth/session 与 /api/auth/login 自己解析 Basic 头或请求体：
     * 它们不能先被过滤器challenge，否则登录页一加载就会弹浏览器原生登录框。</p>
     */
    static boolean isPublic(String path) {
        return path.equals("/api/auth/session") || path.equals("/api/auth/login")
                || path.equals("/") || path.equals("/index.html") || path.equals("/favicon.ico")
                // 落地页的探测脚本：CSP 禁止内联脚本，跳转逻辑只能放在这个同源文件里
                || path.equals("/entry.js")
                || path.equals("/error")
                || path.equals("/ui") || path.startsWith("/ui/")
                || path.equals("/actuator/health") || path.startsWith("/actuator/health/")
                || path.equals("/actuator/info")
                // Swagger UI 与 OpenAPI 描述：文档本身不暴露数据，先让人看得到；
                // 真正的 /api/** 仍要认证，Describe 里声明了 basicAuth，可点 Authorize 后在线调试
                || path.equals("/swagger-ui.html") || path.startsWith("/swagger-ui/")
                || path.startsWith("/webjars/")
                || path.equals("/v3/api-docs") || path.startsWith("/v3/api-docs/");
    }

    /**
     * 把原始请求路径归一成与 Spring 路由匹配同口径的字符串：按段做一次 UTF-8 百分号解码，
     * 去掉 {@code ;} 之后的 matrix 参数（Spring 的 PathPattern 两者都这么比）。
     *
     * <p>解码后出现 {@code .} / {@code ..} 段、段内路径分隔符、控制字符，或路径里有<br>空段（双斜杠），
     * 直接返回 {@code null} 让调用方 fail closed：这些都没有合法业务用法，却是绕过前缀匹配的常见载体。</p>
     */
    static String canonicalPath(String rawPath) {
        if (rawPath == null || rawPath.isEmpty()) {
            return "/";
        }
        if (!rawPath.startsWith("/")) {
            return null;
        }
        String[] segments = rawPath.split("/", -1);
        StringBuilder out = new StringBuilder(rawPath.length());
        for (int i = 0; i < segments.length; i++) {
            String segment = segments[i];
            int semicolon = segment.indexOf(';');
            if (semicolon >= 0) {
                segment = segment.substring(0, semicolon);
            }
            String decoded;
            try {
                decoded = UriUtils.decode(segment, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                return null;
            }
            boolean leadingOrTrailing = i == 0 || i == segments.length - 1;
            if (decoded.isEmpty() && !leadingOrTrailing) {
                return null;
            }
            if (".".equals(decoded) || "..".equals(decoded)
                    || decoded.indexOf('/') >= 0 || decoded.indexOf('\\') >= 0) {
                return null;
            }
            for (int j = 0; j < decoded.length(); j++) {
                char ch = decoded.charAt(j);
                if (ch < 0x20 || ch == 0x7f) {
                    return null;
                }
            }
            if (i > 0) {
                out.append('/');
            }
            out.append(decoded);
        }
        return out.toString();
    }

    /**
     * 路径 → 允许的角色集合，命中任一即可；空集合表示认证通过即可。
     *
     * <p>审计事件列表同时接受 QUERY 与 AUDITOR：列表只有身份/动作/结果 + SQL 指纹，
     * 不含原文；若只放 QUERY，auditor 能读原文却看不到列表，只能靠别人贴 event_id。</p>
     *
     * <p>表采样同理：按角色切脱敏视图，AUDITOR 档要读基础表明文，所以单独放行。
     * 其余查询/表清单仍只给 QUERY。</p>
     */
    static List<String> requiredRoles(String path, HttpMethod method) {
        if (path.startsWith("/api/tables") && path.endsWith("/sample")) {
            return List.of("QUERY", "AUDITOR");
        }
        // 治理总览只读聚合（含审计异常）：AUDITOR 也要能看，避免审计账号进总览页 403
        if (path.equals("/api/governance/overview")) {
            return List.of("QUERY", "AUDITOR");
        }
        // 质量阈值配置：读取配置是 QUERY，修改/恢复默认是写操作，需要 BATCH
        if (path.startsWith("/api/governance/dq/thresholds") && !HttpMethod.GET.equals(method)) {
            return List.of("BATCH");
        }
        // 告警确认与手动评估是写操作，需要 BATCH；告警历史查询仍是 QUERY
        if (path.equals("/api/pipeline/alerts/evaluate") || path.matches("/api/pipeline/alerts/[^/]+/ack")) {
            return List.of("BATCH");
        }
        // 导出审批（PRD Q7）：决策是独立审批人特权；申请与列表申请人/审批人都能进
        if (path.equals("/api/exports/approvals")
                || path.startsWith("/api/exports/approvals/")) {
            return path.matches("/api/exports/approvals/[^/]+/decision")
                    ? List.of(ExportApprovalService.ROLE_APPROVER)
                    : List.of("QUERY", ExportApprovalService.ROLE_APPROVER);
        }
        if (path.startsWith("/api/query") || path.startsWith("/api/tables")
                || path.startsWith("/api/semantics") || path.startsWith("/api/governance")
                || path.startsWith("/api/pipeline")
                || path.equals("/api/config")
                || path.equals("/api/reports") || path.startsWith("/api/reports/")) {
            return List.of("QUERY");
        }
        if (path.startsWith("/api/batch")) {
            // 看列表/详情只读，触发作业才是特权操作。
            // /api/batch/runs 是列表查询，虽为收拢参数改成 POST，仍只需 QUERY；
            // 必须精确匹配——/api/batch/runs/{id}/cancel 等 POST 仍是 BATCH 特权。
            if (path.equals("/api/batch/runs")) {
                return List.of("QUERY");
            }
            return List.of(HttpMethod.GET.equals(method) ? "QUERY" : "BATCH");
        }
        // 原文保险箱、链校验与合规报告导出是特权数据 / 特权操作：普通 BATCH / QUERY 角色也不够，必须 AUDITOR
        if (path.equals("/api/audit/report/export")
                || path.startsWith("/api/audit/sql") || path.startsWith("/api/audit/verify")) {
            return List.of("AUDITOR");
        }
        if (path.startsWith("/api/audit")) {
            return List.of("QUERY", "AUDITOR");
        }
        if (path.startsWith("/actuator/")) {
            // 读指标给 BATCH；写操作（改日志级别等）是运维特权，不能「有批权限就行」
            return HttpMethod.GET.equals(method) || HttpMethod.HEAD.equals(method)
                    ? List.of("BATCH") : List.of("OPS");
        }
        return List.of();
    }

    /** external 模式才信任网关头；mode 拼错时按 local 处理，避免误把身份头当凭据 */
    public static boolean isExternal(LakeProperties.Security conf) {
        return "external".equalsIgnoreCase(conf.getMode());
    }

    /** 允许多个身份头别名（oauth2-proxy 用 X-Auth-Request-User），取第一个非空的 */
    public static String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value.trim();
            }
        }
        return null;
    }

    /** 身份头字符集白名单：只允许字母数字与 . _ -，长度 1..64（先 trim 再判） */
    public static boolean isValidIdentity(String value) {
        return value != null && IDENTITY_PATTERN.matcher(value).matches();
    }

    /** X-Forwarded-Roles：逗号分隔，去空白与重复；空值就是没有任何角色 */
    public static List<String> parseForwardedRoles(String value) {
        List<String> roles = new ArrayList<>();
        if (value == null || value.isBlank()) {
            return roles;
        }
        for (String part : value.split(",")) {
            String role = part.trim();
            if (!role.isEmpty() && !roles.contains(role)) {
                roles.add(role);
            }
        }
        return roles;
    }

    /**
     * 按允许列表过滤网关下发的角色：只保留允许值，未知值单独返回给调用方记审计。
     * allowed 为空时回退到默认五角色，避免配置漏写把所有人挡在门外。
     */
    public static RoleParse parseAllowedRoles(
            String headerValue,
            List<String> allowed) {
        List<String> allowList = allowed == null || allowed.isEmpty()
                ? LakeProperties.Security.DEFAULT_ROLES : allowed;
        List<String> kept = new ArrayList<>();
        List<String> unknown = new ArrayList<>();
        for (String role : parseForwardedRoles(headerValue)) {
            if (allowList.contains(role)) {
                if (!kept.contains(role)) {
                    kept.add(role);
                }
            } else if (!unknown.contains(role)) {
                unknown.add(role);
            }
        }
        return new RoleParse(List.copyOf(kept), List.copyOf(unknown));
    }

    /** Basic 凭据解析；大小写不敏感 scheme，用户名里允许冒号（只按第一个冒号切） */
    public static Credentials parseBasic(String header) {
        if (header == null || !header.regionMatches(true, 0, "Basic ", 0, 6)) {
            return null;
        }
        String encoded = header.substring(6).trim();
        if (encoded.isEmpty()) {
            return null;
        }
        String decoded;
        try {
            decoded = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return null;
        }
        int colon = decoded.indexOf(':');
        return colon < 0 ? null : new Credentials(decoded.substring(0, colon), decoded.substring(colon + 1));
    }

    /** {noop} 前缀表示明文；生产应接 IdP / bcrypt，这里只防「密码写反了」这种低级错误 */
    public static boolean passwordMatches(String configured, String given) {
        if (configured == null) {
            return false;
        }
        String expected = configured.startsWith("{noop}") ? configured.substring(6) : configured;
        return constantEquals(expected, given);
    }

    /** 定长比较，避免用 equals 泄露前缀信息（demo 里也顺手做对） */
    public static boolean constantEquals(String account, String other) {
        if (account == null || other == null) {
            return false;
        }
        return MessageDigest.isEqual(account.getBytes(StandardCharsets.UTF_8), other.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 鉴权失败与 Controller 异常走同一条错误体链路：不再自己拼第二套 JSON。
     *
     * <p>{@code details} 里带机器可判的 reason（以及角色拒绝时的 required_roles），
     * 文案只给人看；429 的 Retry-After 也由 {@link ApiErrorWriter} 统一补上。</p>
     */
    private Mono<Void> deny(
            ServerWebExchange exchange,
            ErrorCode code,
            String message,
            Map<String, Object> details) {
        String reason = String.valueOf(details.getOrDefault("reason", "unknown"));
        metrics.authDenied(reason);
        Mono<Void> audit = Mono.empty();
        if (code == ErrorCode.AUTH_MISSING_CREDENTIALS) {
            audit = recordAsync("auth.denied", "anonymous",
                    Map.of("path", exchange.getRequest().getPath().value(), "reason", reason),
                    AuditContext.of(exchange));
        }
        ServerHttpResponse response = exchange.getResponse();
        if (code == ErrorCode.AUTH_MISSING_CREDENTIALS) {
            // 只在「根本没带凭据」时挑战：浏览器据此弹原生登录框并缓存凭据。
            // 已经带了 Basic 头但口令错/过期时再挑战只会反复弹框，控制台自己的登录页会接手。
            response.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE,
                    "Basic realm=\"" + properties.getSecurity().getRealm() + "\", charset=\"UTF-8\"");
        }
        ApiException rejection = new ApiException(code, message, details);
        return audit.then(ApiErrorWriter.write(
                exchange,
                ErrorMapper.map(rejection),
                RequestIdFilter.requestId(exchange)));
    }

    /** 在 blocking 调度器上写审计（高价值事件可能等 200ms），不占用 Netty 事件循环 */
    private Mono<Void> recordAsync(
            String event,
            String actor,
            Map<String, Object> fields,
            AuditContext auditContext) {
        return Mono.fromRunnable(() -> auditService.record(event, actor, fields, auditContext))
                .subscribeOn(blocking)
                .then();
    }

    private Mono<Void> auditThenDeny(
            String event,
            String actor,
            Map<String, Object> fields,
            AuditContext auditContext,
            ServerWebExchange exchange,
            ErrorCode code,
            String message,
            Map<String, Object> details) {
        return recordAsync(event, actor, fields, auditContext)
                .then(deny(exchange, code, message, details));
    }

    /** 允许列表过滤后的结果：放行的角色 + 被丢弃的未知角色 */
    public record RoleParse(List<String> roles, List<String> unknown) {
    }

    public record Credentials(String username, String password) {
    }
}
