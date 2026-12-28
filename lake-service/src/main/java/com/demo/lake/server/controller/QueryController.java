package com.demo.lake.server.controller;

import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.governance.MaskingCatalog;
import com.demo.lake.server.batch.model.JobView;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ErrorMapper;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.filter.RequestIdFilter;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.query.model.QueryEvent;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.TableInfo;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.query.service.ResultExportWriter;
import com.demo.lake.server.security.ApiPrincipal;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.Principal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** 即席查询接口：/api/query 为主，另附表清单、采样、配置回显；/api/query/stream 是 SSE 版本 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "即席查询", description = "Trino SQL 查询（同步 / SSE）、表清单与采样。需要 QUERY 角色")
public class QueryController {

    private static final DateTimeFormatter EXPORT_TIMESTAMP = DateTimeFormatter
            .ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC);

    private final QueryService queryService;
    private final AuditService auditService;
    private final AuditTextStore auditTextStore;
    private final LakeMetrics metrics;
    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final Scheduler blocking;
    private final ExportApprovalService approvalService;

    public record QueryRequest(
            @Schema(description = "SQL 文本；只读白名单：select / with / show / describe / explain，必须单条语句",
                    example = "select * from lake.default.orders limit 10") String sql,
            @Schema(description = "最多返回行数；不传用 lake.query.max-rows", example = "100")
            Integer maxRows) {
    }

    @Operation(summary = "同步执行 SQL", description = "返回列定义、行、耗时与 truncated 标记。受并发与每分钟配额约束")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "查询结果"),
            @ApiResponse(responseCode = "400", description = "QUERY_SQL_INVALID / QUERY_SQL_FAILED：SQL 不合法或执行失败"),
            @ApiResponse(responseCode = "429", description = "QUOTA_EXCEEDED：查询配额超限（并发数或每分钟次数）"),
            @ApiResponse(responseCode = "503", description = "QUERY_ENGINE_UNAVAILABLE：Trino 暂不可用")
    })
    @PostMapping("/query")
    public Mono<QueryResult> query(@RequestBody QueryRequest request,
                                   @Parameter(hidden = true)
                                   Principal principal,
                                   @Parameter(hidden = true)
                                   ServerHttpRequest http,
                                   @Parameter(hidden = true)
                                   ServerWebExchange exchange) {
        // 配额只罩用户发起的查询：内部读运行历史走 QueryService，不占名额
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = clientIp(auditContext, http);
        // 有终态（成功/失败）后框架还可能 cancel 一次做收尾，别把它当成客户端主动断开再记一条
        AtomicBoolean settled = new AtomicBoolean();
        return queryService.queryWithQuota(actor, request.sql(), request.maxRows())
                .doOnSuccess(result -> {
                    settled.set(true);
                    metrics.queryExecuted(true, result.elapsedMs(), result.rows().size());
                    auditQuery(actor, ip, request.sql(), "success", result.rows().size(), auditContext);
                })
                .doOnError(e -> {
                    settled.set(true);
                    metrics.queryExecuted(false, 0, 0);
                    auditQuery(actor, ip, request.sql(), "error", 0, auditContext);
                })
                .doOnCancel(() -> {
                    if (!settled.get()) {
                        auditCancelled(actor, ip, request.sql(), auditContext);
                    }
                });
    }

    @Operation(summary = "导出 SQL 查询结果（Excel）",
            description = """
                    与 /api/query 同样的只读守卫、配额与截断；服务端生成带溯源水印的 .xlsx，
                    写 query.export 审计（高价值事件）。PRD Q7：默认须先在 /api/exports/approvals 申请审批，
                    并在 X-Export-Approval 请求头携带已批准且未使用的审批单号；成功后一次性消费。""")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "带水印的 Excel 文件（X-Truncated 标记是否截断）"),
            @ApiResponse(responseCode = "400", description = "QUERY_SQL_INVALID / QUERY_SQL_FAILED：SQL 不合法或执行失败"),
            @ApiResponse(responseCode = "403", description = "EXPORT_APPROVAL_REQUIRED / EXPORT_APPROVAL_INVALID：缺少或未通过审批"),
            @ApiResponse(responseCode = "429", description = "QUOTA_EXCEEDED：查询配额超限"),
            @ApiResponse(responseCode = "503", description = "QUERY_ENGINE_UNAVAILABLE：Trino 暂不可用")
    })
    @PostMapping("/query/export")
    public Mono<ResponseEntity<byte[]>> export(@RequestBody QueryRequest request,
                                               @Parameter(hidden = true)
                                               Principal principal,
                                               @Parameter(hidden = true)
                                               ServerHttpRequest http,
                                               @Parameter(hidden = true)
                                               ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = clientIp(auditContext, http);
        String approvalHeader = exchange == null ? null
                : exchange.getRequest().getHeaders().getFirst(ExportApprovalService.HEADER_APPROVAL);
        // 审批门控在 SQL 校验与查询之前：缺少/无效审批单直接 403，不占配额也不执行 SQL；
        // 指纹只在审批单归属/类型/状态/时效都通过后计算，用于绑定导出内容
        ExportApprovalService.Approval approval = approvalService.authorizeWithFingerprint(
                actor, ExportApprovalService.TYPE_QUERY, approvalHeader,
                () -> ExportApprovalService.queryFingerprint(
                        request.sql(), properties.getQuery().isAllowWrites()),
                auditContext);
        String requestFp = approval.approved()
                ? approval.requestFp()
                : ExportApprovalService.queryFingerprint(
                        request.sql(), properties.getQuery().isAllowWrites());
        boolean watermarkEnabled = properties.getExport().isWatermarkEnabled();
        // 与 /api/query 同口径：客户端中途断开（浏览器取消下载/关页）也要留痕，
        // 已到终态后框架可能再 cancel 一次，用 settled 防重复
        AtomicBoolean settled = new AtomicBoolean();
        return queryService.queryWithQuota(actor, request.sql(), request.maxRows())
                .map(result -> {
                    settled.set(true);
                    ResultExportWriter.Watermark watermark = watermark(approval, actor, requestFp);
                    byte[] body = watermarkEnabled
                            ? ResultExportWriter.toXlsx(result, "query", watermark)
                            : ResultExportWriter.toXlsx(result, "query");
                    approvalService.consume(approval.approvalId(), actor, auditContext);
                    metrics.queryExecuted(true, result.elapsedMs(), result.rows().size());
                    // 导出是数据离开服务端：query.export 属于高价值事件（同步等写入），
                    // 事件确实入队后才把原文写进保险箱，避免留下孤儿原文
                    String eventId = auditService.recordIfEnqueued("query.export", actor, Map.of(
                            "sql_fp", AuditService.fingerprint(request.sql()),
                            "sql_len", String.valueOf(request.sql() == null ? 0 : request.sql().length()),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "outcome", "success",
                            "rows", String.valueOf(result.rows().size()),
                            "truncated", String.valueOf(result.truncated())), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, request.sql());
                    }
                    return exportResponse(body, result);
                })
                .doOnError(e -> {
                    settled.set(true);
                    metrics.queryExecuted(false, 0, 0);
                    auditService.record("query.export", actor, Map.of(
                            "sql_fp", AuditService.fingerprint(request.sql()),
                            "sql_len", String.valueOf(request.sql() == null ? 0 : request.sql().length()),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "outcome", "error",
                            "error_code", ErrorMapper.map(e).code().name()),
                            auditContext);
                })
                .doOnCancel(() -> {
                    if (!settled.get()) {
                        auditExportCancelled(actor, ip, request.sql(), requestFp,
                                approval, watermarkEnabled, auditContext);
                    }
                });
    }

    /** 构造导出水印：审批关闭时 approvalId 为空，仍记录导出人与时间以便事后溯源。 */
    private ResultExportWriter.Watermark watermark(
            ExportApprovalService.Approval approval,
            String actor,
            String requestFp) {
        return new ResultExportWriter.Watermark(
                actor, approval.approver(), approval.approvalId(),
                EXPORT_TIMESTAMP.format(Instant.now()), requestFp,
                properties.getExport().getWatermarkNotice());
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** 导出取消：写 query.export(outcome=cancelled) 并计失败/取消指标，DB 写卸到 blocking 线程 */
    private void auditExportCancelled(
            String actor,
            String ip,
            String sql,
            String requestFp,
            ExportApprovalService.Approval approval,
            boolean watermarkEnabled,
            AuditContext auditContext) {
        Mono.fromRunnable(() -> {
                    metrics.queryExecuted(false, 0, 0);
                    // 与成功路径同口径：事件确实入队（recordIfEnqueued 非 null）才写原文，
                    // store=file / 队列满 / 同步写超时时不留孤儿原文
                    String eventId = auditService.recordIfEnqueued("query.export", actor, Map.of(
                            "sql_fp", AuditService.fingerprint(sql),
                            "sql_len", String.valueOf(sql == null ? 0 : sql.length()),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "outcome", "cancelled",
                            "rows", "0"), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, sql);
                    }
                })
                .subscribeOn(blocking)
                .subscribe(
                        ignored -> { },
                        e -> log.warn("记录导出取消失败: {}", e.getMessage()));
    }

    /** 导出响应：附件名 + 截断标记 + no-store，避免中间层缓存导出文件 */
    private static ResponseEntity<byte[]> exportResponse(
            byte[] body,
            QueryResult result) {
        String filename = "query-" + EXPORT_TIMESTAMP.format(Instant.now()) + ".xlsx";
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_TYPE, ResultExportWriter.CONTENT_TYPE)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .header("X-Truncated", String.valueOf(result.truncated()))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(body);
    }

    /** 审计 / 原文保险箱用的客户端地址：优先取可信代理解析后的值，回退 socket 地址 */
    private static String clientIp(
            AuditContext auditContext,
            ServerHttpRequest http) {
        return auditContext.clientIp() != null ? auditContext.clientIp() : ClientIdentity.clientIp(http);
    }

    /**
     * 客户端中途断开（浏览器关页 / abort）也要留痕，否则长查询取消在审计里查不到。
     * cancel 信号跑在事件循环上，审计的 DB / 文件写必须卸到 blocking。
     */
    private void auditCancelled(
            String actor,
            String ip,
            String sql,
            AuditContext auditContext) {
        Mono.fromRunnable(() -> {
                    metrics.queryExecuted(false, 0, 0);
                    auditQuery(actor, ip, sql, "cancelled", 0, auditContext);
                })
                .subscribeOn(blocking)
                .subscribe(
                        ignored -> { },
                        e -> log.warn("记录查询取消失败: {}", e.getMessage()));
    }

    /** 审计日志只留指纹；原文（脱敏+加密）按需写进独立保险箱 */
    private void auditQuery(
            String actor,
            String ip,
            String sql,
            String outcome,
            int rows,
            AuditContext auditContext) {
        String eventId = auditService.record("query.execute", actor, Map.of(
                "sql_fp", AuditService.fingerprint(sql),
                "sql_len", String.valueOf(sql == null ? 0 : sql.length()),
                "outcome", outcome,
                "rows", String.valueOf(rows)), auditContext);
        auditTextStore.save(eventId, actor, ip, sql);
    }

    /**
     * 同一条 SQL 的流式版本：meta → rows(多批) → done，失败则 error。
     *
     * <p>用 POST 而不是 GET（EventSource 只支持 GET）：SQL 放 query string 会被访问日志完整记下来，
     * 也容易被 URL 长度限制卡住；前端用 fetch + ReadableStream 解帧，代价只是几十行解析代码。</p>
     *
     * <p>第一个事件发出前失败（配额 429 / SQL 不合法 400 / Trino 503）直接返回对应 HTTP 状态码，
     * 与同步接口一致；已经发过事件后响应已提交，只能降级成一条 error 事件。</p>
     */
    @Operation(summary = "流式执行 SQL（SSE）", description = """
            同一条 SQL 的流式版本，事件依次是 meta → rows(多批) → done。
            第一个事件发出前失败返回真实 HTTP 状态码（429/400/503）；已经发过事件后失败发 error 事件。
            用 POST 是为了把 SQL 放在 body 而不是 URL（避免访问日志记录原文和长度限制），
            前端需 fetch + ReadableStream 解帧，EventSource 不适用。
            """)
    @PostMapping(value = "/query/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<QueryEvent>> queryStream(@RequestBody QueryRequest request,
                                                         @Parameter(hidden = true)
                                                         Principal principal,
                                                         @Parameter(hidden = true)
                                                         ServerHttpRequest http,
                                                         @Parameter(hidden = true)
                                                         ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = clientIp(auditContext, http);
        // 已经发出过事件后响应就提交了，只能降级成 error 事件；
        // 一个事件都没发时（配额 429、SQL 不合法、Trino 503）让统一异常处理返回真正的状态码
        AtomicBoolean started = new AtomicBoolean();
        // 有终态（done/error）后框架还可能 cancel 一次做收尾，别重复记成 cancelled
        AtomicBoolean settled = new AtomicBoolean();
        return queryService.streamQueryWithQuota(actor, request.sql(), request.maxRows())
                .map(ev -> ServerSentEvent.builder(ev).event(ev.type()).build())
                .doOnNext(sse -> started.set(true))
                .onErrorResume(e -> {
                    if (!started.get()) {
                        return Flux.error(e);
                    }
                    ErrorMapper.Mapped mapped = ErrorMapper.map(e);
                    QueryEvent.Error event = QueryEvent.Error.of(
                            mapped.body(RequestIdFilter.requestId(exchange)));
                    return Flux.just(ServerSentEvent.<QueryEvent>builder(event)
                            .event("error")
                            .build());
                })
                .doOnNext(sse -> {
                    if (sse.data() instanceof QueryEvent.Done done) {
                        settled.set(true);
                        metrics.queryExecuted(true, done.elapsedMs(), done.rowCount());
                        auditQuery(actor, ip, request.sql(), "success", done.rowCount(), auditContext);
                    } else if (sse.data() instanceof QueryEvent.Error) {
                        settled.set(true);
                        metrics.queryExecuted(false, 0, 0);
                        auditQuery(actor, ip, request.sql(), "error", 0, auditContext);
                    }
                })
                // 还没发过事件就失败（配额 429 / SQL 不合法 / Trino 503）：没有 error 事件可挂，
                // 在这里补审计，行为与同步 /api/query 一致
                .doOnError(e -> {
                    settled.set(true);
                    metrics.queryExecuted(false, 0, 0);
                    auditQuery(actor, ip, request.sql(), "error", 0, auditContext);
                })
                .doOnCancel(() -> {
                    if (!settled.get()) {
                        auditCancelled(actor, ip, request.sql(), auditContext);
                    }
                });
    }

    @Operation(summary = "表清单", description = "读 information_schema，返回当前库的表及字段（字段 comment 即 DDL 里的中文名）")
    @GetMapping("/tables")
    public Mono<List<TableInfo>> tables(@Parameter(hidden = true) Principal principal) {
        return queryService.listTablesWithQuota(ClientIdentity.actor(principal));
    }

    @Operation(summary = "表采样", description = "按 limit 采样一张表；敏感表按角色走脱敏视图，返回结构与 /api/query 相同")
    @GetMapping("/tables/{table}/sample")
    public Mono<QueryResult> sample(
            @Parameter(description = "表名", example = "orders")
            @PathVariable
            String table,
            @Parameter(description = "采样行数，默认 10")
            @RequestParam(defaultValue = "10")
            int limit,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        MaskingCatalog.Access access = accessOf(principal);
        return queryService.sampleWithQuota(actor, table, limit, access)
                .doOnSuccess(result -> auditSample(actor, table, access, limit, "success", result.rowCount(),
                        auditContext))
                .doOnError(e -> auditSample(actor, table, access, limit, "error", 0, auditContext));
    }

    /**
     * 采样直接返回明细行（AUDITOR 档是基础表明文），必须留痕：谁、读了哪张表、用什么脱敏档、读了多少行。
     * 采样 SQL 由这几个参数唯一决定，不需要再写原文保险箱。
     */
    private void auditSample(String actor, String table, MaskingCatalog.Access access, int limit,
                             String outcome, int rows, AuditContext auditContext) {
        auditService.record("table.sample", actor, Map.of(
                "table", table,
                "access", access.name(),
                "limit", String.valueOf(limit),
                "outcome", outcome,
                "rows", String.valueOf(rows)), auditContext);
    }

    /** 服务角色 → 脱敏档位：AUDITOR 看明文，ANALYST 看 merchant_id 明文，其余一律最严 */
    static MaskingCatalog.Access accessOf(Principal principal) {
        if (principal instanceof ApiPrincipal api) {
            if (api.roles().contains("AUDITOR")) {
                return MaskingCatalog.Access.AUDITOR;
            }
            if (api.roles().contains("ANALYST")) {
                return MaskingCatalog.Access.ANALYST;
            }
        }
        return MaskingCatalog.Access.RESTRICTED;
    }

    /**
     * 配置回显：普通查询账号只拿页面要用的目录名与查询上限；
     * 内部拓扑（Trino / warehouse / HMS / 命令模板 / 连接池）只给 BATCH 及以上。
     * 关掉鉴权时按开发模式全量回显。
     */
    @Operation(summary = "生效配置回显",
            description = "QUERY 只回显目录名、查询上限与展示时区；BATCH/OPS 额外回显连接与作业执行拓扑")
    @GetMapping("/config")
    public Mono<Map<String, Object>> config(@Parameter(hidden = true) Principal principal) {
        return Mono.fromSupplier(() -> configMap(principal));
    }

    /** 纯读内存配置、不碰任何外部依赖，不需要调度到 blocking 线程池 */
    private Map<String, Object> configMap(Principal principal) {
        boolean internal = !properties.getSecurity().isEnabled() || hasRole(principal, "BATCH");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("catalog", platformConfig.catalogName());
        out.put("database", platformConfig.database());

        // 展示时区：前端渲染时刻/「今天」日界的唯一来源，不给页面自己硬编码 +08:00 的机会。
        // 对外面（QUERY 角色）也下发：它跟拓扑无关，改不了数据口径（docs/TIME_SEMANTICS.md 规则 6）
        Map<String, Object> display = new LinkedHashMap<>();
        display.put("zone", platformConfig.displayZone().getId());
        display.put("offsetMinutes", platformConfig.displayOffsetMinutes());
        out.put("display", display);

        Map<String, Object> query = new LinkedHashMap<>();
        query.put("maxRows", properties.getQuery().getMaxRows());
        query.put("timeoutSeconds", properties.getQuery().getTimeoutSeconds());
        query.put("allowWrites", properties.getQuery().isAllowWrites());
        if (internal) {
            query.put("poolSize", properties.getQuery().getPoolSize());
        }
        out.put("query", query);

        Map<String, Object> batch = new LinkedHashMap<>();
        batch.put("enabled", properties.getBatch().isEnabled());
        batch.put("allowedJobs", properties.getBatch().getAllowedJobs());
        // 页面卡片：白名单 ∩ LakeJobs.METAS。标题/描述只在 common 维护一份，前端纯渲染
        batch.put("jobs", JobView.of(LakeJobs.visible(properties.getBatch().getAllowedJobs())));
        // 回填批次展示 DAG 作业链用（选目标作业时前端可预先看到会连带哪些前置）
        batch.put("dependencies", properties.getBatch().getDependencies());
        if (internal) {
            batch.put("commandTemplate", properties.getBatch().getCommandTemplate());
            batch.put("ingestSource", properties.getBatch().getIngestSource());
        }
        out.put("batch", batch);

        if (internal) {
            out.put("platform", platformConfig.describe());
            out.put("warehouse", platformConfig.warehouse());
            out.put("writeMode", platformConfig.writeMode());
            out.put("trinoUrl", platformConfig.trinoJdbcUrl());
        }
        return out;
    }

    private static boolean hasRole(Principal principal, String role) {
        return principal instanceof ApiPrincipal api && api.roles().contains(role);
    }
}
