package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.semantic.MetricDefinition;
import com.demo.lake.common.semantic.SemanticCatalog;
import com.demo.lake.common.semantic.SemanticFilter;
import com.demo.lake.common.semantic.SemanticSqlRenderer;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ErrorMapper;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.query.service.ResultExportWriter;
import com.demo.lake.server.query.service.SemanticExportWriter;
import com.demo.lake.server.support.ClientIdentity;
import com.demo.lake.server.query.service.InvalidSemanticQueryException;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.Principal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * 语义层接口：调用方选指标/维度/过滤，服务端按统一口径生成 SQL 并执行。
 *
 * <p>同一个定义可以渲染成 Trino 或 Spark 方言（引号风格不同、口径一致），
 * 但执行永远走 Trino；render 接口只给需要多引擎下推的调用方拿 SQL。</p>
 */
@RestController
@RequestMapping("/api/semantics")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "语义层", description = "调用方选指标 / 维度 / 过滤，服务端按统一口径生成 SQL；需要 QUERY 角色")
public class SemanticController {

    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final QueryService queryService;
    private final AuditService auditService;
    private final AuditTextStore auditTextStore;
    private final LakeMetrics metrics;
    private final ExportApprovalService approvalService;
    private final Scheduler blocking;

    /** 批量查询一次最多几个指标（共享维度与过滤、合成一条 SQL）。 */
    static final int MAX_BATCH_METRICS = 5;

    private static final DateTimeFormatter EXPORT_TIMESTAMP = DateTimeFormatter
            .ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC);

    public record FilterItem(
            @Schema(description = "过滤字段，必须在指标允许的字段白名单内", example = "status")
            String field,
            @Schema(description = "过滤操作符（由渲染器白名单校验）", example = "eq")
            String op,
            @Schema(description = "过滤值", example = "PAID")
            String value) {
    }

    public record SemanticRequest(
            @Schema(description = "指标名，见 GET /api/semantics", example = "gmv")
            String metric,
            @Schema(description = "维度列表，必须在指标允许的维度白名单内", example = "[\"dt\"]")
            List<String> dimensions,
            @Schema(description = "过滤条件列表")
            List<FilterItem> filters,
            @Schema(description = "返回行数上限；不传用 lake.query.max-rows", example = "100")
            Integer limit,
            @Schema(description = "仅 render 生效：trino（默认）或 spark；query 固定用 trino", example = "trino")
            String engine) {
    }

    public record BatchQueryRequest(
            @Schema(description = "指标名列表，共享维度与过滤，最多 5 个；不允许重复", example = "[\"gmv\", \"orders\"]")
            List<String> metrics,
            @Schema(description = "维度列表，须在每个指标的维度白名单内", example = "[\"dt\"]")
            List<String> dimensions,
            @Schema(description = "过滤条件列表，多条之间 AND")
            List<FilterItem> filters,
            @Schema(description = "返回行数上限；不传用 lake.query.max-rows", example = "100")
            Integer limit) {
    }

    @Operation(summary = "指标目录", description = "口径表达式、来源表与允许的维度")
    @GetMapping
    public Mono<List<MetricDefinition>> definitions() {
        // 指标目录是编译期常量（不可变列表），包一层即可，不必再切线程
        return Mono.just(SemanticCatalog.METRICS);
    }

    @Operation(summary = "单个指标定义", description = "口径表达式、来源表与允许的维度")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "指标定义"),
            @ApiResponse(responseCode = "400", description = "SEMANTIC_QUERY_INVALID：没有这个指标")
    })
    @GetMapping("/{metric}")
    public Mono<MetricDefinition> definition(
            @Parameter(description = "指标名", example = "gmv")
            @PathVariable
            String metric) {
        return Mono.fromSupplier(() -> {
            MetricDefinition found = SemanticCatalog.get(metric);
            if (found == null) {
                throw new InvalidSemanticQueryException("没有这个指标: " + metric);
            }
            return found;
        });
    }

    @Operation(summary = "生成 SQL（不执行）", description = "engine=trino（默认）或 spark，可对比两种方言；返回 {engine, sql}")
    @PostMapping("/render")
    public Mono<Map<String, Object>> render(@RequestBody SemanticRequest request) {
        // 纯字符串渲染 + 白名单校验，没有 I/O，留在调用线程上算完
        return Mono.fromSupplier(() -> {
            SemanticSqlRenderer.Dialect dialect = dialect(request.engine());
            return Map.<String, Object>of("engine", dialect.name().toLowerCase(Locale.ROOT),
                    "sql", sql(request, dialect, false));
        });
    }

    @Operation(summary = "执行语义查询", description = "固定用 Trino 方言；同样走配额与审计，返回结构与 /api/query 相同")
    @PostMapping("/query")
    public Mono<QueryResult> query(@RequestBody SemanticRequest request,
                                   @Parameter(hidden = true)
                                   Principal principal,
                                   @Parameter(hidden = true)
                                   ServerHttpRequest http,
                                   @Parameter(hidden = true)
                                   ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = auditContext.clientIp() != null ? auditContext.clientIp() : ClientIdentity.clientIp(http);
        String sql;
        int limit = resolveLimit(request == null ? null : request.limit());
        try {
            // 执行路径 SQL 多取 1 行：QueryService 读到第 limit+1 行才知道结果被截断
            sql = sql(request, SemanticSqlRenderer.Dialect.TRINO, true);
        } catch (InvalidSemanticQueryException e) {
            auditService.record("semantic.query", actor, Map.of(
                    "metric", request == null || request.metric() == null ? "" : request.metric(),
                    "outcome", "error",
                    "error_code", e.code().name(),
                    "request_fp", requestFingerprint(request)), auditContext);
            throw e;
        }
        return queryService.queryWithQuota(actor, sql, limit)
                .doOnSuccess(result -> {
                    metrics.queryExecuted(true, result.elapsedMs(), result.rows().size());
                    String eventId = auditService.recordIfEnqueued("semantic.query", actor, Map.of(
                            "metric", String.valueOf(request.metric()),
                            "outcome", "success",
                            "sql_fp", AuditService.fingerprint(sql),
                            "rows", String.valueOf(result.rows().size())), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, sql);
                    }
                })
                .doOnError(e -> {
                    metrics.queryExecuted(false, 0, 0);
                    auditService.record("semantic.query", actor, Map.of(
                            "metric", String.valueOf(request.metric()),
                            "outcome", "error",
                            "error_code", ErrorMapper.map(e).code().name(),
                            "request_fp", requestFingerprint(request),
                            "sql_fp", AuditService.fingerprint(sql)), auditContext);
                });
    }

    @Operation(summary = "批量执行语义查询", description = "多个指标共享维度与过滤，合成一条 Trino SQL 执行；占 1 个查询配额，写 semantic.query 审计（metrics 字段）")
    @PostMapping("/query/batch")
    public Mono<QueryResult> queryBatch(
            @RequestBody
            BatchQueryRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerHttpRequest http,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = auditContext.clientIp() != null ? auditContext.clientIp() : ClientIdentity.clientIp(http);
        String sql;
        int limit = resolveLimit(request == null ? null : request.limit());
        try {
            // 执行路径 SQL 多取 1 行：QueryService 读到第 limit+1 行才知道结果被截断
            sql = batchSql(request, SemanticSqlRenderer.Dialect.TRINO, true);
        } catch (InvalidSemanticQueryException e) {
            auditService.record("semantic.query", actor, Map.of(
                    "metrics", metricsText(request),
                    "outcome", "error",
                    "error_code", e.code().name(),
                    "request_fp", batchRequestFingerprint(request)), auditContext);
            throw e;
        }
        return queryService.queryWithQuota(actor, sql, limit)
                .doOnSuccess(result -> {
                    metrics.queryExecuted(true, result.elapsedMs(), result.rows().size());
                    String eventId = auditService.recordIfEnqueued("semantic.query", actor, Map.of(
                            "metrics", metricsText(request),
                            "outcome", "success",
                            "sql_fp", AuditService.fingerprint(sql),
                            "rows", String.valueOf(result.rows().size())), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, sql);
                    }
                })
                .doOnError(e -> {
                    metrics.queryExecuted(false, 0, 0);
                    auditService.record("semantic.query", actor, Map.of(
                            "metrics", metricsText(request),
                            "outcome", "error",
                            "error_code", ErrorMapper.map(e).code().name(),
                            "request_fp", batchRequestFingerprint(request),
                            "sql_fp", AuditService.fingerprint(sql)), auditContext);
                });
    }

    @Operation(summary = "导出语义查询结果（Excel）",
            description = """
                    与 /query 同样的校验、配额与限流；服务端生成带溯源水印的 .xlsx，
                    写 semantic.export 审计（高价值事件）。PRD Q7：默认须先在 /api/exports/approvals 申请审批，
                    并在 X-Export-Approval 请求头携带已批准且未使用的审批单号；成功后一次性消费。""")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "带水印的 Excel 文件"),
            @ApiResponse(responseCode = "400", description = "SEMANTIC_QUERY_INVALID：语义请求不合法"),
            @ApiResponse(responseCode = "403", description = "EXPORT_APPROVAL_REQUIRED / EXPORT_APPROVAL_INVALID：缺少或未通过审批")
    })
    @PostMapping("/export")
    public Mono<ResponseEntity<byte[]>> export(
            @RequestBody
            SemanticRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerHttpRequest http,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String ip = auditContext.clientIp() != null ? auditContext.clientIp() : ClientIdentity.clientIp(http);
        String approvalHeader = exchange == null ? null
                : exchange.getRequest().getHeaders().getFirst(ExportApprovalService.HEADER_APPROVAL);
        // 审批门控在语义校验、SQL 渲染与查询之前：缺少/无效审批单直接 403，
        // 不占配额也不向未授权调用方泄露语义校验细节；指纹只在审批单头有效后才计算
        ExportApprovalService.Approval approval = approvalService.authorizeWithFingerprint(
                actor, ExportApprovalService.TYPE_SEMANTIC, approvalHeader,
                () -> ExportApprovalService.semanticFingerprint(request),
                auditContext);
        String requestFp = approval.approved()
                ? approval.requestFp()
                : ExportApprovalService.semanticFingerprint(request);
        boolean watermarkEnabled = properties.getExport().isWatermarkEnabled();
        String metric = request == null || request.metric() == null ? "" : request.metric();
        String sql;
        int limit = resolveLimit(request == null ? null : request.limit());
        try {
            // 执行路径 SQL 多取 1 行：QueryService 读到第 limit+1 行才知道结果被截断，X-Truncated 才准确
            sql = sql(request, SemanticSqlRenderer.Dialect.TRINO, true);
        } catch (InvalidSemanticQueryException e) {
            auditService.record("semantic.export", actor, Map.of(
                    "metric", metric,
                    "outcome", "error",
                    "error_code", e.code().name(),
                    "request_fp", requestFp,
                    "approval_id", nullToEmpty(approval.approvalId()),
                    "approver", nullToEmpty(approval.approver()),
                    "watermark", String.valueOf(watermarkEnabled)), auditContext);
            throw e;
        }
        String filename = exportFilename(request.metric());
        AtomicBoolean settled = new AtomicBoolean();
        return queryService.queryWithQuota(actor, sql, limit)
                .map(result -> {
                    settled.set(true);
                    // 先生成 xlsx 再记账：POI 写出失败时不记成功审计、不落原文，只由 doOnError 记一条失败事件
                    ResultExportWriter.Watermark watermark = watermark(approval, actor, requestFp);
                    byte[] body = watermarkEnabled
                            ? SemanticExportWriter.toXlsx(result, watermark)
                            : SemanticExportWriter.toXlsx(result);
                    approvalService.consume(approval.approvalId(), actor, auditContext);
                    metrics.queryExecuted(true, result.elapsedMs(), result.rows().size());
                    // 导出是数据离开服务端：semantic.export 已列入高价值事件（同步等写入），
                    // 且用 recordIfEnqueued 只在事件确实被接受时保存原文，避免留下孤儿原文。
                    String eventId = auditService.recordIfEnqueued("semantic.export", actor, Map.of(
                            "metric", metric,
                            "outcome", "success",
                            "sql_fp", AuditService.fingerprint(sql),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "rows", String.valueOf(result.rows().size())), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, sql);
                    }
                    return exportResponse(body, result, filename);
                })
                .doOnError(e -> {
                    settled.set(true);
                    metrics.queryExecuted(false, 0, 0);
                    auditService.record("semantic.export", actor, Map.of(
                            "metric", metric,
                            "outcome", "error",
                            "error_code", ErrorMapper.map(e).code().name(),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "sql_fp", AuditService.fingerprint(sql)), auditContext);
                })
                .doOnCancel(() -> {
                    if (!settled.get()) {
                        auditExportCancelled(actor, ip, metric, sql, requestFp,
                                approval, watermarkEnabled, auditContext);
                    }
                });
    }

    /** 导出取消：与 query.export 同口径留痕，事件确实入队才保存原文，DB 写卸到 blocking 线程。 */
    private void auditExportCancelled(
            String actor,
            String ip,
            String metric,
            String sql,
            String requestFp,
            ExportApprovalService.Approval approval,
            boolean watermarkEnabled,
            AuditContext auditContext) {
        Mono.fromRunnable(() -> {
                    metrics.queryExecuted(false, 0, 0);
                    String eventId = auditService.recordIfEnqueued("semantic.export", actor, Map.of(
                            "metric", metric,
                            "outcome", "cancelled",
                            "sql_fp", AuditService.fingerprint(sql),
                            "request_fp", requestFp,
                            "approval_id", nullToEmpty(approval.approvalId()),
                            "approver", nullToEmpty(approval.approver()),
                            "watermark", String.valueOf(watermarkEnabled),
                            "rows", "0"), auditContext);
                    if (eventId != null) {
                        auditTextStore.save(eventId, actor, ip, sql);
                    }
                })
                .subscribeOn(blocking)
                .subscribe(
                        ignored -> { },
                        e -> log.warn("记录语义导出取消失败: {}", e.getMessage()));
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

    /** 导出响应：已生成的 xlsx 字节 + 附件文件名 + 截断标记 X-Truncated + Cache-Control: no-store。 */
    static ResponseEntity<byte[]> exportResponse(
            byte[] body,
            QueryResult result,
            String filename) {
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_TYPE, SemanticExportWriter.CONTENT_TYPE)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .header("X-Truncated", String.valueOf(result.truncated()))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(body);
    }

    /** 导出响应（测试与便捷调用）：现生成 xlsx 再拼响应头。 */
    static ResponseEntity<byte[]> exportResponse(QueryResult result, String filename) {
        return exportResponse(SemanticExportWriter.toXlsx(result), result, filename);
    }

    /** 导出文件名：semantic-<metric>-<UTC 时间戳>.xlsx（只保留安全字符，不拼可注入字符）。 */
    static String exportFilename(String metric) {
        String safeMetric = metric == null || metric.isBlank()
                ? "metric" : metric.replaceAll("[^A-Za-z0-9_-]", "_");
        return "semantic-" + safeMetric + "-" + EXPORT_TIMESTAMP.format(Instant.now()) + ".xlsx";
    }

    /**
     * 请求指纹：失败留痕用，规范化 metric/dimensions/filters/limit/engine 后取 SHA-256 前 16 hex。
     * 维度与过滤排序去重；过滤按 field=op:value 序列化；null 统一成空串。
     */
    public static String requestFingerprint(SemanticRequest request) {
        if (request == null) {
            return AuditService.fingerprint("\n\n\n\n");
        }
        String metric = nullToEmpty(request.metric());
        return AuditService.fingerprint(metric
                + "\n" + dimensionsCanonical(request.dimensions())
                + "\n" + filtersCanonical(request.filters())
                + "\n" + limitCanonical(request.limit())
                + "\n" + nullToEmpty(request.engine()));
    }

    /**
     * 批量请求指纹：规范化 metrics/dimensions/filters/limit 后取 SHA-256 前 16 hex；
     * metrics 保序去重（顺序影响 SELECT 列顺序），其余同单指标指纹规则。
     */
    static String batchRequestFingerprint(BatchQueryRequest request) {
        if (request == null) {
            return AuditService.fingerprint("\n\n\n");
        }
        return AuditService.fingerprint(metricsText(request)
                + "\n" + dimensionsCanonical(request.dimensions())
                + "\n" + filtersCanonical(request.filters())
                + "\n" + limitCanonical(request.limit()));
    }

    /** 批量审计里的 metrics 字段：保序去重，null 项归一为空串。 */
    static String metricsText(BatchQueryRequest request) {
        if (request == null || request.metrics() == null) {
            return "";
        }
        return request.metrics().stream()
                .map(SemanticController::nullToEmpty)
                .distinct()
                .collect(Collectors.joining(","));
    }

    private static String dimensionsCanonical(List<String> dimensions) {
        return dimensions == null ? ""
                : dimensions.stream()
                        .map(SemanticController::nullToEmpty)
                        .distinct()
                        .sorted()
                        .collect(Collectors.joining(","));
    }

    private static String filtersCanonical(List<FilterItem> filters) {
        return filters == null ? ""
                : filters.stream()
                        .map(SemanticController::filterCanonical)
                        .distinct()
                        .sorted()
                        .collect(Collectors.joining(","));
    }

    private static String limitCanonical(Integer limit) {
        return limit == null ? "" : String.valueOf(limit);
    }

    private static String filterCanonical(FilterItem filter) {
        if (filter == null) {
            return "";
        }
        return nullToEmpty(filter.field()) + "=" + nullToEmpty(filter.op()) + ":" + nullToEmpty(filter.value());
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    private static SemanticSqlRenderer.Dialect dialect(String engine) {
        if (engine == null || engine.isBlank() || "trino".equalsIgnoreCase(engine)) {
            return SemanticSqlRenderer.Dialect.TRINO;
        }
        if ("spark".equalsIgnoreCase(engine)) {
            return SemanticSqlRenderer.Dialect.SPARK;
        }
        throw new InvalidSemanticQueryException("不支持的引擎: " + engine + "（可选 trino / spark）");
    }

    private String sql(
            SemanticRequest request,
            SemanticSqlRenderer.Dialect dialect,
            boolean probeTruncation) {
        if (request == null || request.metric() == null) {
            throw new InvalidSemanticQueryException("metric 不能为空");
        }
        MetricDefinition metric = SemanticCatalog.get(request.metric());
        if (metric == null) {
            throw new InvalidSemanticQueryException("没有这个指标: " + request.metric());
        }
        List<SemanticFilter> filters = toSemanticFilters(request.filters());
        int limit = sqlLimit(request.limit(), probeTruncation);
        String table = tableOf(metric);
        try {
            return SemanticSqlRenderer.render(metric, table, request.dimensions(), filters, limit, dialect);
        } catch (IllegalArgumentException e) {
            // 渲染器的白名单校验失败是「调用方请求不合法」，应当是 400 而不是 500
            throw new InvalidSemanticQueryException(e.getMessage());
        }
    }

    private String batchSql(
            BatchQueryRequest request,
            SemanticSqlRenderer.Dialect dialect,
            boolean probeTruncation) {
        if (request == null || request.metrics() == null || request.metrics().isEmpty()) {
            throw new InvalidSemanticQueryException("metrics 不能为空");
        }
        if (request.metrics().size() > MAX_BATCH_METRICS) {
            throw new InvalidSemanticQueryException("批量查询最多 " + MAX_BATCH_METRICS + " 个指标");
        }
        List<MetricDefinition> definitions = new ArrayList<>();
        Set<String> seenNames = new HashSet<>();
        for (String name : request.metrics()) {
            if (name == null || name.isBlank()) {
                throw new InvalidSemanticQueryException("指标名不能为空");
            }
            if (!seenNames.add(name)) {
                throw new InvalidSemanticQueryException("指标不能重复: " + name);
            }
            MetricDefinition metric = SemanticCatalog.get(name);
            if (metric == null) {
                throw new InvalidSemanticQueryException("没有这个指标: " + name);
            }
            definitions.add(metric);
        }
        String source = definitions.get(0).getSource();
        for (MetricDefinition metric : definitions) {
            if (!source.equals(metric.getSource())) {
                throw new InvalidSemanticQueryException("批量查询的指标必须来自同一张来源表");
            }
        }
        List<SemanticFilter> filters = toSemanticFilters(request.filters());
        int limit = sqlLimit(request.limit(), probeTruncation);
        String table = platformConfig.catalogName() + "." + platformConfig.database() + "." + source;
        try {
            return SemanticSqlRenderer.renderBatch(
                    definitions, table, request.dimensions(), filters, limit, dialect);
        } catch (IllegalArgumentException e) {
            throw new InvalidSemanticQueryException(e.getMessage());
        }
    }

    private String tableOf(MetricDefinition metric) {
        return platformConfig.catalogName() + "." + platformConfig.database() + "." + metric.getSource();
    }

    /**
     * 有效行数上限的唯一收口：请求未传/≤0 用 lake.query.max-rows，超过上限按上限。
     * 渲染器不再自行夹取，预览与执行共用这一个口径。
     */
    private int resolveLimit(Integer requestedLimit) {
        int cap = Math.max(1, properties.getQuery().getMaxRows());
        if (requestedLimit == null || requestedLimit <= 0) {
            return cap;
        }
        return Math.min(requestedLimit, cap);
    }

    /** SQL LIMIT：执行路径额外取 1 行用于探测截断（QueryService 丢弃该行并置 truncated=true） */
    private int sqlLimit(Integer requestedLimit, boolean probeTruncation) {
        int effective = resolveLimit(requestedLimit);
        return probeTruncation && effective < Integer.MAX_VALUE ? effective + 1 : effective;
    }

    private static List<SemanticFilter> toSemanticFilters(List<FilterItem> filters) {
        if (filters == null) {
            return List.of();
        }
        return filters.stream()
                .map(f -> {
                    if (f == null) {
                        throw new InvalidSemanticQueryException("过滤条件不能为空");
                    }
                    return new SemanticFilter(f.field(), f.op(), f.value());
                })
                .toList();
    }
}
