package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.QueryTemplate;
import com.demo.lake.common.sql.QueryTemplateCatalog;
import com.demo.lake.common.sql.QueryTemplateRenderer;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.service.InvalidQueryException;
import com.demo.lake.server.query.service.SqlGuard;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * 自助查询门户 P1：参数化查询模板。
 *
 * <p>只做两件事：列出模板目录、按白名单参数安全渲染 SQL 预览。渲染不执行查询、不占配额；
 * 执行仍由前端调用 {@code POST /api/query}，走同一条只读守卫/配额/审计链路。</p>
 */
@RestController
@RequestMapping("/api/query/templates")
@RequiredArgsConstructor
@Tag(name = "参数化查询模板", description = "sql/adhoc 登记模板 + ${var} 白名单参数安全替换。需要 QUERY 角色")
public class QueryTemplateController {

    private final PlatformConfig platformConfig;
    private final LakeProperties properties;

    public record TemplateRenderRequest(
            @Schema(description = "模板 ID，见 GET /api/query/templates", example = "daily_revenue")
            String templateId,
            @Schema(description = "模板参数键值对，只允许目录声明的参数名", example = "{\"from\":\"2026-12-01\",\"to\":\"2026-12-07\"}")
            Map<String, String> params) {
    }

    public record TemplateRenderView(
            @Schema(description = "模板 ID", example = "daily_revenue")
            String templateId,
            @Schema(description = "替换后的只读 SQL 预览")
            String sql) {
    }

    @Operation(summary = "模板目录", description = "返回已登记的参数化模板、参数白名单与对应 sql/adhoc 脚本")
    @GetMapping
    public Mono<List<QueryTemplate>> templates() {
        return Mono.just(QueryTemplateCatalog.all());
    }

    @Operation(summary = "渲染模板 SQL（不执行）", description = "只替换声明的白名单参数：日期渲染为 DATE 字面量、字符串单引号转义、数值按字面量；结果仍过只读守卫")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "模板 ID 与只读 SQL 预览"),
            @ApiResponse(responseCode = "400", description = "QUERY_SQL_INVALID：模板不存在、缺参、未知参数或参数值非法")
    })
    @PostMapping("/render")
    public Mono<TemplateRenderView> render(
            @RequestBody
            TemplateRenderRequest request) {
        return Mono.fromSupplier(() -> {
            QueryTemplate template = QueryTemplateCatalog.get(request == null ? null : request.templateId());
            if (template == null) {
                throw new InvalidQueryException("没有这个模板: "
                        + (request == null ? "" : request.templateId()));
            }
            String sql;
            try {
                sql = QueryTemplateRenderer.render(template, request.params(),
                        platformConfig.catalogName(), platformConfig.database());
            } catch (IllegalArgumentException e) {
                throw new InvalidQueryException(e.getMessage());
            }
            String guarded = SqlGuard.requireReadOnly(sql, properties.getQuery().isAllowWrites());
            return new TemplateRenderView(template.id(), guarded);
        });
    }
}
