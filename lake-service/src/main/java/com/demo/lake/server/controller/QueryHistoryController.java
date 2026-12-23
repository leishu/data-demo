package com.demo.lake.server.controller;

import com.demo.lake.server.exception.ErrorMapper;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.query.model.QueryFavoriteView;
import com.demo.lake.server.query.model.QueryHistoryPageView;
import com.demo.lake.server.query.service.QueryHistoryService;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.Principal;
import java.util.List;
import java.util.Map;

/**
 * 自助查询门户 P1：查询历史与个人收藏。
 *
 * <p>所有读写都绑定当前登录 actor：历史只聚合本人的 {@code query.execute} 审计事件，
 * 收藏只读写本人的记录；不提供跨用户查看原文的入口。</p>
 */
@RestController
@RequestMapping("/api/query")
@RequiredArgsConstructor
@Tag(name = "查询历史与收藏", description = "按当前用户隔离的最近查询与收藏 SQL。需要 QUERY 角色")
public class QueryHistoryController {

    private final QueryHistoryService queryHistoryService;
    private final AuditService auditService;
    private final Scheduler blocking;

    public record FavoriteRequest(
            @Schema(description = "要收藏的只读 SQL（单条语句）",
                    example = "select * from iceberg.lake.gold_daily_revenue limit 10")
            String sql,
            @Schema(description = "收藏名称；不传用 SQL 首行摘要", example = "每日营收")
            String name) {
    }

    @Operation(summary = "查询历史", description = "当前用户的最近 query.execute 事件（按时间倒序）；SQL 原文仅在原文保险箱开启且归属本人时返回")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "历史分页"),
            @ApiResponse(responseCode = "403", description = "AUTH_INSUFFICIENT_ROLE：缺少 QUERY 角色")
    })
    @GetMapping("/history")
    public Mono<QueryHistoryPageView> history(
            @Parameter(description = "每页条数，默认 20，上限 100")
            @RequestParam(defaultValue = "20")
            int limit,
            @Parameter(description = "上一页返回的 nextCursor，客户端不解释")
            @RequestParam(required = false)
            String cursor,
            @Parameter(hidden = true)
            Principal principal) {
        String actor = ClientIdentity.actor(principal);
        return Mono.fromCallable(() -> queryHistoryService.history(actor, limit, cursor))
                .subscribeOn(blocking);
    }

    @Operation(summary = "我的收藏列表", description = "只返回当前用户自己的收藏（含本人 SQL 原文，用于一键载入/再执行）")
    @GetMapping("/favorites")
    public Mono<List<QueryFavoriteView>> favorites(
            @Parameter(hidden = true)
            Principal principal) {
        String actor = ClientIdentity.actor(principal);
        return Mono.fromCallable(() -> queryHistoryService.favorites(actor))
                .subscribeOn(blocking);
    }

    @Operation(summary = "收藏一条 SQL", description = "只读守卫校验后保存到当前用户名下；同一用户重复收藏同一条 SQL 幂等，写审计 query.favorite.add")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "收藏条目"),
            @ApiResponse(responseCode = "400", description = "QUERY_SQL_INVALID：SQL 非法或名称过长"),
            @ApiResponse(responseCode = "503", description = "SYS_UNAVAILABLE：收藏存储不可用")
    })
    @PostMapping("/favorites")
    public Mono<QueryFavoriteView> addFavorite(
            @RequestBody
            FavoriteRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        return Mono.fromCallable(() -> queryHistoryService.addFavorite(actor, request.sql(), request.name()))
                .subscribeOn(blocking)
                .doOnSuccess(view -> auditService.record("query.favorite.add", actor, Map.of(
                        "favorite_id", String.valueOf(view.id()),
                        "sql_fp", view.sqlFp(),
                        "outcome", "success"), auditContext))
                .doOnError(e -> auditService.record("query.favorite.add", actor, Map.of(
                        "outcome", "error",
                        "error_code", ErrorMapper.map(e).code().name(),
                        "sql_fp", AuditService.fingerprint(request.sql())), auditContext));
    }

    @Operation(summary = "删除收藏", description = "只能删除当前用户自己的收藏；不存在或不属于本人返回 404，写审计 query.favorite.remove")
    @DeleteMapping("/favorites/{id}")
    public Mono<Map<String, Object>> removeFavorite(
            @Parameter(description = "收藏 ID（自增数字）")
            @PathVariable
            long id,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        return Mono.fromCallable(() -> {
                    queryHistoryService.removeFavorite(actor, id);
                    return Map.<String, Object>of("removed", true, "favoriteId", id);
                })
                .subscribeOn(blocking)
                .doOnSuccess(view -> auditService.record("query.favorite.remove", actor, Map.of(
                        "favorite_id", String.valueOf(id),
                        "outcome", "success"), auditContext))
                .doOnError(e -> auditService.record("query.favorite.remove", actor, Map.of(
                        "favorite_id", String.valueOf(id),
                        "outcome", "error",
                        "error_code", ErrorMapper.map(e).code().name()), auditContext));
    }
}
