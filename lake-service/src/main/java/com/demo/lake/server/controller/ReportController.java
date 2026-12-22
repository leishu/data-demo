package com.demo.lake.server.controller;

import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.report.model.CategoryListView;
import com.demo.lake.server.report.model.MerchantListView;
import com.demo.lake.server.report.model.ReportOptionSearchRequest;
import com.demo.lake.server.report.model.ReportOverviewRequest;
import com.demo.lake.server.report.model.ReportOverviewView;
import com.demo.lake.server.report.service.ReportService;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.security.Principal;

/**
 * 经营报表接口：一次页面加载只发一次 overview 聚合查询，另附商户/品类下拉。
 * 需要 QUERY 角色；写审计/配额/限流/窗口逻辑都在 ReportService，控制器只做入口转发。
 */
@RestController
@RequestMapping("/api/reports")
@RequiredArgsConstructor
@Tag(name = "经营报表", description = "经营总览聚合查询与商户/品类下拉；需要 QUERY 角色")
public class ReportController {

    private final ReportService reportService;

    @Operation(summary = "经营总览聚合",
            description = "返回 KPI、上一周期、趋势、Top5 商户、品类 Top10+其他与每日明细；"
                    + "校验区间/加载元数据/表空短路先于配额；内部固定 3 条业务 SQL")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "报表聚合响应"),
            @ApiResponse(responseCode = "400", description = "REPORT_RANGE_INVALID / BATCH_KEY_INVALID：区间或日期不合法"),
            @ApiResponse(responseCode = "429", description = "QUOTA_EXCEEDED：查询配额超限"),
            @ApiResponse(responseCode = "503", description = "QUERY_ENGINE_UNAVAILABLE：Trino 暂不可用或超时")
    })
    @PostMapping("/overview")
    public Mono<ReportOverviewView> overview(
            @RequestBody
            ReportOverviewRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerHttpRequest http,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        String clientIp = auditContext.clientIp() != null
                ? auditContext.clientIp() : ClientIdentity.clientIp(http);
        return reportService.overview(request, actor, auditContext, clientIp);
    }

    @Operation(summary = "商户下拉", description = "最近 90 天窗口内的 merchant_id distinct，支持 keyword/offset 分页；不占查询配额")
    @GetMapping("/merchants")
    public Mono<MerchantListView> merchants(
            @ParameterObject
            @ModelAttribute
            ReportOptionSearchRequest request,
            @Parameter(hidden = true)
            Principal principal) {
        return reportService.merchants(request, ClientIdentity.actor(principal));
    }

    @Operation(summary = "品类下拉", description = "最近 90 天窗口内的 category distinct，支持 keyword/offset 分页；不占查询配额")
    @GetMapping("/categories")
    public Mono<CategoryListView> categories(
            @ParameterObject
            @ModelAttribute
            ReportOptionSearchRequest request,
            @Parameter(hidden = true)
            Principal principal) {
        return reportService.categories(request, ClientIdentity.actor(principal));
    }
}
