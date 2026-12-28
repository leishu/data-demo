package com.demo.lake.server.export.controller;

import com.demo.lake.server.export.model.ExportApprovalRequest;
import com.demo.lake.server.export.model.ExportApprovalView;
import com.demo.lake.server.export.model.ExportDecisionRequest;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.security.ApiPrincipal;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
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

/**
 * 数据导出审批接口（PRD Q7）：申请人提交导出申请，独立审批人批准后凭审批单号下载带水印文件。
 *
 * <p>下载仍走原来的 {@code POST /api/query/export} 与 {@code POST /api/semantics/export}，
 * 只需额外带上请求头 {@code X-Export-Approval: <approvalId>}；导出控制器会校验归属、
 * 请求指纹与有效期，并在成功生成 xlsx 后一次性消费审批单。</p>
 */
@RestController
@RequestMapping("/api/exports/approvals")
@RequiredArgsConstructor
@Tag(name = "导出审批", description = "PRD Q7：导出二次审批、水印与审批留痕")
public class ExportApprovalController {

    private final ExportApprovalService approvalService;
    private final Scheduler blocking;

    @Operation(summary = "提交导出审批申请",
            description = "只落请求指纹与脱敏摘要，不保存 SQL 原文；由 EXPORT_APPROVER 角色审批")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "已创建 PENDING 审批单"),
            @ApiResponse(responseCode = "400", description = "EXPORT_APPROVAL_INVALID / QUERY_SQL_INVALID / SEMANTIC_QUERY_INVALID")
    })
    @PostMapping
    public Mono<ExportApprovalView> create(
            @RequestBody
            ExportApprovalRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext context = AuditContext.of(exchange);
        return Mono.fromCallable(() -> approvalService.create(actor, request, context))
                .subscribeOn(blocking);
    }

    @Operation(summary = "导出审批申请列表",
            description = "普通用户只看自己的申请；EXPORT_APPROVER 额外看到所有待审单")
    @GetMapping
    public Mono<List<ExportApprovalView>> list(
            @RequestParam(defaultValue = "50")
            int limit,
            @Parameter(hidden = true)
            Principal principal) {
        String actor = ClientIdentity.actor(principal);
        boolean approver = isApprover(principal);
        return Mono.fromCallable(() -> approvalService.list(actor, approver, limit))
                .subscribeOn(blocking);
    }

    @Operation(summary = "审批决策（批准 / 拒绝）",
            description = "仅 EXPORT_APPROVER 角色；禁止审批自己的申请；批准后生成一次性带水印导出凭据")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "决策结果"),
            @ApiResponse(responseCode = "403", description = "EXPORT_APPROVAL_INVALID：审批单与请求不匹配"),
            @ApiResponse(responseCode = "409", description = "EXPORT_APPROVAL_CONFLICT：已决策或自审被拒")
    })
    @PostMapping("/{approvalId}/decision")
    public Mono<ExportApprovalView> decide(
            @PathVariable
            String approvalId,
            @RequestBody
            ExportDecisionRequest decision,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String approver = ClientIdentity.actor(principal);
        AuditContext context = AuditContext.of(exchange);
        return Mono.fromCallable(() -> approvalService.decide(approver, approvalId, decision, context))
                .subscribeOn(blocking);
    }

    private static boolean isApprover(Principal principal) {
        return principal instanceof ApiPrincipal api
                && api.roles().contains(ExportApprovalService.ROLE_APPROVER);
    }
}
