package com.demo.lake.server.controller;

import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditPageView;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.model.AuditReportRequest;
import com.demo.lake.server.observability.service.AuditChainService;
import com.demo.lake.server.observability.service.AuditQueryService;
import com.demo.lake.server.observability.service.AuditReportService;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.http.CacheControl;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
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
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/**
 * 审计事件查询与原文保险箱（G04_DESIGN §3.8.4）：列表分页查共享库（库不可用时降级到内存缓冲），
 * 原文保险箱单独授权（AUDITOR），且每次读取 / 每次列表查询都被再审计。
 */
@RestController
@RequestMapping("/api/audit")
@RequiredArgsConstructor
@Tag(name = "审计", description = "审计事件分页查询、哈希链校验与查询原文保险箱（原文与校验需 AUDITOR 角色）")
public class AuditController {

    /** 校验窗口上限：再大就不是「抽检」而是全量导出，按区间分段查 */
    private static final int MAX_VERIFY_DAYS = 366;
    private static final int DEFAULT_VERIFY_DAYS = 7;

    private final AuditQueryService auditQueryService;
    private final AuditChainService auditChainService;
    private final AuditTextStore auditTextStore;
    private final AuditService auditService;
    private final AuditReportService auditReportService;
    private final Scheduler blocking;

    @Operation(summary = "审计事件分页列表",
            description = """
                    按时间倒序（同一毫秒按 event_id 兜底）；keyset 游标翻页，limit 默认 100、上限 500；
                    from / to 是 UTC 日标签，单页跨度上限默认 90 天（超出返回 AUDIT_RANGE_TOO_WIDE）；
                    库不可用时 source=buffer + degraded=true，只有本实例最近 200 条。每次查询记一条 audit.read。""")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "分页信封 items / nextCursor / source / degraded"),
            @ApiResponse(responseCode = "400", description = "AUDIT_RANGE_TOO_WIDE：时间范围过大，或 from 晚于 to")
    })
    @GetMapping
    public Mono<AuditPageView> list(
            @ParameterObject
            @ModelAttribute
            AuditQueryRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        // 查库是阻塞 JDBC，必须卸到 blocking 调度器
        return Mono.fromCallable(() -> auditQueryService.page(
                        request == null
                                ? new AuditQueryRequest(null, null, null, null, null, null, null, null) : request,
                        ClientIdentity.actor(principal),
                        AuditContext.of(exchange)))
                .subscribeOn(blocking);
    }

    @Operation(summary = "审计哈希链校验",
            description = """
                    校验 UTC 日标签窗口 [from 00:00Z, to+1 00:00Z) 内每条链的连续性：
                    seq 连续、prev_hash 对得上、重算 hash 等于库里的 hash。需要 AUDITOR 角色。
                    断链时返回第一个断点（chainId / seq / expectedHash / actualHash / reason），
                    bin/audit-verify.sh 据此以退出码 4 结束。""")
    @GetMapping("/verify")
    public Mono<AuditChainVerifyView> verify(
            @Parameter(description = "起始 UTC 日 YYYY-MM-DD；缺省 = to - 6 天")
            @RequestParam(required = false)
            LocalDate from,
            @Parameter(description = "结束 UTC 日 YYYY-MM-DD；缺省 = 今天（UTC）")
            @RequestParam(required = false)
            LocalDate to) {
        LocalDate end = to == null ? LocalDate.now(ZoneOffset.UTC) : to;
        LocalDate start = from == null ? end.minusDays(DEFAULT_VERIFY_DAYS - 1L) : from;
        if (start.isAfter(end)) {
            throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE, "时间范围不合法：from 晚于 to",
                    Map.of("reason", "from-after-to"));
        }
        if (ChronoUnit.DAYS.between(start, end) + 1 > MAX_VERIFY_DAYS) {
            throw new ApiException(ErrorCode.AUDIT_RANGE_TOO_WIDE,
                    "校验窗口最多 " + MAX_VERIFY_DAYS + " 天，请分段校验",
                    Map.of("limitDays", MAX_VERIFY_DAYS));
        }
        return Mono.fromCallable(() -> auditChainService.verify(start, end)).subscribeOn(blocking);
    }

    @Operation(summary = "导出合规报告",
            description = "按 UTC 日窗口导出审计事件明细 / 哈希链校验结果 / 原文访问记录为 json / html / xlsx；"
                    + "不含 SQL 原文，需 AUDITOR 角色，每次导出记 audit.report.export")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "报告文件（X-Truncated 标记任一明细章节是否超过 5000 行被截断）"),
            @ApiResponse(responseCode = "400", description = "AUDIT_RANGE_TOO_WIDE / CLIENT_BAD_REQUEST")
    })
    @PostMapping("/report/export")
    public Mono<ResponseEntity<byte[]>> exportReport(
            @RequestBody
            AuditReportRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        return auditReportService.export(
                        request, ClientIdentity.actor(principal), AuditContext.of(exchange))
                .map(report -> ResponseEntity.ok()
                        .header(HttpHeaders.CONTENT_TYPE, report.contentType())
                        .header(HttpHeaders.CONTENT_DISPOSITION,
                                ContentDisposition.attachment().filename(report.filename()).build().toString())
                        .header(HttpHeaders.CACHE_CONTROL, "no-store")
                        .header("X-Truncated", String.valueOf(report.truncated()))
                        .body(report.body()));
    }

    @Operation(summary = "按事件取回查询原文", description = "合规调查用；redacted 字段标明是否已脱敏。需要 AUDITOR 角色，每次读取都会再记一条审计")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "原文记录"),
            @ApiResponse(responseCode = "404", description = "AUDIT_SQL_TEXT_NOT_FOUND：没有这条记录，或保险箱未开启")
    })
    @GetMapping("/sql/{eventId}")
    public Mono<ResponseEntity<Map<String, Object>>> text(
            @Parameter(description = "审计事件 ID")
            @PathVariable
            String eventId,
            @Parameter(description = "调阅理由，记为审计事件的属性")
            @RequestParam(defaultValue = "compliance-review")
            String reason,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        // 保险箱是 JDBC 读取 + AES 解密，属于阻塞动作，扔到 blocking 调度器上
        return Mono.fromCallable(() -> {
            AuditTextStore.TextRecord record = auditTextStore.find(eventId).orElseThrow(() ->
                    new ApiException(ErrorCode.AUDIT_SQL_TEXT_NOT_FOUND,
                            "没有这条查询原文，或保险箱未开启", Map.of("eventId", eventId)));
            auditService.record("audit.text_access", ClientIdentity.actor(principal),
                    Map.of("event_id", eventId, "reason", reason), AuditContext.of(exchange));

            return ResponseEntity.ok()
                    .cacheControl(CacheControl.noStore())
                    .body(Map.<String, Object>of(
                            "event_id", record.eventId(),
                            "actor", record.actor(),
                            "client_ip", record.clientIp() == null ? "" : record.clientIp(),
                            "at_ms", record.atMs(),
                            "expires_at", record.expiresAt(),
                            "legal_hold", record.legalHold(),
                            "key_id", record.keyId(),
                            "redacted", record.redacted(),
                            "sql", record.sql()));
        }).subscribeOn(blocking);
    }

    @Operation(summary = "法律保全开关", description = "置位后原文不按 TTL 清理。需要 AUDITOR 角色")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "操作成功"),
            @ApiResponse(responseCode = "404", description = "AUDIT_SQL_TEXT_NOT_FOUND：没有这条查询原文")
    })
    @PostMapping("/sql/{eventId}/hold")
    public Mono<Map<String, Object>> hold(
            @Parameter(description = "审计事件 ID")
            @PathVariable
            String eventId,
            @Parameter(description = "true=置位保全，false=解除")
            @RequestParam(defaultValue = "true")
            boolean hold,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        // 同样是 JDBC 写，别在事件循环上做
        return Mono.fromCallable(() -> {
            boolean ok = auditTextStore.setLegalHold(eventId, hold);
            auditService.record("audit.text_hold", ClientIdentity.actor(principal),
                    Map.of("event_id", eventId, "hold", String.valueOf(hold)), AuditContext.of(exchange));
            if (!ok) {
                throw new ApiException(ErrorCode.AUDIT_SQL_TEXT_NOT_FOUND,
                            "没有这条查询原文", Map.of("eventId", eventId));
            }
            return Map.<String, Object>of("event_id", eventId, "legal_hold", hold);
        }).subscribeOn(blocking);
    }
}
