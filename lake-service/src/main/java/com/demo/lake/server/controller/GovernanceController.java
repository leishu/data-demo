package com.demo.lake.server.controller;

import com.demo.lake.server.governance.model.DqQueryRequest;
import com.demo.lake.server.governance.model.DqResultPageView;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.DqTrendView;
import com.demo.lake.server.governance.model.GovernanceAsset;
import com.demo.lake.server.governance.model.LineageQueryRequest;
import com.demo.lake.server.governance.model.LineageView;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.service.DqResultService;
import com.demo.lake.server.governance.service.GovernanceService;
import com.demo.lake.server.governance.service.LineageService;
import com.demo.lake.server.governance.service.RetentionAuditService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;

/** 资产目录接口：只读，需要 QUERY 角色；表清单读不到时照常透出 503 */
@RestController
@RequestMapping("/api/governance")
@RequiredArgsConstructor
@Tag(name = "资产目录", description = "表级 owner / 业务域 / 分层 / 敏感级别 / 保留期 / 新鲜度 SLA；需要 QUERY 角色")
public class GovernanceController {

    private static final int DEFAULT_LIMIT = 50;

    private final GovernanceService service;
    private final DqResultService dq;
    private final LineageService lineage;
    private final RetentionAuditService retention;

    @Operation(summary = "治理资产清单",
            description = "GovernanceCatalog ∪ information_schema，并合并 Iceberg 文件数/快照数/最近更新时间")
    @GetMapping("/assets")
    public Mono<List<GovernanceAsset>> assets() {
        return service.assets(System.currentTimeMillis());
    }

    @Operation(summary = "质量检查结果（历史明细）",
            description = "ops.dq_results 分页，按 checked_ms 倒序，含 observed / threshold / 证据与所属 run_id；"
                    + "failedOnly=true 只返回失败行；total 是当前筛选下的历史行数；表不存在时返回空页")
    @GetMapping("/dq")
    public Mono<DqResultPageView> dq(
            @ModelAttribute
            DqQueryRequest request) {
        return dq.page(
                limitOrDefault(request.limit()),
                offsetOrDefault(request.offset()),
                Boolean.TRUE.equals(request.failedOnly()));
    }

    @Operation(summary = "质量检查最新状态",
            description = "每项检查取最新一次观测（DAY 项只认逻辑日非空、FULL_TABLE 项只认 logical_date 为空）；"
                    + "行数等于检查项数，失败在前（ERROR 先于 WARN）；表不存在时返回空列表")
    @GetMapping("/dq/latest")
    public Mono<List<DqResultView>> dqLatest() {
        return dq.latest();
    }

    @Operation(summary = "质量检查趋势",
            description = "按逻辑日一个点，每个逻辑日取最新一次运行；只支持按日检查项（scope = DAY），"
                    + "全表口径项返回 404")
    @GetMapping("/dq/trend")
    public Mono<DqTrendView> dqTrend(
            @Parameter(description = "检查项名字，如 silver_bronze_reconcile")
            @RequestParam
            String check,
            @Parameter(description = "窗口天数，默认 30，最大 90")
            @RequestParam(defaultValue = "30")
            int days) {
        return dq.trend(check, days);
    }

    @Operation(summary = "表血缘",
            description = "上游/下游与列级声明（来自转换 SQL 注释）+ 该表最近写入的 run_id / snapshot_id（分页）；"
                    + "列级声明一次给全，limit / offset 只作用于最近写入")
    @GetMapping("/lineage")
    public Mono<LineageView> lineage(
            @ModelAttribute
            LineageQueryRequest request) {
        return lineage.forTable(
                request.table(),
                limitOrDefault(request.limit()),
                offsetOrDefault(request.offset()));
    }

    @Operation(summary = "保留审计事件",
            description = "ops.retention_audit 分页，按 audited_ms 倒序，含 dry_run 标记与命中分区/行数")
    @GetMapping("/retention")
    public Mono<RetentionAuditPageView> retention(
            @Parameter(description = "每页条数，默认 50，最大 100")
            @RequestParam(defaultValue = "50")
            int limit,
            @Parameter(description = "起始偏移（0 基），默认 0")
            @RequestParam(defaultValue = "0")
            int offset) {
        return retention.page(limit, offset);
    }

    private static int limitOrDefault(Integer limit) {
        return limit == null ? DEFAULT_LIMIT : limit;
    }

    private static int offsetOrDefault(Integer offset) {
        return offset == null ? 0 : offset;
    }
}
