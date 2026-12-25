package com.demo.lake.server.controller;

import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.server.governance.model.DqQueryRequest;
import com.demo.lake.server.governance.model.DqThresholdUpdateRequest;
import com.demo.lake.server.governance.model.DqThresholdView;
import com.demo.lake.server.governance.model.DqResultPageView;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.DqTrendView;
import com.demo.lake.server.governance.model.GovernanceAsset;
import com.demo.lake.server.governance.model.GovernanceOverviewView;
import com.demo.lake.server.governance.model.LineageQueryRequest;
import com.demo.lake.server.governance.model.QualityCheckView;
import com.demo.lake.server.governance.model.LineageView;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.service.DqResultService;
import com.demo.lake.server.governance.service.DqThresholdService;
import com.demo.lake.server.governance.service.GovernanceOverviewService;
import com.demo.lake.server.governance.service.GovernanceService;
import com.demo.lake.server.governance.service.LineageService;
import com.demo.lake.server.governance.service.QualityOwnerService;
import com.demo.lake.server.governance.service.RetentionAuditService;
import com.demo.lake.server.observability.model.AuditContext;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.security.Principal;
import java.util.List;

/** 治理接口：资产/质量/血缘/保留读取需要 QUERY；质量阈值修改与恢复默认需要 BATCH；表清单读不到时照常透出 503 */
@RestController
@RequestMapping("/api/governance")
@RequiredArgsConstructor
@Tag(name = "资产目录", description = "表级 owner / 业务域 / 分层 / 敏感级别 / 保留期 / 新鲜度 SLA 与质量看板（读取 QUERY）；质量阈值修改/恢复默认需要 BATCH")
public class GovernanceController {

    private static final int DEFAULT_LIMIT = 50;

    private final GovernanceService service;
    private final DqResultService dq;
    private final LineageService lineage;
    private final RetentionAuditService retention;
    private final QualityOwnerService qualityOwner;
    private final DqThresholdService thresholds;
    private final GovernanceOverviewService overviewService;

    @Operation(summary = "治理总览看板",
            description = "汇总资产健康度（SLA/文件数/快照数异常）、质量失败、保留超期与审计异常；"
                    + "各子项读失败各自降级不互相挡；只读聚合，不写审计事件")
    @GetMapping("/overview")
    public Mono<GovernanceOverviewView> overview() {
        return overviewService.overview(System.currentTimeMillis());
    }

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
                    + "行数 ≤ 注册项数（仅含有观测记录的项），失败在前（ERROR 先于 WARN）；表不存在时返回空列表")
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

    @Operation(summary = "已登记的质量检查项",
            description = "QualityChecks 注册表 + 资产目录责任人；给治理页顶部汇总「检查项总数 / 未检查」当分母，"
                    + "threshold 是注册表默认阈值")
    @GetMapping("/dq/checks")
    public Mono<List<QualityCheckView>> dqChecks() {
        List<QualityCheckView> checks = QualityChecks.ALL.stream()
                .map(this::toCheckView)
                .toList();
        return Mono.just(checks);
    }

    @Operation(summary = "质量检查阈值配置",
            description = "注册表默认阈值 + 状态库覆盖值合并成当前生效口径，含责任人、覆盖理由与最近修改人/时间")
    @GetMapping("/dq/thresholds")
    public Mono<List<DqThresholdView>> dqThresholds() {
        return thresholds.thresholds();
    }

    @Operation(summary = "修改质量检查阈值",
            description = "写覆盖表并记审计事件 dq.threshold.update；理由必填，阈值必须非负；需要 BATCH 角色")
    @PutMapping("/dq/thresholds/{check}")
    public Mono<DqThresholdView> updateDqThreshold(
            @PathVariable
            String check,
            @RequestBody
            DqThresholdUpdateRequest request,
            Principal principal,
            ServerWebExchange exchange) {
        return thresholds.update(check, request, actorOf(principal), AuditContext.of(exchange));
    }

    @Operation(summary = "恢复质量检查默认阈值",
            description = "删除覆盖记录并记审计事件 dq.threshold.update（reset=true）；需要 BATCH 角色")
    @DeleteMapping("/dq/thresholds/{check}")
    public Mono<DqThresholdView> resetDqThreshold(
            @PathVariable
            String check,
            @RequestParam(required = false)
            String reason,
            Principal principal,
            ServerWebExchange exchange) {
        return thresholds.reset(check, reason, actorOf(principal), AuditContext.of(exchange));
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

    private static String actorOf(Principal principal) {
        return principal == null || principal.getName() == null ? "anonymous" : principal.getName();
    }

    private QualityCheckView toCheckView(QualityCheck check) {
        return new QualityCheckView(
                check.name(), check.label(), check.severity().name(), check.scope().name(),
                check.source(), check.table(), check.threshold(), qualityOwner.ownerOf(check.name()));
    }

    private static int limitOrDefault(Integer limit) {
        return limit == null ? DEFAULT_LIMIT : limit;
    }

    private static int offsetOrDefault(Integer offset) {
        return offset == null ? 0 : offset;
    }
}
