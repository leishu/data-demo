package com.demo.lake.server.governance.service;

import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.common.quality.QualityScope;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.GovernanceAsset;
import com.demo.lake.server.governance.model.GovernanceOverviewView;
import com.demo.lake.server.governance.model.GovernanceOverviewView.Alert;
import com.demo.lake.server.governance.model.GovernanceOverviewView.AssetSummary;
import com.demo.lake.server.governance.model.GovernanceOverviewView.Assets;
import com.demo.lake.server.governance.model.GovernanceOverviewView.Audit;
import com.demo.lake.server.governance.model.GovernanceOverviewView.FailedCheck;
import com.demo.lake.server.governance.model.GovernanceOverviewView.Quality;
import com.demo.lake.server.governance.model.GovernanceOverviewView.Retention;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.model.RetentionAuditView;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 治理总览聚合（PRD §3.6 功能 5）：把资产健康度、质量失败、保留超期与审计异常汇成单一视图。
 *
 * <p>口径与既有接口严格一致，不另造第四份事实源：资产走 {@link GovernanceService}，质量走
 * {@link DqResultService#latestStrict()}（按注册表 scope 选区），保留走 {@link RetentionAuditService}，
 * 审计异常只读 {@link AuditEventStore} 最近窗口。**只读、不写审计事件**，因此不走
 * {@code /api/audit} 的 {@code audit.read} 路径，避免看总览污染审计链。</p>
 *
 * <p>每一路各自降级：读失败只把 {@link GovernanceOverviewView#degraded()} 对应项标 true 并兜底为空，
 * 不阻断其它卡片与异常清单。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class GovernanceOverviewService {

    private static final int AUDIT_WINDOW = 200;
    private static final int RETENTION_WINDOW = 20;
    private static final Duration BLOCK_TIMEOUT = Duration.ofSeconds(15);
    private static final String ROUTE_GOVERNANCE = "/governance";
    private static final String ROUTE_AUDIT = "/audit";

    private final GovernanceService assetsService;
    private final DqResultService dq;
    private final RetentionAuditService retention;
    private final AuditEventStore auditStore;
    private final AuditBuffer auditBuffer;
    private final Scheduler blocking;

    public Mono<GovernanceOverviewView> overview(long nowMs) {
        return Mono.fromCallable(() -> build(nowMs)).subscribeOn(blocking);
    }

    private GovernanceOverviewView build(long nowMs) {
        Map<String, Boolean> degraded = new LinkedHashMap<>();
        degraded.put("assets", false);
        degraded.put("quality", false);
        degraded.put("retention", false);
        degraded.put("audit", false);

        List<GovernanceAsset> assetRows = safeAssets(nowMs, degraded);
        List<DqResultView> dqRows = safeQuality(degraded);
        RetentionAuditPageView retentionPage = safeRetention(degraded);
        Audit audit = safeAudit(degraded);

        Assets assets = summarizeAssets(assetRows);
        Quality quality = summarizeQuality(dqRows);
        Retention retentionSummary = summarizeRetention(retentionPage);
        List<Alert> alerts = collectAlerts(assets, quality, retentionSummary, audit, degraded);

        return new GovernanceOverviewView(assets, quality, retentionSummary, audit,
                List.copyOf(alerts), Map.copyOf(degraded));
    }

    private List<GovernanceAsset> safeAssets(long nowMs, Map<String, Boolean> degraded) {
        try {
            List<GovernanceAsset> rows = assetsService.assets(nowMs).block(BLOCK_TIMEOUT);
            return rows == null ? List.of() : rows;
        } catch (RuntimeException e) {
            log.warn("治理总览读资产清单失败，降级为空: {}", e.getMessage());
            degraded.put("assets", true);
            return List.of();
        }
    }

    private List<DqResultView> safeQuality(Map<String, Boolean> degraded) {
        try {
            List<DqResultView> rows = dq.latestStrict().block(BLOCK_TIMEOUT);
            return rows == null ? List.of() : rows;
        } catch (RuntimeException e) {
            log.warn("治理总览读质量最新状态失败，降级为空: {}", e.getMessage());
            degraded.put("quality", true);
            return List.of();
        }
    }

    private RetentionAuditPageView safeRetention(Map<String, Boolean> degraded) {
        try {
            RetentionAuditPageView page = retention.pageStrict(RETENTION_WINDOW, 0).block(BLOCK_TIMEOUT);
            return page == null
                    ? new RetentionAuditPageView(List.of(), 0, 0, RETENTION_WINDOW) : page;
        } catch (RuntimeException e) {
            log.warn("治理总览读保留审计失败，降级为空: {}", e.getMessage());
            degraded.put("retention", true);
            return new RetentionAuditPageView(List.of(), 0, 0, RETENTION_WINDOW);
        }
    }

    private Audit safeAudit(Map<String, Boolean> degraded) {
        try {
            AuditQueryRequest request = new AuditQueryRequest(null, null, null, null, null, null, null, null);
            List<AuditEventRow> rows = auditStore.query(request, null, null, null, AUDIT_WINDOW);
            int errors = 0;
            int denied = 0;
            for (AuditEventRow row : rows) {
                if ("error".equalsIgnoreCase(row.outcome())) {
                    errors += 1;
                } else if ("denied".equalsIgnoreCase(row.outcome())) {
                    denied += 1;
                }
            }
            return new Audit(false, "db", rows.size(), errors, denied);
        } catch (DataAccessException e) {
            log.warn("治理总览读审计库失败，降级到内存缓冲: {}", e.getMessage());
            degraded.put("audit", true);
            return summarizeBufferedAudit();
        } catch (RuntimeException e) {
            log.warn("治理总览读审计异常失败，降级到内存缓冲: {}", e.getMessage());
            degraded.put("audit", true);
            return summarizeBufferedAudit();
        }
    }

    private Audit summarizeBufferedAudit() {
        List<AuditEvent> recent = auditBuffer.recent(AUDIT_WINDOW);
        int errors = 0;
        int denied = 0;
        for (AuditEvent event : recent) {
            String outcome = event.fields() == null ? null : event.fields().get("outcome");
            if ("error".equalsIgnoreCase(outcome)) {
                errors += 1;
            } else if ("denied".equalsIgnoreCase(outcome)) {
                denied += 1;
            }
        }
        return new Audit(true, "buffer", recent.size(), errors, denied);
    }

    private static Assets summarizeAssets(List<GovernanceAsset> rows) {
        int ok = 0;
        int warn = 0;
        int breach = 0;
        int unknown = 0;
        int unregistered = 0;
        List<AssetSummary> items = new ArrayList<>();
        for (GovernanceAsset row : rows) {
            String status = row.freshness() == null ? GovernanceAsset.Freshness.UNKNOWN : row.freshness().status();
            switch (status) {
                case GovernanceAsset.Freshness.OK -> ok += 1;
                case GovernanceAsset.Freshness.WARN -> warn += 1;
                case GovernanceAsset.Freshness.BREACH -> breach += 1;
                default -> unknown += 1;
            }
            if (!row.registered()) {
                unregistered += 1;
            }
            GovernanceAsset.AssetMetrics metrics = row.metrics();
            items.add(new AssetSummary(
                    row.table(), row.owner(), row.sensitivityLabel(), row.registered(),
                    row.retentionDays(), row.freshnessSlaHours(), status,
                    row.freshness() == null ? null : row.freshness().hoursSinceUpdate(),
                    row.freshness() == null ? null : row.freshness().lastUpdatedMs(),
                    metrics == null ? null : metrics.fileCount(),
                    metrics == null ? null : metrics.snapshotCount(),
                    metrics == null ? null : metrics.totalSizeBytes(), row.description()));
        }
        return new Assets(rows.size(), rows.size() - unregistered, unregistered,
                ok, warn, breach, unknown, List.copyOf(items));
    }

    private static Quality summarizeQuality(List<DqResultView> rows) {
        // 与 GovernanceMetrics.collectQuality 同一 scope 选区口径，DAY 只认逻辑日、FULL_TABLE 只认全表
        Map<String, DqResultView> latest = new LinkedHashMap<>();
        for (DqResultView row : rows) {
            QualityCheck check = row.check() == null ? null : QualityChecks.get(row.check());
            if (check == null) {
                continue;
            }
            boolean scoped = check.scope() == QualityScope.DAY
                    ? row.logicalDate() != null : row.logicalDate() == null;
            if (scoped) {
                latest.putIfAbsent(row.check(), row);
            }
        }
        int failed = 0;
        List<FailedCheck> failedChecks = new ArrayList<>();
        for (DqResultView row : latest.values()) {
            boolean isFailed = DqResultService.isFailed(row.observed(), row.threshold());
            if (isFailed) {
                failed += 1;
                failedChecks.add(new FailedCheck(row.check(), row.severity(), row.observed(),
                        row.threshold(), row.detail(), row.runId(), row.checkedMs()));
            }
        }
        int total = QualityChecks.ALL.size();
        int passed = latest.size() - failed;
        int unobserved = Math.max(0, total - latest.size());
        return new Quality(total, passed, failed, unobserved, List.copyOf(failedChecks));
    }

    private static Retention summarizeRetention(RetentionAuditPageView page) {
        int dryRun = 0;
        int executed = 0;
        long rows = 0;
        for (RetentionAuditView item : page.items()) {
            if (item.dryRun()) {
                dryRun += 1;
            } else {
                executed += 1;
                rows += Math.max(0L, item.rowCount());
            }
        }
        return new Retention(page.items().size(), dryRun, executed, rows, List.copyOf(page.items()));
    }

    private static List<Alert> collectAlerts(
            Assets assets,
            Quality quality,
            Retention retention,
            Audit audit,
            Map<String, Boolean> degraded) {
        List<Alert> out = new ArrayList<>();
        for (AssetSummary asset : assets.items()) {
            if (!asset.registered()) {
                out.add(new Alert("WARN", "资产登记", asset.table() + " 未登记",
                        "存在于 information_schema 但 GovernanceCatalog 缺失，责任人与敏感级别未知",
                        ROUTE_GOVERNANCE));
                continue;
            }
            if (GovernanceAsset.Freshness.BREACH.equals(asset.freshnessStatus())) {
                out.add(new Alert("ERROR", "资产新鲜度",
                        formatFreshness(asset),
                        "超过 2×SLA；Iceberg 最近提交 "
                                + (asset.lastUpdatedMs() == null ? "未知" : asset.lastUpdatedMs()),
                        ROUTE_GOVERNANCE));
            } else if (GovernanceAsset.Freshness.WARN.equals(asset.freshnessStatus())) {
                out.add(new Alert("WARN", "资产新鲜度",
                        formatFreshness(asset),
                        "落在 1~2×SLA 区间，SLA " + asset.freshnessSlaHours() + "h",
                        ROUTE_GOVERNANCE));
            }
        }
        for (FailedCheck check : quality.failedChecks()) {
            String evidence = check.observed() == null || check.threshold() == null
                    ? "实测或阈值为空，无法判定按失败处理"
                    : "实测 " + check.observed() + " > 阈值 " + check.threshold();
            out.add(new Alert("ERROR".equals(check.severity()) ? "ERROR" : "WARN",
                    "数据质量",
                    check.check() + " 检查失败（" + evidence + "）",
                    check.detail() == null ? "证据见数据质量中心" : check.detail(),
                    ROUTE_GOVERNANCE));
        }
        for (RetentionAuditView event : retention.latest()) {
            if (!event.dryRun() && event.partitions() > 0) {
                out.add(new Alert("WARN", "保留审计",
                        event.table() + " " + event.partitions() + " 个分区已执行清理",
                        "run_id=" + event.runId() + " · " + event.rowCount() + " 行 · 审批与门控见保留审计",
                        ROUTE_GOVERNANCE));
                break;
            }
        }
        if (Boolean.TRUE.equals(degraded.get("audit")) || audit.degraded()) {
            out.add(new Alert("ERROR", "审计与链",
                    "共享审计库不可用，当前读内存缓冲（最近 200 条）",
                    "degraded=true · source=buffer，恢复后刷新即回到共享库",
                    ROUTE_AUDIT));
        }
        if (audit.recentErrors() > 0 || audit.recentDenied() > 0) {
            out.add(new Alert("ERROR", "审计与链",
                    "最近 " + audit.recentEvents() + " 条审计中有 "
                            + audit.recentErrors() + " 条 error / " + audit.recentDenied() + " 条 denied",
                    "下钻审计页核对失败与权限拒绝事件；哈希链校验需 AUDITOR",
                    ROUTE_AUDIT));
        }
        out.sort(Comparator.comparingInt((Alert a) -> "ERROR".equals(a.severity()) ? 0 : 1));
        return out;
    }

    private static String formatFreshness(AssetSummary asset) {
        String hours = asset.hoursSinceUpdate() == null
                ? "未知" : String.format(Locale.ROOT, "%.1fh", asset.hoursSinceUpdate());
        return asset.table() + " "
                + (GovernanceAsset.Freshness.BREACH.equals(asset.freshnessStatus()) ? "超期" : "偏旧")
                + "（" + hours + " / " + asset.freshnessSlaHours() + "h）";
    }
}
