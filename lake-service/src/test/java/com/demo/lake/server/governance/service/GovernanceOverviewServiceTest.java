package com.demo.lake.server.governance.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import com.demo.lake.server.governance.model.GovernanceAsset;
import com.demo.lake.server.governance.model.GovernanceAsset.AssetMetrics;
import com.demo.lake.server.governance.model.GovernanceAsset.Freshness;
import com.demo.lake.server.governance.model.GovernanceOverviewView;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.model.RetentionAuditView;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataRetrievalFailureException;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.util.ArrayList;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GovernanceOverviewServiceTest {

    private static final long NOW = 1_700_000_000_000L;

    @Test
    void 汇总资产质量保留与审计异常并生成有序告警清单() {
        GovernanceAsset breach = asset("gold_daily_revenue", "数据平台组", "公开", true,
                26, Freshness.BREACH, 82.0);
        GovernanceAsset warn = asset("silver_orders", "数据平台组", "敏感", true,
                26, Freshness.WARN, 38.5);
        GovernanceAsset ok = asset("bronze_orders", "数据平台组", "敏感", true,
                26, Freshness.OK, 6.2);
        GovernanceAsset unregistered = asset("stg_legacy_orders", null, "未登记", false,
                0, Freshness.UNKNOWN, null);
        DqResultView failed = new DqResultView("r-1", "893", "silver_unique", "DAY", "ERROR",
                6.0, 0.0, "重复订单号：DQ-DUP×3", NOW, LocalDate.of(2026, 12, 23), false);
        RetentionAuditView executed = new RetentionAuditView("ret-1", "retention.done",
                "bronze_orders", false, 2, 18420L, NOW, "removed dt=2026-09-15");
        AuditEventRow errorRow = row("error");
        AuditEventRow deniedRow = row("denied");
        AuditEventRow successRow = row("success");

        GovernanceOverviewView view = service(
                List.of(breach, warn, ok, unregistered), null,
                List.of(failed), null,
                new RetentionAuditPageView(List.of(executed), 1, 0, 20), null,
                List.of(errorRow, deniedRow, successRow), null,
                List.of()).overview(NOW).block();

        assertEquals(4, view.assets().total());
        assertEquals(3, view.assets().registered());
        assertEquals(1, view.assets().unregistered());
        assertEquals(1, view.assets().ok());
        assertEquals(1, view.assets().warn());
        assertEquals(1, view.assets().breach());
        assertEquals(1, view.assets().unknown());
        assertEquals(12L, view.assets().items().getFirst().fileCount());

        assertEquals(1, view.quality().failed());
        assertEquals("silver_unique", view.quality().failedChecks().getFirst().check());
        assertEquals(1, view.retention().executedEvents());
        assertEquals(18420L, view.retention().affectedRows());
        assertFalse(view.audit().degraded());
        assertEquals("db", view.audit().source());
        assertEquals(3, view.audit().recentEvents());
        assertEquals(1, view.audit().recentErrors());
        assertEquals(1, view.audit().recentDenied());

        assertTrue(view.degraded().values().stream().noneMatch(Boolean::booleanValue));
        List<String> sources = view.alerts().stream().map(GovernanceOverviewView.Alert::source).toList();
        assertTrue(sources.contains("资产登记"));
        assertTrue(sources.contains("资产新鲜度"));
        assertTrue(sources.contains("数据质量"));
        assertTrue(sources.contains("保留审计"));
        assertTrue(sources.contains("审计与链"));
        // ERROR 排在 WARN 之前
        assertEquals("ERROR", view.alerts().getFirst().severity());
        assertEquals("WARN", view.alerts().getLast().severity());
        assertTrue(view.alerts().stream().allMatch(a -> a.route().equals("/governance")
                || a.route().equals("/audit")));
    }

    @Test
    void 各子项读失败各自降级不互相挡审计降级到内存缓冲() {
        AuditBuffer buffer = new AuditBuffer();
        buffer.add(new AuditEvent(Instant.ofEpochMilli(NOW), "auth.failed", "unknown",
                Map.of("outcome", "error", "event_id", "ev-1")));

        GovernanceOverviewView view = service(
                List.of(), new IllegalStateException("Trino 不可用"),
                List.of(), new IllegalStateException("质量表读不到"),
                new RetentionAuditPageView(List.of(), 0, 0, 20), new IllegalStateException("保留表读不到"),
                List.of(), new DataRetrievalFailureException("审计库不可用"),
                buffer.recent(200)).overview(NOW).block();

        assertTrue(view.degraded().get("assets"));
        assertTrue(view.degraded().get("quality"));
        assertTrue(view.degraded().get("retention"));
        assertTrue(view.degraded().get("audit"));
        assertTrue(view.audit().degraded());
        assertEquals("buffer", view.audit().source());
        assertEquals(1, view.audit().recentEvents());
        assertEquals(1, view.audit().recentErrors());
        assertEquals(0, view.quality().failed());
        assertEquals(com.demo.lake.common.quality.QualityChecks.ALL.size(), view.quality().totalChecks());
        assertTrue(view.alerts().stream().anyMatch(a -> a.title().contains("共享审计库不可用")));
    }

    @Test
    void 质量空值按无法判定算失败() {
        DqResultView undecidable = new DqResultView("r-1", "893", "silver_unique", "DAY", "ERROR",
                null, 0.0, "实测缺失", NOW, LocalDate.of(2026, 12, 23), false);

        GovernanceOverviewView view = service(
                List.of(), null,
                List.of(undecidable), null,
                new RetentionAuditPageView(List.of(), 0, 0, 20), null,
                List.of(), null,
                List.of()).overview(NOW).block();

        assertEquals(1, view.quality().failed());
        assertEquals("silver_unique", view.quality().failedChecks().getFirst().check());
        assertTrue(view.alerts().stream().anyMatch(a -> a.title().contains("无法判定")));
    }

    private static GovernanceAsset asset(
            String table, String owner, String sensitivityLabel, boolean registered,
            int slaHours, String freshnessStatus, Double hoursSinceUpdate) {
        return new GovernanceAsset(table, "lake", "BASE TABLE", true, registered,
                owner, "交易", "ODS", "INTERNAL", sensitivityLabel, 2, 90, slaHours,
                "用途说明", new AssetMetrics(12L, 1024.0, 12288L, 8L,
                        hoursSinceUpdate == null ? null : NOW - hoursSinceUpdate.longValue() * 3_600_000L),
                new Freshness(freshnessStatus,
                        hoursSinceUpdate == null ? null : NOW - hoursSinceUpdate.longValue() * 3_600_000L,
                        hoursSinceUpdate));
    }

    private static AuditEventRow row(String outcome) {
        return new AuditEventRow("ev-" + outcome, "lake-svc-01", 1L, NOW, "auth.denied",
                "operator", "QUERY,BATCH", "10.24.9.12", "req-1", outcome, "fp", "{}",
                "svc-01", null, null, false);
    }

    private static GovernanceOverviewService service(
            List<GovernanceAsset> assets, RuntimeException assetsError,
            List<DqResultView> dqRows, RuntimeException dqError,
            RetentionAuditPageView retentionPage, RuntimeException retentionError,
            List<AuditEventRow> auditRows, RuntimeException auditError,
            List<AuditEvent> buffered) {
        GovernanceService fakeAssets = new GovernanceService(null, null) {
            @Override
            public Mono<List<GovernanceAsset>> assets(long nowMs) {
                return assetsError != null ? Mono.error(assetsError) : Mono.just(assets);
            }
        };
        DqResultService realDq = new DqResultService(
                dqQueries(dqRows, dqError), PlatformConfig.load(), Schedulers.immediate());
        RetentionAuditService realRetention = new RetentionAuditService(
                retentionQueries(retentionPage, retentionError), PlatformConfig.load(),
                Schedulers.immediate());
        AuditEventStore fakeStore = new AuditEventStore(
                null, new com.demo.lake.server.config.LakeProperties()) {
            @Override
            public List<AuditEventRow> query(
                    AuditQueryRequest request,
                    com.demo.lake.server.observability.model.AuditCursor cursor,
                    Long fromMs,
                    Long toMs,
                    int limit) {
                if (auditError != null) {
                    throw auditError;
                }
                return auditRows;
            }
        };
        AuditBuffer buffer = new AuditBuffer();
        for (AuditEvent event : buffered) {
            buffer.add(event);
        }
        return new GovernanceOverviewService(fakeAssets, realDq, realRetention,
                fakeStore, buffer, Schedulers.immediate());
    }

    /** 用真实 DqResultService 的错误路径验证：latestStrict 抛异常，总览据此标 degraded */
    private static QueryService dqQueries(List<DqResultView> rows, RuntimeException error) {
        List<List<String>> raw = rows.stream().map(GovernanceOverviewServiceTest::dqRow).toList();
        return new QueryService(null, null, new LakeProperties(), PlatformConfig.load(),
                Schedulers.immediate(), null) {
            @Override
            public QueryResult executeQuiet(String sql, Integer maxRows) {
                if (error != null) {
                    throw error;
                }
                return new QueryResult(List.of(), raw, raw.size(), false, 0, null);
            }
        };
    }

    private static List<String> dqRow(DqResultView row) {
        List<String> out = new ArrayList<>();
        out.add(row.runId());
        out.add(row.snapshotId());
        out.add(row.check());
        out.add(row.severity());
        out.add(row.observed() == null ? null : String.valueOf(row.observed()));
        out.add(row.threshold() == null ? null : String.valueOf(row.threshold()));
        out.add(row.detail());
        out.add(row.checkedMs() == null ? null : String.valueOf(row.checkedMs()));
        out.add(row.logicalDate() == null ? null : row.logicalDate().toString());
        return out;
    }

    /** 用真实 RetentionAuditService 的错误路径验证：pageStrict 抛异常，总览据此标 degraded */
    private static QueryService retentionQueries(RetentionAuditPageView page, RuntimeException error) {
        List<List<String>> rows = page.items().stream().map(item -> {
            List<String> row = new ArrayList<>();
            row.add(item.runId());
            row.add(item.event());
            row.add(item.table());
            row.add(String.valueOf(item.dryRun()));
            row.add(String.valueOf(item.partitions()));
            row.add(String.valueOf(item.rowCount()));
            row.add(String.valueOf(item.auditedMs()));
            row.add(item.detail());
            return row;
        }).toList();
        return new QueryService(null, null, new LakeProperties(), PlatformConfig.load(),
                Schedulers.immediate(), null) {
            @Override
            public QueryResult executeQuiet(String sql, Integer maxRows) {
                if (error != null) {
                    throw error;
                }
                if (sql.contains("count(")) {
                    List<List<String>> total = List.of(List.of(String.valueOf(page.total())));
                    return new QueryResult(List.of(), total, 1, false, 0, null);
                }
                return new QueryResult(List.of(), rows, rows.size(), false, 0, null);
            }
        };
    }
}
