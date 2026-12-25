package com.demo.lake.server.observability.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.service.DqResultService;
import com.demo.lake.server.governance.service.QualityOwnerService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** 指标换算与清零逻辑：Prometheus 规则只比数字，这里保证数字的含义不漂。 */
class GovernanceMetricsTest {

    private static final LocalDate DAY = LocalDate.parse("2026-12-01");

    private static IcebergTableMetrics icebergWith(Map<String, IcebergTableMetrics.TableSnapshot> snapshots) {
        return new IcebergTableMetrics(new SimpleMeterRegistry(), PlatformConfig.load(), new LakeProperties(),
                new JdbcTemplate(new JdbcDataSource())) {
            @Override
            public Map<String, IcebergTableMetrics.TableSnapshot> snapshot() {
                return snapshots;
            }
        };
    }

    private static DqResultService dqWith(List<DqResultView> rows) {
        return new DqResultService(null, null, null) {
            @Override
            public Mono<List<DqResultView>> latestPerCheck() {
                return Mono.just(rows);
            }
        };
    }

    private static GovernanceMetrics metrics(
            SimpleMeterRegistry registry,
            IcebergTableMetrics iceberg,
            DqResultService dq) {
        return new GovernanceMetrics(registry, iceberg, dq, new QualityOwnerService(), new LakeProperties());
    }

    @Test
    void 新鲜度按快照时间换算且SLA来自目录() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        long tenHoursAgo = System.currentTimeMillis() - 10 * 3_600_000L;
        Map<String, IcebergTableMetrics.TableSnapshot> snapshots = Map.of(
                LakeTables.SILVER_ORDERS,
                new IcebergTableMetrics.TableSnapshot(4, 4096, 16384, 3, tenHoursAgo));
        GovernanceMetrics metrics = metrics(registry, icebergWith(snapshots), dqWith(List.of()));

        metrics.collect();

        assertEquals(26.0, registry.get(GovernanceMetrics.FRESHNESS_SLA_HOURS)
                .tag("table", LakeTables.SILVER_ORDERS).gauge().value());
        assertEquals(10.0, registry.get(GovernanceMetrics.FRESHNESS_HOURS)
                .tag("table", LakeTables.SILVER_ORDERS).gauge().value(), 0.5);
        // 没有快照的表补 -1，让 Prometheus 的 >= 0 条件把它当 UNKNOWN 跳过
        assertEquals(-1.0, registry.get(GovernanceMetrics.FRESHNESS_HOURS)
                .tag("table", LakeTables.GOLD_DAILY_REVENUE).gauge().value());
    }

    @Test
    void 质量失败按检查项出gauge且带上责任人标签() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DqResultView failed = new DqResultView("run-1", "1", "silver_unique", "DAY", "ERROR",
                12.0, 0.0, "重复订单号", 1L, DAY, false);
        DqResultView passed = new DqResultView("run-1", "1", "gold_net_revenue", "DAY", "WARN",
                1.0, 1.0, "", 1L, DAY, true);

        class MutableDq extends DqResultService {
            private List<DqResultView> rows = List.of(failed, passed);

            MutableDq() {
                super(null, null, null);
            }

            void setRows(List<DqResultView> rows) {
                this.rows = rows;
            }

            @Override
            public Mono<List<DqResultView>> latestPerCheck() {
                return Mono.just(rows);
            }
        }
        MutableDq dq = new MutableDq();
        GovernanceMetrics metrics = metrics(registry, icebergWith(Map.of()), dq);

        metrics.collect();
        assertEquals(1.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "silver_unique").tag("severity", "ERROR")
                .tag("owner", "数据平台组").gauge().value());
        assertEquals(0.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "gold_net_revenue").tag("severity", "WARN")
                .tag("owner", "经营分析组").gauge().value());

        dq.setRows(List.of(new DqResultView("run-2", "2", "silver_unique", "DAY", "ERROR",
                0.0, 0.0, "", 2L, DAY, true)));
        metrics.collect();
        assertEquals(0.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "silver_unique").tag("severity", "ERROR")
                .tag("owner", "数据平台组").gauge().value());
    }


    @Test
    void 质量空值按无法判定计为失败gauge() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DqResultView undecidable = new DqResultView("run-1", "1", "silver_unique", "DAY", "ERROR",
                null, 0.0, "实测缺失", 1L, DAY, false);
        GovernanceMetrics metrics = metrics(registry, icebergWith(Map.of()), dqWith(List.of(undecidable)));

        metrics.collect();

        assertEquals(1.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "silver_unique").tag("severity", "ERROR")
                .tag("owner", "数据平台组").gauge().value(),
                "observed/threshold 为空按失败处理，与列表与总览口径一致");
    }

    /**
     * 按 scope 选区：DAY 项只认带逻辑日的行，FULL_TABLE 项只认 logical_date IS NULL 的行。
     * 回填模式给 FULL_TABLE 项写的跳过证据行（observed=0, logical_date=D）不能冒充 PASS。
     */
    @Test
    void 全表口径只认逻辑日为空的行而跳过证据行不参与() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        // 只有跳过证据行（logical_date 非空）→ 不应产出任何 gauge
        DqResultView skipEvidence = new DqResultView("run-1", "1", "gold_row_count", "FULL_TABLE", "WARN",
                0.0, 2.0, "回填模式跳过：全表口径在单日回填下不适用", 1L, DAY, true);
        GovernanceMetrics metrics = metrics(registry, icebergWith(Map.of()), dqWith(List.of(skipEvidence)));
        metrics.collect();
        assertEquals(0, registry.find(GovernanceMetrics.DQ_FAILED).meters().size(),
                "跳过证据行不应产出 gauge");

        // 全表口径正常结果（logical_date = NULL）才对
        DqResultView fullTable = new DqResultView("run-2", "2", "gold_row_count", "FULL_TABLE", "WARN",
                1.0, 2.0, "", 2L, null, true);
        GovernanceMetrics refreshed = metrics(registry, icebergWith(Map.of()),
                dqWith(List.of(skipEvidence, fullTable)));
        refreshed.collect();
        assertEquals(0.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "gold_row_count").tag("severity", "WARN")
                .tag("owner", "经营分析组").gauge().value());
    }

    @Test
    void 质量结果读失败时保留上一轮告警() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DqResultView failed = new DqResultView("run-1", "1", "silver_unique", "DAY", "ERROR",
                12.0, 0.0, "重复订单号", 1L, DAY, false);

        class FlakyDq extends DqResultService {
            private boolean down;

            FlakyDq() {
                super(null, null, null);
            }

            @Override
            public Mono<List<DqResultView>> latestPerCheck() {
                return down ? Mono.error(new RuntimeException("Trino 不可用")) : Mono.just(List.of(failed));
            }
        }
        FlakyDq dq = new FlakyDq();
        GovernanceMetrics metrics = metrics(registry, icebergWith(Map.of()), dq);

        metrics.collect();
        assertEquals(1.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "silver_unique").tag("severity", "ERROR")
                .tag("owner", "数据平台组").gauge().value());

        dq.down = true;
        metrics.collect();
        assertEquals(1.0, registry.get(GovernanceMetrics.DQ_FAILED)
                .tag("check", "silver_unique").tag("severity", "ERROR")
                .tag("owner", "数据平台组").gauge().value(),
                "读失败不能当成恢复，否则告警会被静默清掉");
    }
}
