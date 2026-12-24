package com.demo.lake.server.governance.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqResultPageView;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.DqTrendView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DqResultServiceTest {

    private static final String DAY = "2026-12-01";

    private static QueryResult result() {
        return new QueryResult(List.of(), List.of(
                List.of("run-1", "123", "silver_unique", "ERROR", "1.0", "0.0", "DQ-DUP", "1700000000000", DAY),
                List.of("run-1", "123", "gold_refund_rate", "ERROR", "0.5", "1.0", "", "1700000000001", DAY)),
                2, false, 0, null);
    }

    private static QueryResult count(long total) {
        return new QueryResult(List.of(), List.of(List.of(String.valueOf(total))), 1, false, 0, null);
    }

    private static FakeQueries fake(boolean fail) {
        return new FakeQueries(result(), fail);
    }

    private DqResultService service(FakeQueries fakeQueries) {
        return new DqResultService(fakeQueries, PlatformConfig.load(), Schedulers.immediate());
    }

    @Test
    void 结果映射并现算通过与否() {
        DqResultPageView page = service(fake(false)).page(50, 0, false).block();
        List<DqResultView> views = page.items();

        assertEquals(2, views.size());
        DqResultView failed = views.getFirst();
        assertEquals("run-1", failed.runId());
        assertEquals("123", failed.snapshotId());
        assertEquals("silver_unique", failed.check());
        assertEquals("ERROR", failed.severity());
        assertEquals(1.0, failed.observed());
        assertEquals("DQ-DUP", failed.detail());
        assertEquals(1700000000000L, failed.checkedMs());
        assertEquals(LocalDate.parse(DAY), failed.logicalDate());
        assertFalse(failed.passed());
        assertTrue(views.get(1).passed());
    }

    @Test
    void 查询读到的是ops表且check列被双引号包住() {
        FakeQueries fakeQueries = fake(false);
        service(fakeQueries).page(500, 0, false).block();

        String sql = fakeQueries.pageSql();
        assertTrue(sql.contains("ops.dq_results"), sql);
        assertTrue(sql.contains("\"check\""), sql);
        assertTrue(sql.contains("LIMIT 100"), sql);
        assertTrue(sql.contains("logical_date"), sql);
    }

    @Test
    void 分页把offset与稳定排序带进SQL() {
        FakeQueries fakeQueries = fake(false);
        DqResultPageView page = service(fakeQueries).page(20, 40, false).block();

        String sql = fakeQueries.pageSql();
        assertTrue(sql.contains("OFFSET 40 LIMIT 20"), sql);
        assertTrue(sql.contains("ORDER BY checked_ms DESC, run_id DESC, \"check\" ASC, logical_date DESC"), sql);
        assertFalse(sql.contains(" WHERE "), "failedOnly=false 不该带过滤: " + sql);
        assertEquals(40, page.offset());
        assertEquals(20, page.limit());
    }

    @Test
    void failedOnly只查失败行并让total跟着筛选走() {
        FakeQueries fakeQueries = fake(false);
        DqResultPageView failedOnly = service(fakeQueries).page(20, 0, true).block();

        String pageSql = fakeQueries.pageSql();
        assertTrue(pageSql.contains(" WHERE observed IS NULL OR threshold IS NULL OR observed > threshold"), pageSql);
        String countSql = fakeQueries.sqlContaining("count(");
        assertTrue(countSql.contains(" WHERE observed IS NULL OR threshold IS NULL OR observed > threshold"), countSql);
        assertEquals(7L, failedOnly.total());
    }

    @Test
    void 最新状态每项一条且失败排前() {
        // 固定数据：silver_unique 失败（1.0 > 0.0，ERROR），gold_refund_rate 通过（0.5 <= 1.0）
        FakeQueries fakeQueries = fake(false);
        List<DqResultView> latest = service(fakeQueries).latest().block();

        assertEquals(2, latest.size(), "每项检查一条，不按运行次数累加");
        assertEquals("silver_unique", latest.getFirst().check(), "失败的排前面");
        assertFalse(latest.getFirst().passed());
        assertTrue(latest.get(1).passed());
        String latestSql = fakeQueries.sqlContaining("PARTITION BY");
        assertTrue(latestSql.contains("PARTITION BY \"check\", (logical_date IS NULL)"), latestSql);
    }

    @Test
    void latest按注册表scope校选区_跨口径旧行不算() {
        // 旧版本在切 scope 前写的跨口径行：bronze_duplicate_rate 是 DAY 项却有空逻辑日旧行，
        // gold_row_count 是 FULL_TABLE 项却有带逻辑日的回填跳过行——两者都不能进最新状态
        QueryResult mixed = new QueryResult(List.of(), List.of(
                Arrays.asList("run-1", "123", "bronze_duplicate_rate", "WARN", "0.9", "0.2",
                        "stale", "1700000000000", null),
                List.of("run-1", "123", "bronze_duplicate_rate", "WARN", "0.1", "0.2",
                        "fresh", "1700000000001", DAY),
                List.of("run-1", "123", "gold_row_count", "WARN", "9.0", "2.0",
                        "backfill skip", "1700000000002", DAY),
                Arrays.asList("run-1", "123", "gold_row_count", "WARN", "2.5", "2.0",
                        "real fail", "1700000000003", null)),
                4, false, 0, null);
        List<DqResultView> latest = service(new FakeQueries(mixed, count(4), false)).latest().block();

        assertEquals(2, latest.size(), "两个检查项各一条");
        assertEquals("gold_row_count", latest.getFirst().check(), "真的失败是 gold_row_count 的 FULL_TABLE 行");
        assertEquals("bronze_duplicate_rate", latest.get(1).check(), "取带逻辑日的那条（通过），旧行不算");
        assertTrue(latest.get(1).passed());
        assertNotNull(latest.get(1).logicalDate());
    }

    @Test
    void 最新状态读不到时降级为空列表() {
        assertTrue(service(fake(true)).latest().block().isEmpty());
    }

    @Test
    void 负数offset与超大limit被夹住() {
        DqResultPageView page = service(fake(false)).page(500, -5, false).block();

        assertEquals(0, page.offset());
        assertEquals(100, page.limit());
    }

    @Test
    void 表不存在或查询失败时降级为空页() {
        DqResultPageView page = service(fake(true)).page(50, 0, true).block();

        assertNotNull(page);
        assertTrue(page.items().isEmpty());
        assertEquals(0L, page.total());
    }

    @Test
    void 每项按logical_date是否为空分区取最新且不用一百行窗口兜底() {
        FakeQueries fakeQueries = fake(false);
        service(fakeQueries).latestPerCheck().block();

        String sql = fakeQueries.lastSql;
        assertTrue(sql.contains("PARTITION BY \"check\", (logical_date IS NULL)"),
                "分区键必须带 logical_date 是否为空，否则回填跳过行会顶掉 FULL_TABLE 的最新值: " + sql);
        assertTrue(sql.contains("ORDER BY checked_ms DESC, run_id DESC"), sql);
        assertFalse(sql.contains("LIMIT 100"), "不再靠最近 100 行窗口兜底: " + sql);
        assertFalse(sql.contains("scope"), "注册表语义不抄进 SQL，由 Java 侧按 scope 选行: " + sql);
    }

    @Test
    void 趋势按逻辑日取最新一次运行() {
        QueryResult trendRows = new QueryResult(List.of(), List.of(
                List.of("2026-11-30", "1.05", "1.2", "run-1"),
                List.of("2026-12-01", "1.40", "1.2", "run-2")),
                2, false, 0, null);
        FakeQueries fakeQueries = new FakeQueries(trendRows, false);
        DqTrendView view = service(fakeQueries).trend("silver_bronze_reconcile", 30).block();

        assertNotNull(view);
        assertEquals("silver_bronze_reconcile", view.check());
        assertEquals(1.2, view.threshold(), "阈值取窗口内最新一行的 threshold");
        assertEquals(2, view.points().size());
        assertEquals(LocalDate.parse("2026-11-30"), view.points().get(0).logicalDate());
        assertTrue(view.points().get(0).passed());
        assertEquals("run-1", view.points().get(0).runId(), "点里带 runId 供页面跳作业详情");
        assertFalse(view.points().get(1).passed());
        String sql = fakeQueries.lastSql;
        assertTrue(sql.contains("row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC)"),
                sql);
        assertTrue(sql.contains("SELECT logical_date, observed, threshold, run_id FROM"), sql);
        assertTrue(sql.contains("\"check\" = 'silver_bronze_reconcile'"), sql);
        assertTrue(sql.contains("logical_date >= DATE '"), sql);
    }

    @Test
    void 窗口内没有点时返回空数组且阈值留空() {
        FakeQueries fakeQueries = new FakeQueries(
                new QueryResult(List.of(), List.of(), 0, false, 0, null), false);
        DqTrendView view = service(fakeQueries).trend("silver_unique", 30).block();

        assertNotNull(view);
        assertTrue(view.points().isEmpty());
        assertNull(view.threshold(), "没有落库行时不读注册表常量兜底");
    }

    @Test
    void 未知检查项与全表口径项被拒() {
        ApiException unknown = assertThrows(ApiException.class,
                () -> service(fake(false)).trend("not_a_check", 30));
        assertEquals(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN, unknown.code());

        ApiException fullTable = assertThrows(ApiException.class,
                () -> service(fake(false)).trend("gold_row_count", 30));
        assertEquals(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN, fullTable.code());
    }

    @Test
    void 质量门查询取该逻辑日最新观测并只留失败项() {
        FakeQueries fakeQueries = fake(false);
        List<DqResultView> failed = service(fakeQueries)
                .failedByLogicalDate(LocalDate.parse(DAY)).block();

        assertEquals(1, failed.size(), "两条里只有 silver_unique 是失败行");
        assertEquals("silver_unique", failed.getFirst().check());
        String sql = fakeQueries.sqlContaining("logical_date = DATE '2026-12-01'");
        assertTrue(sql.contains("row_number() OVER (PARTITION BY \"check\""), sql);
    }

    @Test
    void 通知查询按run_id取失败行并转义单引号() {
        FakeQueries fakeQueries = fake(false);
        service(fakeQueries).failedOfRun("r'1").block();

        String sql = fakeQueries.sqlContaining("run_id = 'r''1'");
        assertTrue(sql.contains("observed IS NULL OR threshold IS NULL OR observed > threshold"), sql);
    }

    /**
     * 不连 Trino：只替掉 executeQuiet，按 SQL 形状分发——分页读一次要打三条 SQL
     * （本页、count、最新观测汇总），固定返回同一个结果会把条数断言全带偏。
     */
    private static final class FakeQueries extends QueryService {
        private final QueryResult rows;
        private final QueryResult count;
        private final boolean fail;
        private final List<String> executedSqls = new ArrayList<>();
        private String lastSql;

        FakeQueries(QueryResult rows, boolean fail) {
            this(rows, count(7), fail);
        }

        FakeQueries(QueryResult rows, QueryResult count, boolean fail) {
            super(null, null, new LakeProperties(), PlatformConfig.load(), Schedulers.immediate(), null);
            this.rows = rows;
            this.count = count;
            this.fail = fail;
        }

        @Override
        public QueryResult executeQuiet(String sql, Integer maxRows) {
            return answer(sql);
        }

        @Override
        public QueryResult executeQuiet(
                String sql,
                Integer maxRows,
                Object... params) {
            return answer(sql);
        }

        private QueryResult answer(String sql) {
            lastSql = sql;
            executedSqls.add(sql);
            if (fail) {
                throw new IllegalStateException("表不存在");
            }
            return sql.contains("count(") ? count : rows;
        }



        String pageSql() {
            return executedSqls.stream().filter(sql -> sql.contains("OFFSET ") && sql.contains("ORDER BY checked_ms"))
                    .findFirst().orElseThrow();
        }

        String sqlContaining(String needle) {
            return executedSqls.stream().filter(sql -> sql.contains(needle)).findFirst().orElseThrow();
        }
    }
}
