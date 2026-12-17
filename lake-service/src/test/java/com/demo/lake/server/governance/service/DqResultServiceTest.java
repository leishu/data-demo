package com.demo.lake.server.governance.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.DqTrendView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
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

    private static FakeQueries fake(boolean fail) {
        return new FakeQueries(result(), fail);
    }

    private DqResultService service(FakeQueries fakeQueries) {
        return new DqResultService(fakeQueries, PlatformConfig.load(), Schedulers.immediate());
    }

    @Test
    void 结果映射并现算通过与否() {
        List<DqResultView> views = service(fake(false)).recent(50).block();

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
        service(fakeQueries).recent(500).block();

        assertTrue(fakeQueries.lastSql.contains("ops.dq_results"), fakeQueries.lastSql);
        assertTrue(fakeQueries.lastSql.contains("\"check\""), fakeQueries.lastSql);
        assertTrue(fakeQueries.lastSql.contains("LIMIT 100"), fakeQueries.lastSql);
        assertTrue(fakeQueries.lastSql.contains("logical_date"), fakeQueries.lastSql);
    }

    @Test
    void 表不存在或查询失败时降级为空列表() {
        assertTrue(service(fake(true)).recent(50).block().isEmpty());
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

    /** 不连 Trino：只替掉 executeQuiet，验证装配与降级 */
    private static final class FakeQueries extends QueryService {
        private final QueryResult result;
        private final boolean fail;
        private String lastSql;

        FakeQueries(QueryResult result, boolean fail) {
            super(null, null, new LakeProperties(), PlatformConfig.load(), Schedulers.immediate(), null);
            this.result = result;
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
            if (fail) {
                throw new IllegalStateException("表不存在");
            }
            return result;
        }
    }
}
