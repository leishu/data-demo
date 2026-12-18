package com.demo.lake.server.governance.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.model.RetentionAuditView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetentionAuditServiceTest {

    private static final QueryResult ROWS = new QueryResult(List.of(), List.of(
            List.of("run-ret", "retention.done", "bronze_orders", "false", "1", "12",
                    "1700000000000", "2026-11-15(12)")), 1, false, 0, null);
    private static final QueryResult COUNT = new QueryResult(List.of(), List.of(List.of("42")), 1, false, 0, null);

    private RetentionAuditService service(FakeQueries fakeQueries) {
        return new RetentionAuditService(fakeQueries, PlatformConfig.load(), Schedulers.immediate());
    }

    @Test
    void 审计事件映射正确() {
        RetentionAuditPageView page = service(new FakeQueries(ROWS, COUNT, false)).page(50, 0).block();
        RetentionAuditView view = page.items().getFirst();

        assertEquals("run-ret", view.runId());
        assertEquals("retention.done", view.event());
        assertEquals("bronze_orders", view.table());
        assertFalse(view.dryRun());
        assertEquals(1, view.partitions());
        assertEquals(12L, view.rowCount());
        assertEquals(1700000000000L, view.auditedMs());
        assertEquals("2026-11-15(12)", view.detail());
        assertEquals(42L, page.total());
    }

    @Test
    void 查询的是保留审计表且分页参数进SQL() {
        FakeQueries fakeQueries = new FakeQueries(ROWS, COUNT, false);
        RetentionAuditPageView page = service(fakeQueries).page(500, 20).block();

        String pageSql = fakeQueries.sqlContaining("OFFSET ");
        assertTrue(pageSql.contains("ops.retention_audit"), pageSql);
        assertTrue(pageSql.contains("OFFSET 20 LIMIT 100"), pageSql);
        assertTrue(pageSql.contains("ORDER BY audited_ms DESC, run_id DESC, event ASC"), pageSql);
        assertEquals(100, page.limit());
        assertEquals(20, page.offset());
    }

    @Test
    void 负offset被夹到0() {
        RetentionAuditPageView page = service(new FakeQueries(ROWS, COUNT, false)).page(50, -3).block();

        assertEquals(0, page.offset());
        assertEquals(1, page.items().size());
    }

    @Test
    void 查询失败时降级为空页() {
        RetentionAuditPageView page = service(new FakeQueries(ROWS, COUNT, true)).page(50, 0).block();

        assertTrue(page.items().isEmpty());
        assertEquals(0L, page.total());
    }

    /** 不连 Trino：只替掉 executeQuiet，count 查询和分页查询分开返回 */
    private static final class FakeQueries extends QueryService {
        private final QueryResult rows;
        private final QueryResult count;
        private final boolean fail;
        private final List<String> executedSqls = new ArrayList<>();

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
            executedSqls.add(sql);
            if (fail) {
                throw new IllegalStateException("表不存在");
            }
            return sql.contains("count(") ? count : rows;
        }

        String sqlContaining(String needle) {
            return executedSqls.stream().filter(sql -> sql.contains(needle)).findFirst().orElseThrow();
        }
    }
}
