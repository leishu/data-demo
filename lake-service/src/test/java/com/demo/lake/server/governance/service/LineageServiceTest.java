package com.demo.lake.server.governance.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.LineageView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LineageServiceTest {

    private static final QueryResult ROWS = new QueryResult(List.of(), List.of(
            List.of("run-1", "transform", "123", "1700000000000")), 1, false, 0, null);
    private static final QueryResult COUNT = new QueryResult(List.of(), List.of(List.of("9")), 1, false, 0, null);

    private LineageService service(FakeQueries fakeQueries) {
        return new LineageService(fakeQueries, PlatformConfig.load(), Schedulers.immediate());
    }

    @Test
    void 从gold反查上游列血缘与写入快照() {
        LineageView view = service(new FakeQueries(ROWS, COUNT, false))
                .forTable(LakeTables.GOLD_DAILY_REVENUE, 50, 0).block();

        assertEquals(LakeTables.GOLD_DAILY_REVENUE, view.table());
        assertEquals(Arrays.asList(LakeTables.SILVER_ORDERS, LakeTables.BRONZE_ORDERS), view.upstream());
        assertEquals(List.of(), view.downstream(), "gold 是末端，没有下游");
        assertFalse(view.columns().isEmpty());
        assertTrue(view.columns().stream().anyMatch(c -> "gmv".equals(c.targetColumn())));
        assertEquals(1, view.runs().items().size());
        assertEquals(9L, view.runs().total());
        LineageView.RunView run = view.runs().items().getFirst();
        assertEquals("run-1", run.runId());
        assertEquals("transform", run.job());
        assertEquals("123", run.snapshotId());
        assertEquals(1700000000000L, run.recordedMs());
    }

    @Test
    void 最近写入的分页参数进SQL且排序稳定() {
        FakeQueries fakeQueries = new FakeQueries(ROWS, COUNT, false);
        LineageView view = service(fakeQueries)
                .forTable(LakeTables.GOLD_DAILY_REVENUE, 20, 40).block();

        String pageSql = fakeQueries.sqlContaining("OFFSET ");
        assertTrue(pageSql.contains("ops.lineage_runs"), pageSql);
        assertTrue(pageSql.contains("OFFSET 40 LIMIT 20"), pageSql);
        assertTrue(pageSql.contains("ORDER BY recorded_ms DESC, run_id DESC, job ASC"), pageSql);
        assertEquals(40, view.runs().offset());
        assertEquals(20, view.runs().limit());
        assertTrue(fakeQueries.sqlContaining("count(").contains("WHERE table_name = ?"),
                "count 与分页查询必须同一张表同一个 table_name 条件");
    }

    @Test
    void 未知表名走400而不是击穿SQL() {
        FakeQueries fakeQueries = new FakeQueries(ROWS, COUNT, false);
        ApiException error = assertThrows(ApiException.class,
                () -> service(fakeQueries).forTable("gold_daily_revenue; drop table x", 10, 0).block());
        assertEquals(ErrorCode.GOV_TABLE_UNKNOWN, error.code());
        assertNull(fakeQueries.lastSql, "非法表名不应触发查询");
    }

    @Test
    void 表名缺失走400不抛NPE() {
        FakeQueries fakeQueries = new FakeQueries(ROWS, COUNT, false);
        ApiException error = assertThrows(ApiException.class,
                () -> service(fakeQueries).forTable(null, 10, 0).block());
        assertEquals(ErrorCode.GOV_TABLE_UNKNOWN, error.code());
        assertTrue(fakeQueries.executedSqls.isEmpty());
    }

    @Test
    void 读血缘表失败时声明部分仍然可用() {
        LineageView view = service(new FakeQueries(ROWS, COUNT, true))
                .forTable(LakeTables.BRONZE_ORDERS, 10, 0).block();
        assertEquals(List.of(), view.runs().items());
        assertEquals(0L, view.runs().total());
        assertEquals(List.of(LakeTables.SILVER_ORDERS, LakeTables.GOLD_DAILY_REVENUE), view.downstream());
    }

    private static final class FakeQueries extends QueryService {
        private final QueryResult rows;
        private final QueryResult count;
        private final boolean fail;
        private final List<String> executedSqls = new ArrayList<>();
        private String lastSql;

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

        String sqlContaining(String needle) {
            return executedSqls.stream().filter(sql -> sql.contains(needle)).findFirst().orElseThrow();
        }
    }
}
