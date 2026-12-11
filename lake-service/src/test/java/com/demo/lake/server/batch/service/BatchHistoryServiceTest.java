package com.demo.lake.server.batch.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 历史缓存的失效语义：作业结束时 invalidate() 不能被正在回源的老结果盖掉 */
class BatchHistoryServiceTest {

    @Test
    void 同步回源期间发生invalidate时不写旧快照() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                if (sql.contains("information_schema.tables")) {
                    return result(List.of(List.of("1")));
                }
                int attempt = loads.incrementAndGet();
                loading.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return result(List.of(row("run-" + attempt)));
            }
        };
        BatchHistoryService history = new BatchHistoryService(queryService, PlatformConfig.load());

        Thread first = Thread.ofVirtual().start(() -> history.recent(20));
        try {
            assertTrue(loading.await(5, TimeUnit.SECONDS), "同步回源没有开始");
            history.invalidate();
            release.countDown();
            first.join(5_000);
            assertTrue(!first.isAlive(), "首次回源没有结束");

            BatchHistoryService.Result second = history.recent(20);
            assertEquals("run-2", second.runs().getFirst().id(), "invalidate 之后必须重新查，不能用旧快照");
        } finally {
            release.countDown();
        }
    }

    @Test
    void 归档读取带回逻辑日运行类型与失败分级() {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                if (sql.contains("information_schema.tables")) {
                    return result(List.of(List.of("1")));
                }
                return result(List.of(List.of(
                        "run-1", "quality", "--job quality", "FAILED", "4",
                        "1761900000000", "1761900005000", "5000", "", "失败",
                        "2026-12-01", "BACKFILL", "BLOCKING")));
            }
        };
        BatchHistoryService history = new BatchHistoryService(queryService, PlatformConfig.load());

        var run = history.find("run-1");

        assertEquals("2026-12-01", run.logicalDate().toString());
        assertEquals(com.demo.lake.common.batch.RunKind.BACKFILL, run.runKind());
        assertEquals(com.demo.lake.common.batch.FailureClass.BLOCKING, run.failureClass());
    }

    @Test
    void 归档列表按runId去重且详情取最新尝试() {
        AtomicReference<String> detailSql = new AtomicReference<>();
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                if (sql.contains("information_schema.tables")) {
                    return result(List.of(List.of("1")));
                }
                if (sql.contains("WHERE run_id")) {
                    detailSql.set(sql);
                    return result(List.of(attempt("run-1", 2, 1761900100000L, 1761900105000L)));
                }
                // 归档按 started_ms 倒序：同一 run_id 的第二次尝试在前
                return result(List.of(
                        attempt("run-1", 2, 1761900100000L, 1761900105000L),
                        attempt("run-1", 1, 1761900000000L, 1761900005000L)));
            }
        };
        BatchHistoryService history = new BatchHistoryService(queryService, PlatformConfig.load());

        var runs = history.recent(20).runs();
        assertEquals(1, runs.size(), "同一 run_id 只保留一条，不能把两次尝试都列出来");
        assertEquals(2, runs.getFirst().runSeq(), "保留的是最新一次尝试");
        assertEquals(2, history.find("run-1").runSeq(), "详情也必须取最新尝试");
        assertTrue(detailSql.get().contains("ORDER BY started_ms DESC"),
                "按 id 查详情必须显式取最新尝试: " + detailSql.get());
    }

    @Test
    void 老归档没有失败分级时按退出码补() {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                if (sql.contains("information_schema.tables")) {
                    return result(List.of(List.of("1")));
                }
                return result(List.of(List.of(
                        "run-2", "ingest", "--job ingest", "FAILED", "3",
                        "1761900000000", "1761900005000", "5000", "", "失败",
                        "", "", "")));
            }
        };
        BatchHistoryService history = new BatchHistoryService(queryService, PlatformConfig.load());

        var run = history.find("run-2");

        assertEquals(com.demo.lake.common.batch.FailureClass.RETRYABLE, run.failureClass(),
                "老记录 failure_class 为空时必须按退出码 3 补成 RETRYABLE");
    }

    private static QueryResult result(List<List<String>> rows) {
        return new QueryResult(List.of(), rows, rows.size(), false, 0, null);
    }

    private static List<String> row(String runId) {
        return List.of(runId, "init", "--job init", "SUCCEEDED", "0",
                "1761900000000", "1761900005000", "5000", "", "完成");
    }

    private static List<String> attempt(
            String runId,
            int runSeq,
            long startedMs,
            long finishedMs) {
        return List.of(runId, "ingest", "--job ingest", "FAILED", "3",
                String.valueOf(startedMs), String.valueOf(finishedMs), "5000", "", "失败",
                "2026-12-08", "DAILY", "RETRYABLE", String.valueOf(runSeq));
    }
}
