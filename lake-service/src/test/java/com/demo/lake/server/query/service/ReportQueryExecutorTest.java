package com.demo.lake.server.query.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.ReportSqlEntry;
import com.demo.lake.server.report.model.ReportMetadata;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 报表总预算、按比例封顶预留、permit 租约上界与元数据短预算/格式异常 */
class ReportQueryExecutorTest {

    private static final long SECOND = 1_000_000_000L;

    private static final class RecordingQueryService extends QueryService {
        private final AtomicLong clock;
        final List<Long> deadlines = new ArrayList<>();
        final List<String> executedSql = new ArrayList<>();
        final List<Long> metadataDeadlines = new ArrayList<>();
        Runnable afterFirstExecute;
        Function<String, QueryResult> metadataHandler;
        int metadataCalls;

        RecordingQueryService(
                LakeProperties properties,
                AtomicLong clock) {
            super(null, null, null, null, properties, PlatformConfig.load(),
                    Schedulers.immediate(), null, clock::get);
            this.clock = clock;
        }

        @Override
        <T> Mono<T> withQuota(
                String client,
                Supplier<Mono<T>> work) {
            return work.get();
        }

        @Override
        QueryResult executeWithTimeout(
                String sql,
                Integer maxRows,
                long deadlineNanos,
                Object... params) {
            deadlines.add(deadlineNanos);
            executedSql.add(sql);
            if (executedSql.size() == 1 && afterFirstExecute != null) {
                afterFirstExecute.run();
            }
            return result(List.of("v"), List.of(List.of("ok")));
        }

        @Override
        QueryResult executeReportMeta(
                String sql,
                Integer maxRows,
                long deadlineNanos,
                Object... params) {
            metadataCalls++;
            metadataDeadlines.add(deadlineNanos);
            return metadataHandler.apply(sql);
        }
    }

    private static QueryResult result(
            List<String> columns,
            List<List<String>> rows) {
        List<Column> definitions = columns.stream().map(name -> new Column(name, "varchar")).toList();
        return new QueryResult(definitions, rows, rows.size(), false, 0, null);
    }

    private static List<ReportSqlEntry> statements() {
        return List.of(
                new ReportSqlEntry("--Q1", List.of("a")),
                new ReportSqlEntry("--Q2", List.of("b")),
                new ReportSqlEntry("--Q3", List.of("c")));
    }

    @Test
    void 默认60秒配置按剩余条数比例封顶预留() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        RecordingQueryService queryService = new RecordingQueryService(properties, clock);
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clock::get);

        executor.executeSequential("viewer", statements()).block();

        // 预算 55s：Q1 可用 55s、r=2 预留 min(4s, 55*2/3)=4s → 51s；Q2 预留 min(2s, 55/2)=2s → 53s；Q3 → 55s
        assertEquals(List.of(51 * SECOND, 53 * SECOND, 55 * SECOND), queryService.deadlines);
    }

    @Test
    void 短超时5与9秒首条SQL仍有正剩余时间() {
        for (int timeout = 5; timeout <= 9; timeout += 4) {
            LakeProperties properties = new LakeProperties();
            properties.getQuery().setTimeoutSeconds(timeout);
            AtomicLong clock = new AtomicLong();
            RecordingQueryService queryService = new RecordingQueryService(properties, clock);
            ReportQueryExecutor executor = new ReportQueryExecutor(
                    queryService, properties, Schedulers.immediate(), clock::get);

            executor.executeSequential("viewer", statements()).block();

            long budget = Math.max(SECOND, (timeout - 5L) * SECOND);
            assertTrue(queryService.deadlines.getFirst() > 0, "首条 deadline 必须为正");
            assertTrue(queryService.deadlines.getFirst() < budget, "首条要给后续语句预留时间");
            assertEquals(budget, queryService.deadlines.getLast(), "最后一条拿满剩余预算");
        }
    }

    @Test
    void 预算耗尽时未发起下一条SQL并抛503() {
        LakeProperties properties = new LakeProperties();
        properties.getQuery().setTimeoutSeconds(5);
        AtomicLong clock = new AtomicLong();
        RecordingQueryService queryService = new RecordingQueryService(properties, clock);
        queryService.afterFirstExecute = () -> clock.addAndGet(2 * SECOND);
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clock::get);
        AtomicInteger executedCount = new AtomicInteger();

        assertThrows(TrinoUnavailableException.class,
                () -> executor.executeSequential("viewer", statements(), executedCount).block());

        assertEquals(1, executedCount.get());
        assertEquals(1, queryService.executedSql.size(), "预算耗尽的 Q2 不应发往 Trino");
    }

    @Test
    void permit持有上界在5与9与60秒配置下都小于租约() {
        for (int timeout : List.of(5, 9, 60)) {
            LakeProperties properties = new LakeProperties();
            properties.getQuery().setTimeoutSeconds(timeout);
            AtomicLong clock = new AtomicLong();
            RecordingQueryService queryService = new RecordingQueryService(properties, clock);
            ReportQueryExecutor executor = new ReportQueryExecutor(
                    queryService, properties, Schedulers.immediate(), clock::get);

            executor.executeSequential("viewer", statements()).block();

            long budgetDeadline = queryService.deadlines.getLast();
            long connectWait = properties.getQuery().getConnectionTimeoutMs() * 1_000_000L;
            long roundingMargin = 3 * SECOND;
            long lease = timeout * SECOND + 5 * SECOND;
            long upperBound = budgetDeadline + connectWait + roundingMargin;
            assertTrue(upperBound < lease,
                    "timeout=" + timeout + "s 上界 " + upperBound + "ns 应小于租约 " + lease + "ns");
        }
    }

    @Test
    void 元数据共享min超时10秒短预算且M1空跳过M2() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        RecordingQueryService queryService = new RecordingQueryService(properties, clock);
        queryService.metadataHandler = sql -> result(List.of("latest_dt"), List.of(java.util.Arrays.asList((String) null)));
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clock::get);

        ReportMetadata metadata = executor.loadMetadata().block();

        assertEquals(null, metadata.latestDt());
        assertEquals(null, metadata.dataUpdatedAt());
        assertEquals(1, queryService.metadataCalls, "M1 为 null 时应跳过 M2");
        assertEquals(10 * SECOND, queryService.metadataDeadlines.getFirst(), "默认元数据预算封顶 10s");

        LakeProperties shortProps = new LakeProperties();
        shortProps.getQuery().setTimeoutSeconds(5);
        RecordingQueryService shortService = new RecordingQueryService(shortProps, clock);
        shortService.metadataHandler = queryService.metadataHandler;
        ReportQueryExecutor shortExecutor = new ReportQueryExecutor(
                shortService, shortProps, Schedulers.immediate(), clock::get);
        shortExecutor.loadMetadata().block();
        assertEquals(5 * SECOND, shortService.metadataDeadlines.getFirst(), "元数据预算取 min(timeout, 10)");
    }

    @Test
    void 元数据M1格式非法按受控503而不是500() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        RecordingQueryService queryService = new RecordingQueryService(properties, clock);
        queryService.metadataHandler = sql -> result(List.of("latest_dt"), List.of(List.of("not-a-date")));
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clock::get);

        TrinoUnavailableException error = assertThrows(TrinoUnavailableException.class,
                () -> executor.loadMetadata().block());
        assertTrue(error.getMessage().contains("格式非法"), error.getMessage());
    }

    @Test
    void 元数据M2把LocalDateTime墙钟与OffsetDateTime统一转成UTC的ISO8601Z() {
        List<String> rawValues = List.of(
                "2026-12-22T05:53:03.358137",
                "2026-12-22T05:53:03.358137Z",
                "2026-12-22T13:53:03.358137+08:00",
                "2026-12-22T05:53Z");
        List<String> expectedValues = List.of(
                "2026-12-22T05:53:03.358137Z",
                "2026-12-22T05:53:03.358137Z",
                "2026-12-22T05:53:03.358137Z",
                "2026-12-22T05:53:00Z");
        for (int i = 0; i < rawValues.size(); i++) {
            String rawUpdatedAt = rawValues.get(i);
            LakeProperties properties = new LakeProperties();
            AtomicLong clock = new AtomicLong();
            RecordingQueryService queryService = new RecordingQueryService(properties, clock);
            queryService.metadataHandler = sql -> sql.contains("updated_at")
                    ? result(List.of("data_updated_at"), List.of(List.of(rawUpdatedAt)))
                    : result(List.of("latest_dt"), List.of(List.of("2026-12-22")));
            ReportQueryExecutor executor = new ReportQueryExecutor(
                    queryService, properties, Schedulers.immediate(), clock::get);

            ReportMetadata metadata = executor.loadMetadata().block();

            assertEquals(LocalDate.parse("2026-12-22"), metadata.latestDt());
            assertEquals(expectedValues.get(i), metadata.dataUpdatedAt(), "输入 " + rawUpdatedAt);
            assertEquals(2, queryService.metadataCalls, "M1 非空时应执行 M2");
        }
    }

    @Test
    void 元数据M2非空但格式非法按受控503而不是回退原始值() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        RecordingQueryService queryService = new RecordingQueryService(properties, clock);
        queryService.metadataHandler = sql -> sql.contains("updated_at")
                ? result(List.of("data_updated_at"), List.of(List.of("not-a-time")))
                : result(List.of("latest_dt"), List.of(List.of("2026-12-22")));
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clock::get);

        TrinoUnavailableException error = assertThrows(TrinoUnavailableException.class,
                () -> executor.loadMetadata().block());
        assertTrue(error.getMessage().contains("updated_at 格式非法"), error.getMessage());
        assertEquals(2, queryService.metadataCalls, "M1 非空时应执行 M2");
    }
}
