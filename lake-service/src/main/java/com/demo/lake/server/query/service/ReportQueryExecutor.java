package com.demo.lake.server.query.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.ReportSqlEntry;
import com.demo.lake.server.report.model.ReportMetadata;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.sql.Date;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * 报表受控执行器：同包访问 QueryService 的包内配额/旁路执行入口，
 * 统一承担业务 3 条串行 SQL、元数据 M1/M2 与下拉 distinct。
 *
 * <p>标 {@code @Component} 而不是 {@code @Service}：类名后缀是角色 Executor，不受
 * “@Service 必须以 Service 结尾”的 ArchUnit 约束。</p>
 */
@Slf4j
@Component
public class ReportQueryExecutor {

    private static final long METADATA_BUDGET_CAP_SECONDS = 10L;
    private static final long RESERVE_PER_REMAINING_NANOS = 2_000_000_000L;

    private final QueryService queryService;
    private final LakeProperties properties;
    private final Scheduler blocking;
    private final LongSupplier clockNanos;

    @Autowired
    public ReportQueryExecutor(
            QueryService queryService,
            LakeProperties properties,
            Scheduler blocking) {
        this(queryService, properties, blocking, System::nanoTime);
    }

    /** 包内测试构造器：注入可控时钟，预算/预留/截止时间不真睡 */
    ReportQueryExecutor(
            QueryService queryService,
            LakeProperties properties,
            Scheduler blocking,
            LongSupplier clockNanos) {
        this.queryService = queryService;
        this.properties = properties;
        this.blocking = blocking;
        this.clockNanos = clockNanos;
    }

    /**
     * 业务 3 条 SQL 串行执行：整个执行共享 1 个配额 permit 与总时间预算，
     * 每条按后续剩余条数做比例封顶预留，传给 QueryService 的是扣掉预留后的语句绝对截止时刻。
     */
    public Mono<List<QueryResult>> executeSequential(
            String client,
            List<ReportSqlEntry> statements) {
        return executeSequential(client, statements, new AtomicInteger());
    }

    /** 带已发起条数计数器的版本：ReportService 用它填审计的 executedSqlCount */
    public Mono<List<QueryResult>> executeSequential(
            String client,
            List<ReportSqlEntry> statements,
            AtomicInteger executedSqlCount) {
        return queryService.withQuota(client, () -> Mono.fromCallable(() -> {
            long timeoutSeconds = properties.getQuery().getTimeoutSeconds();
            long effectiveBudgetNanos = Math.max(1_000_000_000L,
                    (timeoutSeconds - 5L) * 1_000_000_000L);
            long deadlineNanos = clockNanos.getAsLong() + effectiveBudgetNanos;
            List<QueryResult> results = new ArrayList<>(statements.size());
            for (int i = 0; i < statements.size(); i++) {
                ReportSqlEntry entry = statements.get(i);
                int remainingStatements = statements.size() - 1 - i;
                long now = clockNanos.getAsLong();
                long available = deadlineNanos - now;
                long reserveCap = RESERVE_PER_REMAINING_NANOS * remainingStatements;
                long proportional = available > 0
                        ? available * remainingStatements / (remainingStatements + 1) : 0;
                long reserve = Math.min(reserveCap, Math.max(0, proportional));
                long remaining = available - reserve;
                if (remaining <= 0) {
                    throw new TrinoUnavailableException("报表查询超出总时间预算，未发起下一条 SQL");
                }
                long statementDeadlineNanos = now + remaining;
                executedSqlCount.incrementAndGet();
                results.add(queryService.executeWithTimeout(
                        entry.sql(), null, statementDeadlineNanos, entry.paramsArray()));
            }
            return results;
        }).subscribeOn(blocking));
    }

    /** 元数据 M1/M2：共享 min(timeout-seconds, 10) 秒绝对 deadline，走 reportMetaJdbc 池 */
    public Mono<ReportMetadata> loadMetadata() {
        return Mono.fromCallable(this::loadMetadataBlocking).subscribeOn(blocking);
    }

    private ReportMetadata loadMetadataBlocking() {
        long timeoutSeconds = properties.getQuery().getTimeoutSeconds();
        long budgetSeconds = Math.min(Math.max(1L, timeoutSeconds), METADATA_BUDGET_CAP_SECONDS);
        long deadlineNanos = clockNanos.getAsLong() + budgetSeconds * 1_000_000_000L;
        QueryResult latestResult = queryService.executeReportMeta(ReportSqlCatalog.M1, null, deadlineNanos);
        String latestRaw = firstCell(latestResult);
        if (latestRaw == null || latestRaw.isBlank()) {
            return new ReportMetadata(null, null);
        }
        LocalDate latestDt;
        try {
            latestDt = LocalDate.parse(latestRaw.trim());
        } catch (DateTimeParseException e) {
            throw new TrinoUnavailableException("报表元数据 latest_dt 格式非法: " + latestRaw, e);
        }
        if (deadlineNanos - clockNanos.getAsLong() <= 0) {
            throw new TrinoUnavailableException("报表元数据查询超出时间预算");
        }
        QueryResult updatedResult = queryService.executeReportMeta(
                ReportSqlCatalog.M2, null, deadlineNanos, Date.valueOf(latestDt));
        return new ReportMetadata(latestDt, isoUtc(firstCell(updatedResult)));
    }

    /** 下拉 distinct 查询：走 reportOptionJdbc 池，按配置 timeout-seconds 设语句超时，不占用户配额 */
    public Mono<QueryResult> executeReportOption(
            String sql,
            Integer maxRows,
            Object... params) {
        return Mono.fromCallable(() -> queryService.executeReportOption(sql, maxRows, params))
                .subscribeOn(blocking);
    }

    private static String firstCell(QueryResult result) {
        if (result == null || result.rows() == null || result.rows().isEmpty()) {
            return null;
        }
        List<String> row = result.rows().getFirst();
        return row == null || row.isEmpty() ? null : row.getFirst();
    }

    private static String isoUtc(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String value = raw.trim();
        try {
            return DateTimeFormatter.ISO_INSTANT.format(OffsetDateTime.parse(value).toInstant());
        } catch (DateTimeParseException offsetError) {
            // 继续尝试无时区墙钟（Trino timestamp 是 UTC 墙钟）
        }
        try {
            return DateTimeFormatter.ISO_INSTANT.format(LocalDateTime.parse(value).toInstant(ZoneOffset.UTC));
        } catch (DateTimeParseException localError) {
            // 非空却无法解析说明上游类型漂移，按元数据异常返回受控 503，不回退原始字符串
            log.warn("报表元数据 updated_at 格式非法: {}", value);
            throw new TrinoUnavailableException("报表元数据 updated_at 格式非法: " + value, localError);
        }
    }
}
