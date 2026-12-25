package com.demo.lake.server.governance.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.governance.model.RetentionAuditPageView;
import com.demo.lake.server.governance.model.RetentionAuditView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.util.List;
import java.util.regex.Pattern;

/** 读 ops.retention_audit：保留作业执行前后的审计事件，dry-run 也留痕 */
@Service
@Slf4j
@RequiredArgsConstructor
public class RetentionAuditService {

    /** 同一 run 的 start/done 可能共用 audited_ms，补 run_id / event 做稳定排序键，否则翻页会重、会漏 */
    private static final String SELECT_PAGE = """
            SELECT run_id, event, table_name, dry_run, partitions, row_count, audited_ms, detail
            FROM %s ORDER BY audited_ms DESC, run_id DESC, event ASC OFFSET %d LIMIT %d
            """;
    private static final String COUNT_ALL = "SELECT count(*) FROM %s";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final int MAX_LIMIT = 100;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final Scheduler blocking;

    /**
     * 分页读保留审计事件。
     *
     * @param limit  每页条数，夹到 1~100
     * @param offset 起始偏移（0 基），负数当 0
     */
    public Mono<RetentionAuditPageView> page(
            int limit,
            int offset) {
        int cappedLimit = Math.clamp(limit, 1, MAX_LIMIT);
        int cappedOffset = Math.max(offset, 0);
        return Mono.fromCallable(() -> {
            try {
                return loadPageStrict(cappedLimit, cappedOffset);
            } catch (RuntimeException e) {
                log.warn("读保留审计事件失败: {}", e.getMessage());
                return new RetentionAuditPageView(List.of(), 0, cappedOffset, cappedLimit);
            }
        }).subscribeOn(blocking);
    }

    /**
     * 严格版分页：读失败抛给调用方（治理总览看板用于标 degraded=true）。
     *
     * <p>旁路治理页仍走 {@link #page(int, int)} 的空页兜底；总览不能把读失败当成「没有保留事件」。</p>
     */
    public Mono<RetentionAuditPageView> pageStrict(
            int limit,
            int offset) {
        int cappedLimit = Math.clamp(limit, 1, MAX_LIMIT);
        int cappedOffset = Math.max(offset, 0);
        return Mono.fromCallable(() -> loadPageStrict(cappedLimit, cappedOffset)).subscribeOn(blocking);
    }

    private RetentionAuditPageView loadPageStrict(
            int cappedLimit,
            int cappedOffset) {
        String tableName = table();
        QueryResult result = queryService.executeQuiet(
                String.format(SELECT_PAGE, tableName, cappedOffset, cappedLimit), null);
        List<RetentionAuditView> out = new java.util.ArrayList<>();
        for (List<String> row : result.rows()) {
            out.add(new RetentionAuditView(
                    text(row, 0), text(row, 1), text(row, 2), Boolean.parseBoolean(text(row, 3)),
                    toInt(text(row, 4)), toLong(text(row, 5)), toLong(text(row, 6)), text(row, 7)));
        }
        long total = toLong(queryService.executeQuiet(
                String.format(COUNT_ALL, tableName), null).rows().getFirst().getFirst());
        return new RetentionAuditPageView(List.copyOf(out), total, cappedOffset, cappedLimit);
    }

    private String table() {
        String catalog = platformConfig.catalogName();
        if (catalog == null || !IDENTIFIER.matcher(catalog).matches()) {
            throw new IllegalStateException("非法 catalog 名: " + catalog);
        }
        return catalog + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.RETENTION_AUDIT;
    }

    private static String text(List<String> row, int index) {
        return index < row.size() ? row.get(index) : null;
    }

    private static int toInt(String value) {
        try {
            return value == null || value.isBlank() ? 0 : Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static long toLong(String value) {
        try {
            return value == null || value.isBlank() ? 0 : Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
