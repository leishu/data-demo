package com.demo.lake.server.governance.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.lineage.ColumnEdge;
import com.demo.lake.common.lineage.LineageCatalog;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.LineageView;
import com.demo.lake.server.governance.model.LineageView.ColumnEdgeView;
import com.demo.lake.server.governance.model.LineageView.RunPageView;
import com.demo.lake.server.governance.model.LineageView.RunView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 血缘查询：声明部分来自转换 SQL 的 @lineage 注释，运行部分来自 ops.lineage_runs。
 *
 * <p>从 gold 查时 upstream 给出 silver → bronze，runs 给出每次写入的 run_id 与 snapshot_id；
 * 表名走白名单，不把用户输入拼进 SQL。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class LineageService {

    /** 同一张表一次 run 只写一行，不过 recorded_ms 相同时仍靠 run_id / job 定序，否则翻页会重、会漏 */
    private static final String SELECT_RUNS = """
            SELECT run_id, job, snapshot_id, recorded_ms FROM %s WHERE table_name = ?
            ORDER BY recorded_ms DESC, run_id DESC, job ASC OFFSET %d LIMIT %d
            """;
    private static final String COUNT_RUNS = "SELECT count(*) FROM %s WHERE table_name = ?";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final int MAX_LIMIT = 100;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final Scheduler blocking;

    /**
     * 一张表的血缘；{@code limit} / {@code offset} 只作用于「最近写入」，列级声明一次给全。
     *
     * @param table  业务表名，必须在 {@link LineageCatalog} 白名单里
     * @param limit  最近写入每页条数，夹到 1~100
     * @param offset 最近写入起始偏移（0 基），负数当 0
     */
    public Mono<LineageView> forTable(
            String table,
            int limit,
            int offset) {
        if (!LineageCatalog.knownTable(table)) {
            return Mono.error(new ApiException(ErrorCode.GOV_TABLE_UNKNOWN,
                    "未知业务表: " + table, Map.of("table", table == null ? "" : table)));
        }
        int cappedLimit = Math.clamp(limit, 1, MAX_LIMIT);
        int cappedOffset = Math.max(offset, 0);
        return Mono.fromCallable(() -> new LineageView(
                table,
                LineageCatalog.upstream(table),
                LineageCatalog.downstream(table),
                columns(table),
                runs(table, cappedLimit, cappedOffset))).subscribeOn(blocking);
    }

    private static List<ColumnEdgeView> columns(String table) {
        List<ColumnEdgeView> out = new ArrayList<>();
        for (ColumnEdge edge : LineageCatalog.columnsInto(table)) {
            out.add(new ColumnEdgeView(edge.getSourceTable(), edge.getSourceColumn(),
                    edge.getTargetTable(), edge.getTargetColumn()));
        }
        return List.copyOf(out);
    }

    private RunPageView runs(
            String table,
            int cappedLimit,
            int cappedOffset) {
        try {
            String tableName = table();
            QueryResult result = queryService.executeQuiet(
                    String.format(SELECT_RUNS, tableName, cappedOffset, cappedLimit), null, table);
            List<RunView> out = new ArrayList<>();
            for (List<String> row : result.rows()) {
                out.add(new RunView(text(row, 0), text(row, 1), text(row, 2), toLong(text(row, 3))));
            }
            long total = toCount(queryService.executeQuiet(
                    String.format(COUNT_RUNS, tableName), null, table).rows().getFirst().getFirst());
            return new RunPageView(List.copyOf(out), total, cappedOffset, cappedLimit);
        } catch (RuntimeException e) {
            log.warn("读写入血缘失败 {}: {}", table, e.getMessage());
            return new RunPageView(List.of(), 0, cappedOffset, cappedLimit);
        }
    }

    private static long toCount(String value) {
        Long count = toLong(value);
        return count == null ? 0L : count;
    }

    private String table() {
        String catalog = platformConfig.catalogName();
        if (catalog == null || !IDENTIFIER.matcher(catalog).matches()) {
            throw new IllegalStateException("非法 catalog 名: " + catalog);
        }
        return catalog + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.LINEAGE_RUNS;
    }

    private static String text(List<String> row, int index) {
        return index < row.size() ? row.get(index) : null;
    }

    private static Long toLong(String value) {
        try {
            return value == null || value.isBlank() ? null : Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
