package com.demo.lake.server.batch.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.model.ReadinessView;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 读湖表 {@code ops.data_readiness} 的就绪信号，供调度器与提交前置校验使用。
 *
 * <p>语义：没有信号或信号过期 → ready=false, reason=STALE；查询失败 → 503（fail closed）。
 * 阻塞 JDBC 走调用方的 blocking 调度器（本方法由 Controller 包在 Mono.fromCallable 里调用）。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class ReadinessService {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final String SELECT_LATEST = """
            SELECT ready, reason, checked_ms, source FROM %s
            WHERE source = ? AND logical_date = ?
              AND (check_kind = 'GATE' OR check_kind IS NULL)
            ORDER BY checked_ms DESC LIMIT 1
            """;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final LakeProperties properties;

    /**
     * 查指定逻辑日的就绪信号。
     *
     * @param job         作业名（用于推导源名）
     * @param logicalDate 逻辑日 YYYY-MM-DD
     * @return 就绪视图；没有信号时 ready=false
     */
    public ReadinessView check(
            String job,
            String logicalDate) {
        LocalDate date;
        try {
            date = LocalDate.parse(logicalDate == null ? "" : logicalDate.trim());
        } catch (DateTimeParseException e) {
            throw new ApiException(ErrorCode.BATCH_KEY_INVALID,
                    "date 必须是 YYYY-MM-DD: " + logicalDate, Map.of());
        }
        String source = sourceFor(job);
        int ttlMinutes = properties.getBatch().getReadinessTtlMinutes();
        String table = table();
        String sql = String.format(SELECT_LATEST, table);
        QueryResult result;
        try {
            // 日期与 source 都走 ? 绑定：date 来自查询参数，绝不能拼进 SQL
            result = queryService.executeQuiet(sql, null, source, java.sql.Date.valueOf(date));
        } catch (RuntimeException e) {
            // fail closed：查不到就不放行
            log.warn("读就绪信号失败: {}", e.getMessage());
            throw new ApiException(ErrorCode.QUERY_ENGINE_UNAVAILABLE,
                    "无法读取数据就绪信号", Map.of(), e);
        }
        if (result.rows().isEmpty()) {
            return new ReadinessView(false, List.of("STALE: 没有就绪信号"), null, source);
        }
        List<String> row = result.rows().getFirst();
        boolean ready = "true".equalsIgnoreCase(text(row, 0));
        String reason = text(row, 1);
        Long checkedMs = toLong(text(row, 2));
        Instant checkedAt = checkedMs == null ? null : Instant.ofEpochMilli(checkedMs);
        // 信号过期检查
        if (checkedAt != null && ttlMinutes > 0) {
            Instant expiry = Instant.now().minusSeconds(ttlMinutes * 60L);
            if (checkedAt.isBefore(expiry)) {
                return new ReadinessView(false,
                        List.of("STALE: 信号过期（checkedAt=" + checkedAt + "）"), checkedAt, source);
            }
        }
        if (!ready) {
            return new ReadinessView(false,
                    List.of(reason == null ? "NOT_READY" : reason), checkedAt, source);
        }
        return new ReadinessView(true, List.of(), checkedAt, source);
    }

    /**
     * 作业 → 数据源：显式配置优先（按 job 覆盖），否则退回 ingest-source 的目录名。
     *
     * <p>多上游时不要靠「所有作业都猜同一个目录」：配置里
     * {@code lake.batch.readiness-sources.ingest=orders} 才能真正把作业和源绑定。</p>
     */
    private String sourceFor(String job) {
        String configured = properties.getBatch().getReadinessSources().get(job);
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        String fallback = defaultSourceName(properties);
        return fallback != null ? fallback : job;
    }

    /**
     * 缺省源名：从 lake.batch.ingest-source 推导「目录尾段」。
     *
     * <p>与 {@link #sourceFor(String)} 的 fallback 分支保持同一推导，
     * 供看板等不绑定具体作业的场景取缺省 source（无配置时返回 null）。</p>
     */
    public static String defaultSourceName(LakeProperties properties) {
        String ingestSource = properties.getBatch().getIngestSource();
        if (ingestSource != null && !ingestSource.isBlank()) {
            String cleaned = ingestSource.replaceAll("/+$", "");
            int slash = cleaned.lastIndexOf('/');
            return slash >= 0 ? cleaned.substring(slash + 1) : cleaned;
        }
        return null;
    }

    private String table() {
        String catalog = platformConfig.catalogName();
        if (catalog == null || !IDENTIFIER.matcher(catalog).matches()) {
            throw new IllegalStateException("非法 catalog 名: " + catalog);
        }
        return catalog + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS;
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
