package com.demo.lake.server.governance.service;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.common.quality.QualityScope;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.governance.model.DqTrendPointView;
import com.demo.lake.server.governance.model.DqTrendView;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 读湖表 {@code ops.dq_results}（quality 作业写入的失败/通过证据）。
 *
 * <p>和 {@code BatchHistoryService} 一样是旁路数据：表还没建或 Trino 不可用时 {@link #recent(int)}
 * 返回空列表，不让治理页因为质量问题打不开；{@link #latestPerCheck()} 与 {@link #trend(String, int)}
 * 是严格版本（读失败要抛），给指标采集与趋势曲线用——它们必须能区分「全部通过」和「根本没读到」。</p>
 *
 * <p><b>按注册表的 scope 选区</b>：{@link QualityScope#DAY} 项只认 {@code logical_date IS NOT NULL}
 * 的行，{@link QualityScope#FULL_TABLE} 项只认 {@code logical_date IS NULL} 的行。回填模式给全表口径
 * 写的跳过证据行（observed=0, logical_date=D）不属于任何一类，因此不会冒充 PASS 进指标或趋势。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class DqResultService {

    private static final String COLUMNS = "run_id, snapshot_id, \"check\", severity, observed, threshold,"
            + " detail, checked_ms, logical_date";
    private static final String SELECT = "SELECT " + COLUMNS + " FROM %s ORDER BY checked_ms DESC LIMIT %d";
    private static final String TREND = """
            SELECT logical_date, observed, threshold, run_id FROM (
              SELECT logical_date, observed, threshold, run_id, checked_ms,
                     row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
              FROM %s
              WHERE "check" = '%s' AND logical_date IS NOT NULL AND logical_date >= DATE '%s'
            ) WHERE rn = 1 ORDER BY logical_date
            """;
    /**
     * 每个检查项按「logical_date 是否为空」各取最新一行（最多两行/check）。
     *
     * <p>分区键必须带 {@code (logical_date IS NULL)}：{@code gold_row_count} 是 FULL_TABLE，
     * 但回填跳过证据行的 {@code logical_date=D} 非空，只按 check 分区取最新一行可能正好拿到跳过行，
     * Java 侧按 scope 一筛就把它丢掉，gauge 永远拿不到新值。</p>
     */
    private static final String LATEST_PER_CHECK = """
            SELECT run_id, snapshot_id, "check", severity, observed, threshold, detail, checked_ms, logical_date
            FROM (
              SELECT run_id, snapshot_id, "check", severity, observed, threshold, detail, checked_ms, logical_date,
                     row_number() OVER (
                       PARTITION BY "check", (logical_date IS NULL)
                       ORDER BY checked_ms DESC, run_id DESC
                     ) AS rn
              FROM %s
            ) WHERE rn = 1
            """;
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final int MAX_LIMIT = 100;
    private static final int MAX_TREND_DAYS = 90;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;
    private final Scheduler blocking;

    public Mono<List<DqResultView>> recent(int limit) {
        return Mono.fromCallable(() -> {
            try {
                return loadStrict(Math.clamp(limit, 1, MAX_LIMIT));
            } catch (RuntimeException e) {
                // 治理页是旁路：表还没建或 Trino 不可用时返回空列表，别让页面打不开
                log.warn("读质量检查结果失败: {}", e.getMessage());
                return List.<DqResultView>of();
            }
        }).subscribeOn(blocking);
    }

    /**
     * 每个检查项取最新一行（严格版本，读失败抛给调用方）；DAY/FULL_TABLE 两类各最多一条，
     * 调用方（指标采集）按注册表的 scope 选对应那条。
     *
     * <p>用 {@code row_number()} 在 Trino 侧取，不再把「最近 100 条」拉回来靠窗口兜着——
     * 12 项检查 × 7 天窗口一次就是几十行，回填再加一轮就能把 100 行顶掉。</p>
     */
    public Mono<List<DqResultView>> latestPerCheck() {
        return Mono.fromCallable(this::loadLatestPerCheck).subscribeOn(blocking);
    }

    /**
     * 某个检查项按逻辑日的趋势：每个逻辑日取最新一次运行，窗口内没有点就返回空数组。
     *
     * @param checkName 检查名，必须在 {@code QualityChecks} 注册且 scope = DAY
     * @param days      窗口天数，夹到 1~90
     */
    public Mono<DqTrendView> trend(String checkName, int days) {
        QualityCheck check = QualityChecks.get(checkName);
        if (check == null) {
            throw new ApiException(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN, "未知质量检查项: " + checkName);
        }
        if (check.scope() != QualityScope.DAY) {
            throw new ApiException(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN,
                    "检查项 " + checkName + " 是全表口径，没有按日趋势");
        }
        int windowDays = Math.clamp(days, 1, MAX_TREND_DAYS);
        LocalDate start = LocalDate.now(ZoneOffset.UTC).minusDays(windowDays - 1L);
        return Mono.fromCallable(() -> {
            String sql = String.format(TREND, table(), check.name(), start);
            QueryResult result = queryService.executeQuiet(sql, null);
            List<DqTrendPointView> points = new ArrayList<>();
            Double threshold = null;
            for (List<String> row : result.rows()) {
                Double observed = toDouble(text(row, 1));
                Double rowThreshold = toDouble(text(row, 2));
                LocalDate logicalDate = toDate(text(row, 0));
                if (logicalDate == null || observed == null || rowThreshold == null) {
                    continue;
                }
                points.add(new DqTrendPointView(logicalDate, observed, observed <= rowThreshold, text(row, 3)));
                // 结果按 logical_date 升序，循环最后一次赋值即窗口内最新日期的 threshold
                threshold = rowThreshold;
            }
            return new DqTrendView(check.name(), threshold, List.copyOf(points));
        }).subscribeOn(blocking);
    }

    private List<DqResultView> loadStrict(int cappedLimit) {
        QueryResult result = queryService.executeQuiet(String.format(SELECT, table(), cappedLimit), null);
        return result.rows().stream().map(DqResultService::toView).toList();
    }

    private List<DqResultView> loadLatestPerCheck() {
        QueryResult result = queryService.executeQuiet(String.format(LATEST_PER_CHECK, table()), null);
        return result.rows().stream().map(DqResultService::toView).toList();
    }

    private String table() {
        String catalog = platformConfig.catalogName();
        if (catalog == null || !IDENTIFIER.matcher(catalog).matches()) {
            throw new IllegalStateException("非法 catalog 名: " + catalog);
        }
        return catalog + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.DQ_RESULTS;
    }

    private static DqResultView toView(List<String> row) {
        Double observed = toDouble(text(row, 4));
        Double threshold = toDouble(text(row, 5));
        boolean passed = observed != null && threshold != null && observed <= threshold;
        String check = text(row, 2);
        QualityCheck definition = check == null ? null : QualityChecks.get(check);
        String scope = definition == null ? null : definition.scope().name();
        return new DqResultView(
                text(row, 0), text(row, 1), check, scope, text(row, 3),
                observed, threshold, text(row, 6), toLong(text(row, 7)),
                toDate(text(row, 8)), passed);
    }

    private static String text(List<String> row, int index) {
        return index < row.size() ? row.get(index) : null;
    }

    private static Double toDouble(String value) {
        try {
            return value == null || value.isBlank() ? null : Double.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Long toLong(String value) {
        try {
            return value == null || value.isBlank() ? null : Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static LocalDate toDate(String value) {
        try {
            return value == null || value.isBlank() ? null : LocalDate.parse(value.trim());
        } catch (RuntimeException e) {
            return null;
        }
    }
}
