package com.demo.lake.common.quality;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;
import lombok.experimental.UtilityClass;

import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 把质量检查模板绑上表名、阈值与范围谓词，返回可直接交给 spark.sql() 的单条语句。
 *
 * <p><b>本类不认识任何具体检查项</b>：业务谓词写在各自的 {@code sql/quality/*.sql} 模板里，
 * 范围谓词只按注册表字段推导（{@link QualityCheck#scope()} /
 * {@link QualityCheck#lookbackDays()} / {@link QualityCheck#source()}）：</p>
 * <ul>
 *   <li>{@link QualityScope#FULL_TABLE} 项（相邻天比值）不吃单日范围，渲染结果与日常一致；</li>
 *   <li>{@code source = gold} 按 {@code dt}（分区键）：{@code lookbackDays=1} → {@code dt = D}，
 *       {@code lookbackDays=2} → {@code dt BETWEEN D-1 AND D}；</li>
 *   <li>{@code source = silver/bronze} 按 {@code event_time}（分区 {@code days(event_time)}）：
 *       {@code lookbackDays} 天半开区间 {@code [D-(n-1), D+1)}。</li>
 * </ul>
 *
 * <table>
 *   <tr><th>占位符</th><th>内容</th></tr>
 *   <tr><td>{@code range_prefix}</td><td>{@code ""} 或 {@code "范围 AND "}；模板写成 {@code WHERE ${range_prefix}(业务谓词)}</td></tr>
 *   <tr><td>{@code range_where} / {@code quality_where}</td><td>{@code ""} 或 {@code " WHERE 范围"}</td></tr>
 *   <tr><td>{@code range_and}</td><td>{@code ""} 或 {@code " AND 范围"}</td></tr>
 *   <tr><td>{@code touched_filter}</td><td>唯一性检查的半连接范围（按 order_id 触达该日）</td></tr>
 *   <tr><td>{@code range_label}</td><td>{@code 'all'} 或 {@code '2026-12-01'} / {@code '2026-11-30~2026-12-01'}，写进 detail</td></tr>
 *   <tr><td>{@code threshold}</td><td>注册表阈值的字面量，observed 与 detail 共用（单一事实源）</td></tr>
 *   <tr><td>{@code status_domain} / {@code category_domain} / {@code currency_domain}</td>
 *       <td>来自 {@link QualityDomainCatalog} 的白名单 SQL 字面量列表</td></tr>
 * </table>
 */
@UtilityClass
public final class QualitySql {

    public static String render(QualityCheck check, PlatformConfig platformConfig) {
        return render(check, platformConfig, null);
    }

    /**
     * 带逻辑日范围的渲染：不传范围时与日常口径一致；传范围时 observed 与 detail 用同一范围。
     */
    public static String render(
            QualityCheck check,
            PlatformConfig platformConfig,
            LogicalDateRange range) {
        Map<String, String> vars = vars(platformConfig, check);
        String rangeClause = rangeClause(check, range);
        String where = rangeClause == null ? "" : " WHERE " + rangeClause;

        vars.put("range_prefix", rangeClause == null ? "" : rangeClause + " AND ");
        vars.put("range_where", where);
        vars.put("quality_where", where);
        vars.put("range_and", rangeClause == null ? "" : " AND " + rangeClause);
        vars.put("touched_filter", touchedFilter(rangeClause, platformConfig));
        vars.put("range_label", rangeLabel(check, range));
        vars.put("status_domain", literalList(QualityDomainCatalog.STATUS_VALUES));
        vars.put("category_domain", literalList(QualityDomainCatalog.CATEGORY_VALUES));
        vars.put("currency_domain", literalList(QualityDomainCatalog.CURRENCY_VALUES));

        List<String> statements = SqlScript.split(SqlTemplate.renderResource(check.resource(), vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("质量检查模板应只有一条语句: " + check.resource());
        }
        return SqlScript.stripComments(statements.get(0)).trim();
    }

    /**
     * 范围谓词（裸表达式，不含 WHERE/AND）：按注册表的 scope / source / lookbackDays 推导。
     *
     * @return {@code null} 表示不注入范围（日常口径或 FULL_TABLE 项）
     */
    private static String rangeClause(
            QualityCheck check,
            LogicalDateRange range) {
        if (range == null || check.scope() == QualityScope.FULL_TABLE) {
            return null;
        }
        int lookback = Math.max(1, check.lookbackDays());
        LocalDate firstDay = range.start().minusDays(lookback - 1L);
        if ("gold".equals(check.source())) {
            return lookback == 1
                    ? "dt = " + range.startDateLiteral()
                    : "dt BETWEEN DATE '" + firstDay + "' AND " + range.startDateLiteral();
        }
        if (lookback == 1) {
            return range.eventTimeFilter("event_time");
        }
        return "event_time >= TIMESTAMP '" + firstDay + " 00:00:00' AND event_time < TIMESTAMP '"
                + range.endExclusive() + " 00:00:00'";
    }

    /** 唯一性检查不能按 dt 过滤（跨日重复正是要抓的错）：范围改成按 order_id 半连接触达该日 */
    private static String touchedFilter(
            String rangeClause,
            PlatformConfig platformConfig) {
        if (rangeClause == null) {
            return "";
        }
        String silverTable = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn();
        return " WHERE order_id IN (SELECT order_id FROM " + silverTable + " WHERE " + rangeClause + ")";
    }

    private static String rangeLabel(
            QualityCheck check,
            LogicalDateRange range) {
        if (range == null || check.scope() == QualityScope.FULL_TABLE) {
            return "'all'";
        }
        int lookback = Math.max(1, check.lookbackDays());
        if (lookback <= 1) {
            return "'" + range.start() + "'";
        }
        return "'" + range.start().minusDays(lookback - 1L) + "~" + range.start() + "'";
    }

    private static String literalList(List<String> values) {
        return values.stream()
                .map(value -> "'" + value.replace("'", "''") + "'")
                .reduce((left, right) -> left + ", " + right)
                .orElse("''");
    }

    private static Map<String, String> vars(
            PlatformConfig platformConfig,
            QualityCheck check) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("silver_table", TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        vars.put("gold_table", TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn());
        vars.put("threshold", Double.toString(check.threshold()));
        return vars;
    }
}
