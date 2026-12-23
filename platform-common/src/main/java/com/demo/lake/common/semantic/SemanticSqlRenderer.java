package com.demo.lake.common.semantic;

import lombok.experimental.UtilityClass;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 把「指标 + 维度 + 过滤」渲染成 SQL。多引擎差异只体现在标识符引号上：
 * Trino 用双引号，Spark 用反引号；口径表达式与过滤语义两处完全一致。
 *
 * <p>所有标识符都来自指标目录的白名单，过滤值按类型转成日期/数字/转义字符串，
 * 所以这个接口不会变成另一个 SQL 注入入口。</p>
 */
@UtilityClass
public final class SemanticSqlRenderer {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
    private static final Map<String, String> SQL_OPS = Map.of(
            "eq", "=", "neq", "<>", "gt", ">", "gte", ">=", "lt", "<", "lte", "<=");

    /** SQL 子句片段集中在这里，render 只负责拼装已校验的标识符/字面量 */
    private static final String SELECT = "SELECT ";
    private static final String SEPARATOR = ", ";
    private static final String AS = " AS ";
    private static final String FROM = " FROM ";
    private static final String WHERE = " WHERE ";
    private static final String AND = " AND ";
    private static final String GROUP_BY = " GROUP BY ";
    private static final String ORDER_BY = " ORDER BY ";
    private static final String DESC = " DESC";
    private static final String LIMIT = " LIMIT ";

    public enum Dialect {
        TRINO {
            @Override
            String ident(String name) {
                return "\"" + name + "\"";
            }
        },
        SPARK {
            @Override
            String ident(String name) {
                return "`" + name + "`";
            }
        };

        abstract String ident(String name);
    }

    public static String render(MetricDefinition metric, String tableFqn, List<String> dimensions,
                                List<SemanticFilter> filters, int limit, Dialect dialect) {
        if (metric == null) {
            throw new IllegalArgumentException("metric / tableFqn / dialect 不能为空");
        }
        return renderBatch(List.of(metric), tableFqn, dimensions, filters, limit, dialect);
    }

    /**
     * 批量渲染：多个指标共享同一张来源表、维度与过滤，合成一条 SELECT
     * （列 = 维度 + 各指标 {@code measure AS 指标名}），口径与单指标渲染完全同源。
     *
     * <p>维度按每个指标自己的白名单逐个校验；过滤字段必须在所有指标的白名单交集里；
     * 指标名不允许重复（别名冲突）。</p>
     */
    public static String renderBatch(List<MetricDefinition> metrics, String tableFqn,
                                     List<String> dimensions, List<SemanticFilter> filters,
                                     int limit, Dialect dialect) {
        if (metrics == null || metrics.isEmpty() || tableFqn == null || dialect == null) {
            throw new IllegalArgumentException("metric / tableFqn / dialect 不能为空");
        }
        if (limit < 1) {
            throw new IllegalArgumentException("limit 必须大于 0: " + limit);
        }
        for (String part : tableFqn.split("\\.")) {
            if (!IDENTIFIER.matcher(part).matches()) {
                throw new IllegalArgumentException("非法表名: " + tableFqn);
            }
        }
        Set<String> metricNames = new LinkedHashSet<>();
        Set<String> commonAllowed = null;
        for (MetricDefinition metric : metrics) {
            if (metric == null) {
                throw new IllegalArgumentException("metric / tableFqn / dialect 不能为空");
            }
            if (!metricNames.add(metric.getName())) {
                throw new IllegalArgumentException("指标不能重复: " + metric.getName());
            }
            Set<String> allowed = new LinkedHashSet<>(metric.getDimensions());
            if (commonAllowed == null) {
                commonAllowed = allowed;
            } else {
                commonAllowed.retainAll(allowed);
            }
        }

        List<String> dims = new ArrayList<>();
        if (dimensions != null) {
            for (String dim : dimensions) {
                for (MetricDefinition metric : metrics) {
                    if (dim == null || !metric.getDimensions().contains(dim)) {
                        throw new IllegalArgumentException("指标 " + metric.getName() + " 不支持维度: " + dim);
                    }
                }
                if (!dims.contains(dim)) {
                    dims.add(dim);
                }
            }
        }
        Set<String> filterAllowed = commonAllowed == null ? Set.of() : commonAllowed;

        StringBuilder sql = new StringBuilder(SELECT);
        for (String dim : dims) {
            sql.append(dialect.ident(dim)).append(SEPARATOR);
        }
        for (int i = 0; i < metrics.size(); i++) {
            if (i > 0) {
                sql.append(SEPARATOR);
            }
            MetricDefinition metric = metrics.get(i);
            sql.append(metric.getMeasure()).append(AS).append(dialect.ident(metric.getName()));
        }
        sql.append(FROM).append(tableFqn);

        if (filters != null && !filters.isEmpty()) {
            sql.append(WHERE);
            for (int i = 0; i < filters.size(); i++) {
                if (i > 0) {
                    sql.append(AND);
                }
                sql.append(condition(filters.get(i), filterAllowed, dialect));
            }
        }
        if (!dims.isEmpty()) {
            sql.append(GROUP_BY);
            for (int i = 0; i < dims.size(); i++) {
                if (i > 0) {
                    sql.append(SEPARATOR);
                }
                sql.append(dialect.ident(dims.get(i)));
            }
            sql.append(ORDER_BY).append(dialect.ident(dims.get(0))).append(DESC);
        }
        // 渲染器不再自行夹取上限：有效行数上限只由服务层一处决定
        // （语义入口按 lake.query.max-rows 收口；需要探测截断时由服务层传入 limit+1）
        sql.append(LIMIT).append(limit);
        return sql.toString();
    }

    private static String condition(
            SemanticFilter filter,
            Set<String> allowed,
            Dialect dialect) {
        if (filter == null || filter.getField() == null || !allowed.contains(filter.getField())) {
            throw new IllegalArgumentException("过滤字段不在指标维度白名单里: " +
                    (filter == null ? "null" : filter.getField()));
        }
        String op = filter.getOp() == null ? "" : filter.getOp().toLowerCase(Locale.ROOT);
        String sqlOp = SQL_OPS.get(op);
        if (sqlOp == null) {
            throw new IllegalArgumentException("不支持的过滤操作: " + filter.getOp());
        }
        return dialect.ident(filter.getField()) + " " + sqlOp + " " + literal(filter.getField(), filter.getValue());
    }

    private static String literal(String field, String value) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("过滤值不能为空: " + field);
        }
        if ("dt".equals(field)) {
            if (!DATE.matcher(value).matches()) {
                throw new IllegalArgumentException("dt 过滤值必须是 yyyy-MM-dd: " + value);
            }
            try {
                LocalDate.parse(value);
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("dt 过滤值不是合法日期: " + value);
            }
            return "DATE '" + value + "'";
        }
        try {
            new BigDecimal(value);
            return value; // 数值字面量，已经校验过
        } catch (NumberFormatException ignored) {
            return "'" + value.replace("'", "''") + "'";
        }
    }
}
