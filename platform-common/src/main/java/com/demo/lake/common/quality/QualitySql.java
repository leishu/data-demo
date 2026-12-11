package com.demo.lake.common.quality;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;
import lombok.experimental.UtilityClass;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 把质量检查模板绑上表名，返回可直接交给 spark.sql() 的单条语句 */
@UtilityClass
public final class QualitySql {

    private static final String SILVER_NOT_NULL =
            "order_id IS NULL OR user_id IS NULL OR amount IS NULL OR event_time IS NULL";
    private static final String SILVER_AMOUNT_RANGE = "amount < 0 OR amount > 1000000";
    private static final String GOLD_REFUND_DETAIL = "gmv > 0 AND refund_amount / gmv > 1";
    private static final String GOLD_NET_DETAIL = "abs(net_revenue - (gmv - refund_amount)) > 0.01";

    public static String render(QualityCheck check, PlatformConfig platformConfig) {
        return render(check, platformConfig, null);
    }

    /**
     * 带逻辑日范围的渲染：不传范围时与现状逐字节一致；传范围时 observed 与 detail 用同一范围。
     * 各检查的范围键见设计文档 §4.4：silver/bronze 用 event_time，gold 用 dt。
     */
    public static String render(
            QualityCheck check,
            PlatformConfig platformConfig,
            LogicalDateRange range) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("touched_filter", "");
        vars.put("quality_filter", "");
        vars.put("quality_where", "");
        vars.put("quality_detail_filter", "");
        switch (check.name()) {
            case "silver_not_null" -> vars.put("quality_filter", SILVER_NOT_NULL);
            case "silver_amount_range" -> vars.put("quality_filter", SILVER_AMOUNT_RANGE);
            case "gold_refund_rate" -> vars.put("quality_detail_filter", GOLD_REFUND_DETAIL);
            case "gold_net_revenue" -> vars.put("quality_detail_filter", GOLD_NET_DETAIL);
            default -> {
                // 其余检查项没有日常谓词：空字符串让模板渲染结果与改造前一致
            }
        }
        if (range != null) {
            applyRange(check, vars, range,
                    TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        }
        List<String> statements = SqlScript.split(SqlTemplate.renderResource(check.resource(), vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("质量检查模板应只有一条语句: " + check.resource());
        }
        return SqlScript.stripComments(statements.get(0)).trim();
    }

    private static void applyRange(
            QualityCheck check,
            Map<String, String> vars,
            LogicalDateRange range,
            String silverTable) {
        String eventFilter = range.eventTimeFilter("event_time");
        String goldFilter = "dt = " + range.startDateLiteral();
        switch (check.name()) {
            case "silver_unique" -> vars.put("touched_filter",
                    " WHERE order_id IN (SELECT order_id FROM " + silverTable
                            + " WHERE " + eventFilter + ")");
            case "silver_not_null" -> vars.put("quality_filter",
                    eventFilter + " AND (" + SILVER_NOT_NULL + ")");
            case "silver_amount_range" -> vars.put("quality_filter",
                    eventFilter + " AND (" + SILVER_AMOUNT_RANGE + ")");
            case "bronze_duplicate_rate" -> vars.put("quality_where", " WHERE " + eventFilter);
            case "gold_refund_rate" -> {
                vars.put("quality_where", " WHERE " + goldFilter);
                vars.put("quality_detail_filter", goldFilter + " AND " + GOLD_REFUND_DETAIL);
            }
            case "gold_net_revenue" -> {
                vars.put("quality_where", " WHERE " + goldFilter);
                vars.put("quality_detail_filter", goldFilter + " AND " + GOLD_NET_DETAIL);
            }
            case "gold_row_count" -> {
                // 回填模式跳过该 WARN 项，由作业层生成证据行
            }
            default -> throw new IllegalArgumentException("未登记范围谓词的质量检查: " + check.name());
        }
    }

    private static Map<String, String> vars(PlatformConfig platformConfig) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("silver_table", TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        vars.put("gold_table", TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn());
        return vars;
    }
}
