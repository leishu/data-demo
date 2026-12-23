package com.demo.lake.common.sql;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 参数化查询模板目录（单一事实源）。
 *
 * <p>模板 SQL 外置在 classpath 的 {@code sql/templates/} 下，占位符只允许两类：
 * 服务端注入的 {@code catalog} / {@code database}，以及本目录显式声明的参数白名单。</p>
 */
public final class QueryTemplateCatalog {

    /** 服务端注入的内置变量：不是调用方参数，不允许前端覆盖 */
    public static final String BUILT_IN_CATALOG = "catalog";
    public static final String BUILT_IN_DATABASE = "database";

    private static final List<QueryTemplate> TEMPLATES = List.of(
            new QueryTemplate(
                    "daily_revenue",
                    "每日营收",
                    "ADS 汇总层按业务日区间汇总订单数、GMV、退款与净收入",
                    "sql/adhoc/01_daily_revenue.sql",
                    "sql/templates/01_daily_revenue.sql",
                    List.of(
                            new QueryTemplateParam("from", "起始业务日", QueryTemplateParamType.DATE,
                                    "2026-12-01", "闭区间起点（含），格式 yyyy-MM-dd"),
                            new QueryTemplateParam("to", "结束业务日", QueryTemplateParamType.DATE,
                                    "2026-12-07", "闭区间终点（含），格式 yyyy-MM-dd"))),
            new QueryTemplate(
                    "top_merchants",
                    "商户 GMV 排行",
                    "ADS 汇总层按业务日区间统计商户 GMV、净收入与订单数排行",
                    "sql/adhoc/02_top_merchants.sql",
                    "sql/templates/02_top_merchants.sql",
                    List.of(
                            new QueryTemplateParam("from", "起始业务日", QueryTemplateParamType.DATE,
                                    "2026-12-01", "闭区间起点（含），格式 yyyy-MM-dd"),
                            new QueryTemplateParam("to", "结束业务日", QueryTemplateParamType.DATE,
                                    "2026-12-07", "闭区间终点（含），格式 yyyy-MM-dd"),
                            new QueryTemplateParam("limit", "返回行数", QueryTemplateParamType.NUMBER,
                                    "10", "正整数，取值范围 1~1000", 1L, 1000L))),
            new QueryTemplate(
                    "refund_by_category",
                    "品类退款率",
                    "DWD 明细层按事件时间区间统计品类订单数、退款数与退款率",
                    "sql/adhoc/06_refund_by_category.sql",
                    "sql/templates/06_refund_by_category.sql",
                    List.of(
                            new QueryTemplateParam("from", "起始业务日", QueryTemplateParamType.DATE,
                                    "2026-12-01", "事件时间下界（含）"),
                            new QueryTemplateParam("to", "结束业务日", QueryTemplateParamType.DATE,
                                    "2026-12-07", "事件时间上界（含当日）"))),
            new QueryTemplate(
                    "channel_mix",
                    "商户渠道结构",
                    "DWD 明细层按事件时间区间与商户统计各渠道订单与金额",
                    "sql/adhoc/07_channel_mix.sql",
                    "sql/templates/07_channel_mix.sql",
                    List.of(
                            new QueryTemplateParam("from", "起始业务日", QueryTemplateParamType.DATE,
                                    "2026-12-01", "事件时间下界（含）"),
                            new QueryTemplateParam("to", "结束业务日", QueryTemplateParamType.DATE,
                                    "2026-12-07", "事件时间上界（含当日）"),
                            new QueryTemplateParam("merchant_id", "商户 ID", QueryTemplateParamType.STRING,
                                    "M001", "按商户精确过滤，值按字符串字面量安全转义"))));

    private static final Map<String, QueryTemplate> BY_ID;

    static {
        Map<String, QueryTemplate> byId = new LinkedHashMap<>();
        for (QueryTemplate template : TEMPLATES) {
            byId.put(template.id(), template);
        }
        BY_ID = Map.copyOf(byId);
    }

    private QueryTemplateCatalog() {
    }

    public static List<QueryTemplate> all() {
        return TEMPLATES;
    }

    /** 按 ID 查模板；未知 ID 返回 null（由调用方转成 400） */
    public static QueryTemplate get(String id) {
        return id == null ? null : BY_ID.get(id);
    }
}
