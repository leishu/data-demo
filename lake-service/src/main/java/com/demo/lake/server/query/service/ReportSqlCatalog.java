package com.demo.lake.server.query.service;

import lombok.experimental.UtilityClass;

/**
 * 经营报表的全部 SQL 集中在这里（业务 3 条、元数据 M1/M2、下拉 distinct）。
 *
 * <p>所有 FROM 只能是 {@code iceberg.lake.gold_daily_revenue}，值一律走 JDBC {@code ?} 绑定；
 * 可选筛选子句由固定白名单列名拼装，不接收前端传来的 SQL 片段。</p>
 */
@UtilityClass
public final class ReportSqlCatalog {

    private static final String FILTER_MARKER = "/* FILTER_CLAUSE */";
    private static final String KEYWORD_MARKER = "/* KEYWORD_CLAUSE */";

    public static final String M1 = """
            SELECT MAX(dt) AS latest_dt
            FROM iceberg.lake.gold_daily_revenue
            """;

    public static final String M2 = """
            SELECT MAX(updated_at) AS data_updated_at
            FROM iceberg.lake.gold_daily_revenue
            WHERE dt = ?
            """;

    public static final String Q1 = """
            WITH base AS (
              SELECT gmv, net_revenue, order_cnt, buyer_cnt, refund_amount, dt,
                     CASE WHEN merchant_id IS NOT NULL AND merchant_id <> '' THEN gmv END AS merchant_gmv,
                     CASE WHEN category IS NOT NULL AND category <> '' THEN gmv END AS category_gmv
              FROM iceberg.lake.gold_daily_revenue
              WHERE dt BETWEEN ? AND ?
                /* FILTER_CLAUSE */
            ),
            labeled AS (
              SELECT base.*, CASE WHEN dt >= ? THEN 1 ELSE 0 END AS is_cur
              FROM base
            )
            SELECT
              SUM(CASE WHEN is_cur = 1 THEN gmv END) AS cur_gmv,
              SUM(CASE WHEN is_cur = 1 THEN net_revenue END) AS cur_net_revenue,
              SUM(CASE WHEN is_cur = 1 THEN order_cnt END) AS cur_order_cnt,
              SUM(CASE WHEN is_cur = 1 THEN buyer_cnt END) AS cur_buyer_visits,
              SUM(CASE WHEN is_cur = 1 THEN refund_amount END) AS cur_refund_amount,
              SUM(CASE WHEN is_cur = 1 THEN merchant_gmv END) AS cur_merchant_gmv,
              SUM(CASE WHEN is_cur = 1 THEN category_gmv END) AS cur_category_gmv,
              SUM(CASE WHEN is_cur = 0 THEN gmv END) AS prev_gmv,
              SUM(CASE WHEN is_cur = 0 THEN net_revenue END) AS prev_net_revenue,
              SUM(CASE WHEN is_cur = 0 THEN order_cnt END) AS prev_order_cnt,
              SUM(CASE WHEN is_cur = 0 THEN refund_amount END) AS prev_refund_amount
            FROM labeled
            """;

    public static final String Q2 = """
            SELECT dt,
                   SUM(gmv) AS gmv,
                   SUM(net_revenue) AS net_revenue,
                   SUM(order_cnt) AS order_cnt,
                   SUM(buyer_cnt) AS buyer_visits,
                   SUM(refund_amount) AS refund_amount
            FROM iceberg.lake.gold_daily_revenue
            WHERE dt BETWEEN ? AND ?
              /* FILTER_CLAUSE */
            GROUP BY dt
            ORDER BY dt ASC
            """;

    public static final String Q3 = """
            WITH filtered AS (
              SELECT merchant_id, category, gmv
              FROM iceberg.lake.gold_daily_revenue
              WHERE dt BETWEEN ? AND ?
                /* FILTER_CLAUSE */
            )
            SELECT kind, group_key, gmv FROM (
              SELECT 'merchant' AS kind, merchant_id AS group_key, SUM(gmv) AS gmv
              FROM filtered
              WHERE merchant_id IS NOT NULL AND merchant_id <> ''
              GROUP BY merchant_id
              ORDER BY gmv DESC, merchant_id ASC
              LIMIT 5
            ) m
            UNION ALL
            SELECT kind, group_key, gmv FROM (
              SELECT 'category' AS kind, category AS group_key, SUM(gmv) AS gmv
              FROM filtered
              WHERE category IS NOT NULL AND category <> ''
              GROUP BY category
              ORDER BY gmv DESC, category ASC
              LIMIT 11
            ) c
            ORDER BY kind ASC, gmv DESC, group_key ASC
            """;

    public static final String MERCHANTS = """
            SELECT DISTINCT merchant_id AS merchant_id
            FROM iceberg.lake.gold_daily_revenue
            WHERE dt BETWEEN ? AND ?
              AND merchant_id IS NOT NULL AND merchant_id <> ''
              /* KEYWORD_CLAUSE */
            ORDER BY merchant_id ASC
            """;

    public static final String CATEGORIES = """
            SELECT DISTINCT category AS category
            FROM iceberg.lake.gold_daily_revenue
            WHERE dt BETWEEN ? AND ?
              AND category IS NOT NULL AND category <> ''
              /* KEYWORD_CLAUSE */
            ORDER BY category ASC
            """;

    public static String q1Sql(boolean hasMerchant, boolean hasCategory) {
        return Q1.replace(FILTER_MARKER, filterClause(hasMerchant, hasCategory));
    }

    public static String q2Sql(boolean hasMerchant, boolean hasCategory) {
        return Q2.replace(FILTER_MARKER, filterClause(hasMerchant, hasCategory));
    }

    public static String q3Sql(boolean hasMerchant, boolean hasCategory) {
        return Q3.replace(FILTER_MARKER, filterClause(hasMerchant, hasCategory));
    }

    public static String merchantsSql(
            boolean hasKeyword,
            int fetchLimit,
            int offset) {
        String keyword = hasKeyword
                ? "AND merchant_id LIKE ? ESCAPE '\\'"
                : "";
        // Trino 476 要求 OFFSET 带 ROWS 且写在分页截断之前（LIMIT n OFFSET m 会报语法错）；
        // 用标准 OFFSET ... FETCH NEXT ... ROWS ONLY，Trino 476 与 H2（单测）两端都接受
        return MERCHANTS.replace(KEYWORD_MARKER, keyword)
                + "OFFSET " + offset + " ROWS\nFETCH NEXT " + fetchLimit + " ROWS ONLY";
    }

    public static String categoriesSql(
            boolean hasKeyword,
            int fetchLimit,
            int offset) {
        String keyword = hasKeyword
                ? "AND category LIKE ? ESCAPE '\\'"
                : "";
        return CATEGORIES.replace(KEYWORD_MARKER, keyword)
                + "OFFSET " + offset + " ROWS\nFETCH NEXT " + fetchLimit + " ROWS ONLY";
    }

    public static String sqlText(
            String q1Sql,
            String q2Sql,
            String q3Sql) {
        return "-- [Q1]\n" + q1Sql.stripTrailing()
                + "\n-- [Q2]\n" + q2Sql.stripTrailing()
                + "\n-- [Q3]\n" + q3Sql.stripTrailing();
    }

    private static String filterClause(boolean hasMerchant, boolean hasCategory) {
        StringBuilder clause = new StringBuilder();
        if (hasMerchant) {
            clause.append("AND merchant_id = ?");
        }
        if (hasCategory) {
            if (!clause.isEmpty()) {
                clause.append("\n    ");
            }
            clause.append("AND category = ?");
        }
        return clause.toString();
    }
}
