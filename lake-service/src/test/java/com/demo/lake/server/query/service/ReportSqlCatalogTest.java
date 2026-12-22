package com.demo.lake.server.query.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 报表 SQL 来源白名单与占位符个数守卫 */
@ResourceLock("iceberg-h2")
class ReportSqlCatalogTest {

    private static final String GOLD = "iceberg.lake.gold_daily_revenue";

    @Test
    void 所有报表SQL来源只能是gold且不含bronze或silver() {
        String[] statements = {
                ReportSqlCatalog.M1, ReportSqlCatalog.M2,
                ReportSqlCatalog.Q1, ReportSqlCatalog.Q2, ReportSqlCatalog.Q3,
                ReportSqlCatalog.MERCHANTS, ReportSqlCatalog.CATEGORIES,
                ReportSqlCatalog.q1Sql(true, true),
                ReportSqlCatalog.q2Sql(false, true),
                ReportSqlCatalog.q3Sql(true, false),
                ReportSqlCatalog.merchantsSql(true, 51, 0),
                ReportSqlCatalog.categoriesSql(false, 101, 0)
        };
        for (String sql : statements) {
            assertTrue(sql.contains(GOLD), sql);
            assertFalse(sql.contains("bronze"), sql);
            assertFalse(sql.contains("silver"), sql);
        }
    }

    @Test
    void 基础SQL的占位符个数固定() {
        assertEquals(0, count(ReportSqlCatalog.M1));
        assertEquals(1, count(ReportSqlCatalog.M2));
        assertEquals(3, count(ReportSqlCatalog.q1Sql(false, false)));
        assertEquals(5, count(ReportSqlCatalog.q1Sql(true, true)));
        assertEquals(2, count(ReportSqlCatalog.q2Sql(false, false)));
        assertEquals(4, count(ReportSqlCatalog.q2Sql(true, true)));
        assertEquals(2, count(ReportSqlCatalog.q3Sql(false, false)));
        assertEquals(4, count(ReportSqlCatalog.q3Sql(true, true)));
    }

    @Test
    void 可选筛选只改变占位与固定列名条件() {
        String q1 = ReportSqlCatalog.q1Sql(true, false);
        assertTrue(q1.contains("AND merchant_id = ?"));
        assertFalse(q1.contains("category = ?"));
        assertFalse(q1.contains("/* FILTER_CLAUSE */"));
        String merchantSql = ReportSqlCatalog.merchantsSql(true, 51, 0);
        assertTrue(merchantSql.contains("merchant_id LIKE ? ESCAPE"));
        // Trino 476 语法：OFFSET 必须带 ROWS 且位于分页截断之前；用标准 FETCH NEXT 兼容 Trino 与 H2
        assertTrue(merchantSql.contains("OFFSET 0 ROWS\nFETCH NEXT 51 ROWS ONLY"), merchantSql);
        assertFalse(merchantSql.contains("LIMIT 51 OFFSET 0"));
    }

    @Test
    void 响应拆分文本用Q1至Q3注释分隔() {
        String text = ReportSqlCatalog.sqlText("A", "B", "C");
        assertEquals("-- [Q1]\nA\n-- [Q2]\nB\n-- [Q3]\nC", text);
    }


    @Test
    void 空维度行计入KPI但排除排行与占比分母且超1000商户仍只取Top5() throws Exception {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:mem:iceberg;DB_CLOSE_DELAY=-1", "sa", "");
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE SCHEMA lake");
            stmt.execute("""
                    CREATE TABLE iceberg.lake.gold_daily_revenue (
                      dt DATE, merchant_id VARCHAR, category VARCHAR,
                      order_cnt BIGINT, buyer_cnt BIGINT,
                      gmv DECIMAL(18,2), refund_amount DECIMAL(18,2),
                      net_revenue DECIMAL(18,2), updated_at TIMESTAMP)
                    """);
            try (PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO iceberg.lake.gold_daily_revenue VALUES (?,?,?,?,?,?,?,?,?)")) {
                for (int i = 1; i <= 1005; i++) {
                    insert.setDate(1, Date.valueOf("2026-12-21"));
                    insert.setString(2, "M" + i);
                    insert.setString(3, "c" + ((i % 3) + 1));
                    insert.setLong(4, 1);
                    insert.setLong(5, 1);
                    insert.setBigDecimal(6, BigDecimal.valueOf(i));
                    insert.setBigDecimal(7, BigDecimal.ZERO);
                    insert.setBigDecimal(8, BigDecimal.valueOf(i));
                    insert.setTimestamp(9, java.sql.Timestamp.valueOf("2026-12-21 02:31:00"));
                    insert.addBatch();
                }
                insert.setDate(1, Date.valueOf("2026-12-21"));
                insert.setString(2, "");
                insert.setString(3, "c1");
                insert.setLong(4, 1);
                insert.setLong(5, 1);
                insert.setBigDecimal(6, new BigDecimal("0.50"));
                insert.setBigDecimal(7, BigDecimal.ZERO);
                insert.setBigDecimal(8, new BigDecimal("0.50"));
                insert.setTimestamp(9, java.sql.Timestamp.valueOf("2026-12-21 02:31:00"));
                insert.addBatch();

                insert.setDate(1, Date.valueOf("2026-12-21"));
                insert.setString(2, null);
                insert.setString(3, "");
                insert.setBigDecimal(6, new BigDecimal("0.40"));
                insert.setBigDecimal(7, BigDecimal.ZERO);
                insert.setBigDecimal(8, new BigDecimal("0.40"));
                insert.addBatch();

                insert.setDate(1, Date.valueOf("2026-12-21"));
                insert.setString(2, "M0");
                insert.setString(3, "");
                insert.setBigDecimal(6, new BigDecimal("0.30"));
                insert.setBigDecimal(7, BigDecimal.ZERO);
                insert.setBigDecimal(8, new BigDecimal("0.30"));
                insert.addBatch();

                insert.setDate(1, Date.valueOf("2026-12-21"));
                insert.setString(2, "M0");
                insert.setString(3, null);
                insert.setBigDecimal(6, new BigDecimal("0.20"));
                insert.setBigDecimal(7, BigDecimal.ZERO);
                insert.setBigDecimal(8, new BigDecimal("0.20"));
                insert.addBatch();

                for (int i = 1; i <= 12; i++) {
                    insert.setDate(1, Date.valueOf("2026-12-18"));
                    insert.setString(2, "D" + i);
                    insert.setString(3, "d" + i);
                    insert.setBigDecimal(6, BigDecimal.valueOf(i));
                    insert.setBigDecimal(7, BigDecimal.ZERO);
                    insert.setBigDecimal(8, BigDecimal.valueOf(i));
                    insert.addBatch();
                }
                insert.executeBatch();
            }

            PreparedStatement q1 = conn.prepareStatement(ReportSqlCatalog.q1Sql(false, false));
            q1.setDate(1, Date.valueOf("2026-12-14"));
            q1.setDate(2, Date.valueOf("2026-12-21"));
            q1.setDate(3, Date.valueOf("2026-12-21"));
            try (ResultSet rs = q1.executeQuery()) {
                rs.next();
                assertEquals(0, rs.getBigDecimal(1).compareTo(new BigDecimal("505516.40")), "KPI 总 GMV 含空维度行");
                assertEquals(0, rs.getBigDecimal(6).compareTo(new BigDecimal("505515.50")), "商户占比分母排除空商户");
                assertEquals(0, rs.getBigDecimal(7).compareTo(new BigDecimal("505515.50")), "品类占比分母排除空品类");
            }

            List<String> merchants = new ArrayList<>();
            List<String> categories = new ArrayList<>();
            PreparedStatement q3 = conn.prepareStatement(ReportSqlCatalog.q3Sql(false, false));
            q3.setDate(1, Date.valueOf("2026-12-21"));
            q3.setDate(2, Date.valueOf("2026-12-21"));
            try (ResultSet rs = q3.executeQuery()) {
                while (rs.next()) {
                    if ("merchant".equals(rs.getString(1))) {
                        merchants.add(rs.getString(2));
                    } else {
                        categories.add(rs.getString(2));
                    }
                }
            }
            assertEquals(List.of("M1005", "M1004", "M1003", "M1002", "M1001"), merchants,
                    "超过 1000 商户仍由 SQL 内 LIMIT 5 截断且排除空商户");
            assertEquals(3, categories.size(), "空/空白品类不进入品类结构");
            assertTrue(categories.containsAll(List.of("c1", "c2", "c3")));

            List<String> elevenCategories = new ArrayList<>();
            PreparedStatement q3Limited = conn.prepareStatement(ReportSqlCatalog.q3Sql(false, false));
            q3Limited.setDate(1, Date.valueOf("2026-12-18"));
            q3Limited.setDate(2, Date.valueOf("2026-12-18"));
            int merchantCount = 0;
            try (ResultSet rs = q3Limited.executeQuery()) {
                while (rs.next()) {
                    if ("category".equals(rs.getString(1))) {
                        elevenCategories.add(rs.getString(2));
                    } else {
                        merchantCount++;
                    }
                }
            }
            assertEquals(11, elevenCategories.size(), "12 个品类由 Q3 LIMIT 11 截断（第 11 行用于判其他）");
            assertEquals(5, merchantCount);
        }
    }

    private static int count(String sql) {
        int count = 0;
        for (char ch : sql.toCharArray()) {
            if (ch == '?') {
                count++;
            }
        }
        return count;
    }
}
