package com.demo.lake.common.semantic;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 语义层渲染：口径一致、方言有别、白名单挡住越权与注入 */
class SemanticSqlRendererTest {

    private static final String TABLE = "iceberg.lake.gold_daily_revenue";
    private static final MetricDefinition GMV = SemanticCatalog.get("gmv");

    @Test
    void trino方言渲染维度与过滤() {
        String sql = SemanticSqlRenderer.render(GMV, TABLE, List.of("dt", "merchant_id"),
                List.of(new SemanticFilter("dt", "gte", "2026-11-01"),
                        new SemanticFilter("merchant_id", "eq", "M'1")),
                100, SemanticSqlRenderer.Dialect.TRINO);

        assertTrue(sql.contains("\"dt\", \"merchant_id\", SUM(gmv) AS \"gmv\""));
        assertTrue(sql.contains("FROM " + TABLE));
        assertTrue(sql.contains("\"dt\" >= DATE '2026-11-01'"));
        assertTrue(sql.contains("\"merchant_id\" = 'M''1'"));
        assertTrue(sql.contains("GROUP BY \"dt\", \"merchant_id\""));
        assertTrue(sql.endsWith("LIMIT 100"));
    }

    @Test
    void spark方言只改标识符引号() {
        String spark = SemanticSqlRenderer.render(GMV, TABLE, List.of("dt"), List.of(), 50,
                SemanticSqlRenderer.Dialect.SPARK);
        String trino = SemanticSqlRenderer.render(GMV, TABLE, List.of("dt"), List.of(), 50,
                SemanticSqlRenderer.Dialect.TRINO);

        assertTrue(spark.contains("`dt`"));
        assertTrue(spark.contains("SUM(gmv) AS `gmv`"));
        assertTrue(trino.contains("\"dt\""));
        assertTrue(spark.replace("`", "\"").equals(trino));
    }

    @Test
    void 非白名单维度过滤操作与表名都被拒绝() {
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of("secret_column"), List.of(), 10, SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of(), List.of(new SemanticFilter("gmv", "gt", "100")), 10,
                SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of(), List.of(new SemanticFilter("dt", "like", "2026%")), 10,
                SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, "iceberg.lake.t;drop", List.of(), List.of(), 10, SemanticSqlRenderer.Dialect.TRINO));
    }

    @Test
    void 渠道维度可分组可过滤() {
        String sql = SemanticSqlRenderer.render(GMV, TABLE, List.of("channel"),
                List.of(new SemanticFilter("channel", "eq", "APP")), 10,
                SemanticSqlRenderer.Dialect.TRINO);

        assertTrue(sql.contains("SELECT \"channel\", SUM(gmv) AS \"gmv\""));
        assertTrue(sql.contains("\"channel\" = 'APP'"));
        assertTrue(sql.contains("GROUP BY \"channel\" ORDER BY \"channel\" DESC"));
    }

    @Test
    void 批量渲染多个指标共享维度过滤且只占一条SQL() {
        String sql = SemanticSqlRenderer.renderBatch(
                List.of(SemanticCatalog.get("gmv"), SemanticCatalog.get("orders")),
                TABLE, List.of("dt"), List.of(new SemanticFilter("dt", "gte", "2026-11-01")), 60,
                SemanticSqlRenderer.Dialect.TRINO);

        assertTrue(sql.contains("SELECT \"dt\", SUM(gmv) AS \"gmv\", SUM(order_cnt) AS \"orders\""), sql);
        assertTrue(sql.contains("WHERE \"dt\" >= DATE '2026-11-01'"), sql);
        assertTrue(sql.contains("GROUP BY \"dt\" ORDER BY \"dt\" DESC LIMIT 60"), sql);
    }

    @Test
    void 批量渲染拒绝空指标重复指标与越界维度() {
        MetricDefinition gmv = SemanticCatalog.get("gmv");
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.renderBatch(
                List.of(), TABLE, List.of(), List.of(), 10, SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.renderBatch(
                List.of(gmv, gmv), TABLE, List.of(), List.of(), 10, SemanticSqlRenderer.Dialect.TRINO));
        MetricDefinition narrow = new MetricDefinition("narrow", "范围窄", "只允许 dt",
                "gold_daily_revenue", "SUM(gmv)", List.of("dt"));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.renderBatch(
                List.of(gmv, narrow), TABLE, List.of("category"), List.of(), 10,
                SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.renderBatch(
                List.of(gmv, narrow), TABLE, List.of("dt"),
                List.of(new SemanticFilter("category", "eq", "3C")), 10,
                SemanticSqlRenderer.Dialect.TRINO));
    }

    @Test
    void 渲染器按传入limit输出不再自行夹到一千() {
        String sql = SemanticSqlRenderer.render(GMV, TABLE, List.of("dt"), List.of(), 1500,
                SemanticSqlRenderer.Dialect.TRINO);
        assertTrue(sql.endsWith("LIMIT 1500"), sql);
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of(), List.of(), 0, SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.renderBatch(
                List.of(GMV), TABLE, List.of(), List.of(), 0, SemanticSqlRenderer.Dialect.TRINO));
    }

    @Test
    void dt过滤拒绝非法日历日期() {
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of("dt"), List.of(new SemanticFilter("dt", "gte", "2026-13-99")), 10,
                SemanticSqlRenderer.Dialect.TRINO));
        assertThrows(IllegalArgumentException.class, () -> SemanticSqlRenderer.render(
                GMV, TABLE, List.of("dt"), List.of(new SemanticFilter("dt", "eq", "2026-02-30")), 10,
                SemanticSqlRenderer.Dialect.TRINO));
        String sql = SemanticSqlRenderer.render(GMV, TABLE, List.of("dt"),
                List.of(new SemanticFilter("dt", "gte", "2024-02-29")), 10,
                SemanticSqlRenderer.Dialect.TRINO);
        assertTrue(sql.contains("DATE '2024-02-29'"));
    }

    @Test
    void 退款率口径用nullif避免除零() {
        String sql = SemanticSqlRenderer.render(SemanticCatalog.get("refund_rate"), TABLE, List.of("dt"),
                List.of(), 10, SemanticSqlRenderer.Dialect.TRINO);
        assertTrue(sql.contains("SUM(refund_amount) / NULLIF(SUM(gmv), 0)"));
    }
}
