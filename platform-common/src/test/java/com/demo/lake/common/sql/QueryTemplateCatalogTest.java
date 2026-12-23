package com.demo.lake.common.sql;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 参数化查询模板目录与渲染器守卫：占位符白名单、类型化字面量与注入防护。 */
class QueryTemplateCatalogTest {

    private static final String CATALOG = "iceberg";
    private static final String DATABASE = "lake";

    @Test
    void 目录里的模板资源都存在且占位符全部已声明() {
        assertFalse(QueryTemplateCatalog.all().isEmpty());
        for (QueryTemplate template : QueryTemplateCatalog.all()) {
            assertNotNull(template.id());
            assertNotNull(template.name());
            assertEquals(template, QueryTemplateCatalog.get(template.id()));
            String sql = SqlScript.readResource(template.sqlResource());
            assertFalse(sql.isBlank(), template.sqlResource() + " 为空");
            Set<String> allowed = new LinkedHashSet<>(List.of(
                    QueryTemplateCatalog.BUILT_IN_CATALOG, QueryTemplateCatalog.BUILT_IN_DATABASE));
            for (QueryTemplateParam param : template.params()) {
                allowed.add(param.name());
            }
            Set<String> placeholders = QueryTemplateRenderer.placeholders(sql);
            assertFalse(placeholders.isEmpty(), template.id() + " 没有任何占位符");
            assertTrue(allowed.containsAll(placeholders),
                    template.id() + " 含未声明占位符: " + placeholders + " allowed=" + allowed);
        }
    }

    @Test
    void 每个模板都能按声明白名单渲染成只读SQL() {
        for (QueryTemplate template : QueryTemplateCatalog.all()) {
            Map<String, String> params = new java.util.LinkedHashMap<>();
            for (QueryTemplateParam param : template.params()) {
                params.put(param.name(), sampleValue(param.type()));
            }
            String sql = QueryTemplateRenderer.render(template, params, CATALOG, DATABASE);
            assertFalse(SqlTemplate.hasUnresolved(sql), template.id() + " 残留占位符");
            assertTrue(sql.contains(CATALOG + "." + DATABASE + "."), template.id() + " 未注入目录名");
            assertFalse(SqlScript.split(sql).isEmpty());
            assertTrue(SqlScript.stripComments(sql).trim().toUpperCase().startsWith("SELECT"),
                    template.id() + " 应为只读查询");
        }
    }

    @Test
    void 日期字符串与数值按类型渲染() {
        QueryTemplate template = QueryTemplateCatalog.get("channel_mix");
        String sql = QueryTemplateRenderer.render(template, Map.of(
                "from", "2026-12-01",
                "to", "2026-12-07",
                "merchant_id", "M'001"), CATALOG, DATABASE);
        assertTrue(sql.contains("DATE '2026-12-01'"));
        assertTrue(sql.contains("DATE '2026-12-07'"));
        assertTrue(sql.contains("merchant_id = 'M''001'"));
    }

    @Test
    void 缺参未知参数与非法值都拒绝() {
        QueryTemplate template = QueryTemplateCatalog.get("daily_revenue");
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(template, Map.of("from", "2026-12-01"), CATALOG, DATABASE));
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(template, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07", "extra", "1"), CATALOG, DATABASE));
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(template, Map.of(
                        "from", "2026-12-01; drop table x", "to", "2026-12-07"), CATALOG, DATABASE));
        QueryTemplate top = QueryTemplateCatalog.get("top_merchants");
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(top, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07", "limit", "10; delete from x"), CATALOG, DATABASE));
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(template, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07"), "ice berg", DATABASE));
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(template, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07"), CATALOG, "lake;drop"));
    }

    @Test
    void 数值参数按声明范围校验且字符串拒绝控制字符与超长() {
        QueryTemplate top = QueryTemplateCatalog.get("top_merchants");
        for (String invalidLimit : List.of("-1", "0", "1001", "999999999999999999", "10.5", "10;")) {
            assertThrows(IllegalArgumentException.class,
                    () -> QueryTemplateRenderer.render(top, Map.of(
                            "from", "2026-12-01", "to", "2026-12-07", "limit", invalidLimit),
                            CATALOG, DATABASE), "limit=" + invalidLimit);
        }
        String withinRange = QueryTemplateRenderer.render(top, Map.of(
                "from", "2026-12-01", "to", "2026-12-07", "limit", "1000"), CATALOG, DATABASE);
        assertTrue(withinRange.contains("LIMIT 1000"));

        QueryTemplate channel = QueryTemplateCatalog.get("channel_mix");
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(channel, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07", "merchant_id", "M001\nDROP"),
                        CATALOG, DATABASE));
        assertThrows(IllegalArgumentException.class,
                () -> QueryTemplateRenderer.render(channel, Map.of(
                        "from", "2026-12-01", "to", "2026-12-07", "merchant_id", "M".repeat(201)),
                        CATALOG, DATABASE));
    }

    @Test
    void 值里的占位符不会被二次展开() {
        QueryTemplate template = QueryTemplateCatalog.get("channel_mix");
        String sql = QueryTemplateRenderer.render(template, Map.of(
                "from", "2026-12-01",
                "to", "2026-12-07",
                "merchant_id", "${from}"), CATALOG, DATABASE);
        assertTrue(sql.contains("merchant_id = '${from}'"));
        assertEquals(1, countOccurrences(sql, "gold_daily_revenue") + countOccurrences(sql, "silver_orders"));
    }

    private static String sampleValue(QueryTemplateParamType type) {
        return switch (type) {
            case DATE -> "2026-12-01";
            case NUMBER -> "10";
            case STRING -> "M001";
        };
    }

    private static int countOccurrences(
            String text,
            String needle) {
        int count = 0;
        int index = text.indexOf(needle);
        while (index >= 0) {
            count++;
            index = text.indexOf(needle, index + needle.length());
        }
        return count;
    }
}
