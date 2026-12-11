package com.demo.lake.common.quality;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlTemplate;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 质量检查的日常渲染保持原样，回填渲染的 observed 与 detail 必须同范围。
 *
 * <p>「日常不能变」靠 {@code golden/quality/*.sql} 全文比对守住：子串断言只能证明
 * 某段谓词还在，模板里别的改动（多一个 WHERE、少一个 LIMIT）它看不见。
 * 有意改模板时用 {@code GOLDEN_UPDATE=1} 重跑本类重新生成。</p>
 */
class QualitySqlTest {

    private static final String GOLDEN_DIR = "src/test/resources/golden/quality";

    private static PlatformConfig config() {
        return PlatformConfig.load();
    }

    private static LogicalDateRange range() {
        return LogicalDateRange.parse("2026-12-01");
    }

    @Test
    void dailyRenderingKeepsOriginalPredicates() {
        assertTrue(QualitySql.render(QualityChecks.SILVER_NOT_NULL, config()).contains(
                "WHERE order_id IS NULL OR user_id IS NULL OR amount IS NULL OR event_time IS NULL"));
        assertTrue(QualitySql.render(QualityChecks.SILVER_AMOUNT_RANGE, config()).contains(
                "WHERE amount < 0 OR amount > 1000000"));
        assertTrue(QualitySql.render(QualityChecks.GOLD_REFUND_RATE, config()).contains(
                "WHERE gmv > 0 AND refund_amount / gmv > 1"));
        assertTrue(QualitySql.render(QualityChecks.GOLD_NET_REVENUE, config()).contains(
                "WHERE abs(net_revenue - (gmv - refund_amount)) > 0.01"));
        for (QualityCheck check : QualityChecks.ALL) {
            assertFalse(SqlTemplate.hasUnresolved(QualitySql.render(check, config())), check.name());
        }
    }

    @Test
    void backfillSilverChecksUseEventTimeForBothObservedAndDetail() {
        String notNull = QualitySql.render(QualityChecks.SILVER_NOT_NULL, config(), range());
        assertEquals(2, countOf(notNull, "event_time >= TIMESTAMP '2026-12-01 00:00:00'"),
                "observed 与 detail 都要带日期范围");
        assertTrue(notNull.contains("event_time < TIMESTAMP '2026-12-02 00:00:00'"));

        String amount = QualitySql.render(QualityChecks.SILVER_AMOUNT_RANGE, config(), range());
        assertEquals(2, countOf(amount, "event_time >= TIMESTAMP '2026-12-01 00:00:00'"));
        assertNotEquals(QualitySql.render(QualityChecks.SILVER_AMOUNT_RANGE, config()), amount);

        String bronze = QualitySql.render(QualityChecks.BRONZE_DUPLICATE_RATE, config(), range());
        assertTrue(bronze.contains("WHERE event_time >= TIMESTAMP '2026-12-01 00:00:00'"), bronze);
    }

    @Test
    void silverUniqueUsesHalfJoinNotDtFilter() {
        String sql = QualitySql.render(QualityChecks.SILVER_UNIQUE, config(), range());
        assertEquals(2, countOf(sql, "WHERE order_id IN (SELECT order_id FROM "),
                "observed 与 detail 都要用同一个半连接范围");
        assertTrue(sql.contains("event_time >= TIMESTAMP '2026-12-01 00:00:00'"), sql);
        assertFalse(sql.contains("WHERE dt = DATE"), "按 dt 过滤会漏掉跨日重复");
    }

    @Test
    void goldChecksUseDtAndScopeDetail() {
        String refund = QualitySql.render(QualityChecks.GOLD_REFUND_RATE, config(), range());
        assertTrue(refund.contains("FROM lake.default.gold_daily_revenue WHERE dt = DATE '2026-12-01'")
                        || refund.contains("WHERE dt = DATE '2026-12-01'"),
                refund);
        assertTrue(refund.contains("WHERE dt = DATE '2026-12-01' AND gmv > 0 AND refund_amount / gmv > 1"),
                "detail 必须只列范围内的证据: " + refund);

        String net = QualitySql.render(QualityChecks.GOLD_NET_REVENUE, config(), range());
        assertTrue(net.contains("WHERE dt = DATE '2026-12-01' AND abs(net_revenue"), net);
    }

    @Test
    void goldRowCountIsUnchangedAndSkippedByJob() {
        String daily = QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config());
        assertEquals(daily, QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config(), range()),
                "回填时由作业层跳过，模板本身不变");
    }

    @Test
    void allRenderingsHaveNoUnresolvedPlaceholders() {
        for (QualityCheck check : QualityChecks.ALL) {
            assertFalse(SqlTemplate.hasUnresolved(QualitySql.render(check, config())), check.name());
            String scoped = QualitySql.render(check, config(), range());
            assertFalse(SqlTemplate.hasUnresolved(scoped), check.name() + " 范围渲染残留占位符");
            if (!QualityChecks.GOLD_ROW_COUNT.equals(check)) {
                assertNotEquals(QualitySql.render(check, config()), scoped,
                        check.name() + " 范围渲染不应与日常一致");
            }
        }
    }

    @Test
    void dailyRenderingMatchesGolden() throws IOException {
        PlatformConfig config = config();
        for (QualityCheck check : QualityChecks.ALL) {
            String actual = withPlaceholders(QualitySql.render(check, config), config);
            Path golden = Paths.get(GOLDEN_DIR).resolve(check.name() + ".sql");
            if (updateGolden()) {
                Files.createDirectories(golden.getParent());
                Files.writeString(golden, actual + "\n", StandardCharsets.UTF_8);
                continue;
            }
            assertEquals(readGolden(check.name()).stripTrailing(), actual,
                    check.name() + " 的日常渲染变了；确认是有意改动后 GOLDEN_UPDATE=1 重跑本类");
        }
    }

    /** 表名换成占位符再比对：golden 不能把本机配置里的 catalog/schema 固化进去。 */
    private static String withPlaceholders(String sql, PlatformConfig config) {
        return sql
                .replace(TableRef.of(config, LakeTables.SILVER_ORDERS).fqn(), "${silver_table}")
                .replace(TableRef.of(config, LakeTables.BRONZE_ORDERS).fqn(), "${bronze_table}")
                .replace(TableRef.of(config, LakeTables.GOLD_DAILY_REVENUE).fqn(), "${gold_table}");
    }

    private static String readGolden(String check) throws IOException {
        String resource = "golden/quality/" + check + ".sql";
        try (InputStream in = QualitySqlTest.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("缺少 golden 样本: " + resource
                        + "（GOLDEN_UPDATE=1 重跑本类生成）");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static boolean updateGolden() {
        return Boolean.getBoolean("golden.update") || "1".equals(System.getenv("GOLDEN_UPDATE"));
    }

    private static int countOf(
            String text,
            String part) {
        int count = 0;
        int index = text.indexOf(part);
        while (index >= 0) {
            count++;
            index = text.indexOf(part, index + part.length());
        }
        return count;
    }
}
