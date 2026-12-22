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
                "WHERE (order_id IS NULL OR user_id IS NULL OR amount IS NULL OR event_time IS NULL)"));
        assertTrue(QualitySql.render(QualityChecks.SILVER_AMOUNT_RANGE, config()).contains(
                "WHERE (amount < 0 OR amount > 1000000)"));
        // detail 的证据谓词与判定阈值同源（${threshold}），不再写死数字
        assertTrue(QualitySql.render(QualityChecks.GOLD_REFUND_RATE, config()).contains(
                "WHERE (gmv > 0 AND refund_amount / gmv > 1.0)"));
        assertTrue(QualitySql.render(QualityChecks.GOLD_NET_REVENUE, config()).contains(
                "WHERE (abs(net_revenue - (gmv - refund_amount)) > 0.01)"));
        for (QualityCheck check : QualityChecks.ALL) {
            assertFalse(SqlTemplate.hasUnresolved(QualitySql.render(check, config())), check.name());
        }
    }

    /** 阈值单一事实源：改注册表阈值后，detail 的证据谓词跟着变（不能还按旧阈值取证据） */
    @Test
    void detailPredicatesFollowRegistryThreshold() {
        for (QualityCheck base : java.util.List.of(QualityChecks.GOLD_REFUND_RATE, QualityChecks.GOLD_NET_REVENUE)) {
            QualityCheck raised = new QualityCheck(base.name(), base.label(), base.severity(), base.scope(),
                    base.source(), base.resource(), base.table(), 0.5, base.lookbackDays());
            String sql = QualitySql.render(raised, config());
            assertTrue(sql.contains("> 0.5)"), base.name() + " 的 detail 谓词应使用注册表阈值 0.5: " + sql);
            assertFalse(sql.contains("> 1.0)"), base.name() + " 的 detail 不应残留旧阈值: " + sql);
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
        assertTrue(refund.contains("WHERE dt = DATE '2026-12-01' AND (gmv > 0 AND refund_amount / gmv > 1.0)"),
                "detail 必须只列范围内的证据: " + refund);

        String net = QualitySql.render(QualityChecks.GOLD_NET_REVENUE, config(), range());
        assertTrue(net.contains("WHERE dt = DATE '2026-12-01' AND (abs(net_revenue"), net);
    }

    @Test
    void goldRowCountIsUnchangedAndSkippedByJob() {
        String daily = QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config());
        assertEquals(daily, QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config(), range()),
                "回填时由作业层跳过，模板本身不变");
    }

    @Test
    void reconcileChecksAlignPredicatesWithGoldScope() {
        String bronzeSilver = QualitySql.render(QualityChecks.SILVER_BRONZE_RECONCILE, config(), range());
        assertEquals(4, countOf(bronzeSilver, "event_time >= TIMESTAMP '2026-12-01 00:00:00'"),
                "bronze/silver 两侧与双向缺失键集都要带同一个范围谓词");
        assertTrue(bronzeSilver.contains("count(DISTINCT order_id)"),
                "bronze 侧必须去重，不能拿原始行数把合法重投误报成少数据");
        assertTrue(bronzeSilver.contains("1.2 AS threshold"), bronzeSilver);
        assertTrue(bronzeSilver.contains("SELECT DISTINCT order_id FROM "),
                "silver 缺失键集也要去重，否则重复单会把一个缺失键数多次");
        assertTrue(bronzeSilver.contains("bronze_only_ids=["), "detail 要带缺失订单号样例: " + bronzeSilver);
        assertTrue(bronzeSilver.contains("silver_only_ids=["), bronzeSilver);
        assertTrue(bronzeSilver.contains("least(greatest("),
                "observed 用 max(..., 1) 托底再 least 封顶（设计公式）: " + bronzeSilver);

        String silverGold = QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, config(), range());
        assertTrue(silverGold.contains("WHERE status <> 'CANCELLED' AND dt = DATE '2026-12-01'"),
                "silver 侧必须与 gold 的装载口径逐字对齐: " + silverGold);
        assertTrue(silverGold.contains("gold_daily_revenue WHERE dt = DATE '2026-12-01'"),
                "gold 侧按 dt 收窄: " + silverGold);
        assertTrue(silverGold.contains("concat('dt=', '2026-12-01'"),
                "detail 要带被检查的 dt: " + silverGold);
        assertFalse(QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, config())
                .contains("BETWEEN"), "单日窗口不能出现 BETWEEN");
        // observed = abs(silver − gold) / gold，两侧都有数据时不封顶；只有 gold=0 才用哨兵
        assertTrue(silverGold.contains("ELSE abs(CAST(s.amount_sum AS DOUBLE) - CAST(g.gmv_sum AS DOUBLE))"),
                "两侧都有数据时不能封顶，否则偏差 50% 会被压成 0.1: " + silverGold);
        assertTrue(silverGold.contains("WHEN g.gmv_sum = 0 THEN 0.001 * 100"), silverGold);
        assertFalse(silverGold.contains("least(abs("), silverGold);
        assertTrue(QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, config())
                .contains("WHERE status <> 'CANCELLED'"), "日常口径也要排除 CANCELLED");
    }

    /**
     * lookbackDays 必须真的参与 SQL 生成：同一检查项把窗口改成 1 就应退化成单日 dt 过滤，
     * 而不是靠检查名特例（QualitySql 不认识具体检查项）。
     */
    @Test
    void rangeClauseIsDerivedFromScopeLookbackAndSource() {
        QualityCheck twoDay = QualityChecks.GOLD_SHARE_ANOMALY;
        assertEquals(2, twoDay.lookbackDays());
        assertTrue(QualitySql.render(twoDay, config(), range())
                .contains("WHERE dt BETWEEN DATE '2026-11-30' AND DATE '2026-12-01'"));

        QualityCheck oneDay = new QualityCheck(twoDay.name(), twoDay.label(), twoDay.severity(),
                twoDay.scope(), twoDay.source(), twoDay.resource(), twoDay.table(),
                twoDay.threshold(), 1);
        String single = QualitySql.render(oneDay, config(), range());
        assertTrue(single.contains("WHERE dt = DATE '2026-12-01'")
                        || single.contains("${gold_table} WHERE dt = DATE '2026-12-01'"),
                "把 lookbackDays 改成 1 后应只过滤单日: " + single);
        assertFalse(single.contains("BETWEEN"), single);

        // silver/bronze 源的 lookbackDays=2 → event_time 两日半开区间
        QualityCheck silverTwoDay = new QualityCheck(twoDay.name(), twoDay.label(), twoDay.severity(),
                QualityScope.DAY, "silver", twoDay.resource(), twoDay.table(), twoDay.threshold(), 2);
        String silverWindow = QualitySql.render(silverTwoDay, config(), range());
        assertTrue(silverWindow.contains("event_time >= TIMESTAMP '2026-11-30 00:00:00'"), silverWindow);
        assertTrue(silverWindow.contains("event_time < TIMESTAMP '2026-12-02 00:00:00'"), silverWindow);

        // FULL_TABLE 项不吃单日范围
        assertEquals(QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config()),
                QualitySql.render(QualityChecks.GOLD_ROW_COUNT, config(), range()));
    }

    @Test
    void shareAnomalyUsesTwoDayWindow() {
        String sql = QualitySql.render(QualityChecks.GOLD_SHARE_ANOMALY, config(), range());
        assertTrue(sql.contains("WHERE dt BETWEEN DATE '2026-11-30' AND DATE '2026-12-01'"), sql);
        assertTrue(sql.contains("nullif(prev_share, 0.0)"), "前日占比为 0 时不能除零: " + sql);
        assertTrue(sql.contains("lag(share) OVER (PARTITION BY merchant_id ORDER BY dt)"),
                "前日占比用窗口函数取，避免自连接分区键 dt 触发 DPP runtime filter 噪音告警: " + sql);
        assertFalse(sql.contains("JOIN"), "模板不应再对 gold 做连接，单次扫描窗口即可: " + sql);
    }

    @Test
    void domainChecksUseContractWhitelists() {
        String status = QualitySql.render(QualityChecks.SILVER_STATUS_DOMAIN, config(), range());
        assertTrue(status.contains("status NOT IN ('PAID', 'REFUNDED', 'CANCELLED')"), status);
        assertTrue(status.contains("event_time >= TIMESTAMP '2026-12-01 00:00:00'"), status);

        String lookup = QualitySql.render(QualityChecks.SILVER_LOOKUP_DOMAIN, config(), range());
        assertTrue(lookup.contains("'3C', 'FASHION', 'GROCERY', 'HOME', 'BEAUTY'"), lookup);
        assertTrue(lookup.contains("currency NOT IN ('CNY')"), lookup);
    }

    @Test
    void allRenderingsHaveNoUnresolvedPlaceholders() {
        for (QualityCheck check : QualityChecks.ALL) {
            assertFalse(SqlTemplate.hasUnresolved(QualitySql.render(check, config())), check.name());
            String scoped = QualitySql.render(check, config(), range());
            assertFalse(SqlTemplate.hasUnresolved(scoped), check.name() + " 范围渲染残留占位符");
            if (check.scope() != QualityScope.FULL_TABLE) {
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
