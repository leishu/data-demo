package com.demo.lake.common.catalog;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlResources;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** silver MERGE / gold 覆盖的日常、回填、全量三种渲染：窗口、分区方式与列清单都必须被断言锁住。 */
class TransformSqlTest {

    private static PlatformConfig config() {
        return PlatformConfig.load();
    }

    @Test
    void dailyRenderingKeepsLegacySql() {
        String sql = TransformSql.mergeBronzeIntoSilver(config(), 7);
        // 最近 7 个 UTC 自然日（含今天）：[today-6, today]，与 TransformJob 的记账窗口逐日对齐
        assertTrue(sql.contains("WHERE event_time >= CURRENT_DATE() - INTERVAL 6 DAYS "
                + "AND event_time < CURRENT_DATE() + INTERVAL 1 DAY"), sql);
        assertTrue(sql.contains("WHEN MATCHED AND s.event_time > t.event_time OR "
                + "(s.event_time = t.event_time AND NOT (t.user_id <=> s.user_id"), sql);
        assertTrue(sql.contains("AND t.amount <=> s.amount AND t.currency <=> s.currency "
                + "AND t.status <=> s.status)) THEN UPDATE SET"), sql);
        assertFalse(sql.contains("t.dt ="), "日常渲染不能带回填的 target 守卫");
        assertFalse(sql.contains("TIMESTAMP '"), "日常渲染不能带字面量时间戳");
        assertFalse(SqlTemplate.hasUnresolved(sql), sql);
        assertThrows(IllegalArgumentException.class, () -> TransformSql.mergeBronzeIntoSilver(config(), 0));
    }

    @Test
    void backfillRenderingUsesHalfOpenIntervalAndTargetGuard() {
        LogicalDateRange range = LogicalDateRange.parse("2026-12-01");
        String sql = TransformSql.mergeBronzeIntoSilver(config(), range);

        assertTrue(sql.contains("event_time >= TIMESTAMP '2026-12-01 00:00:00'"), sql);
        assertTrue(sql.contains("event_time < TIMESTAMP '2026-12-02 00:00:00'"), sql);
        assertTrue(sql.contains("WHEN MATCHED AND t.dt = DATE '2026-12-01' "
                + "AND (s.event_time > t.event_time OR (s.event_time = t.event_time"), sql);
        assertFalse(sql.contains("CURRENT_DATE"), "回填渲染不能回退到滚动窗口");
        assertFalse(SqlTemplate.hasUnresolved(sql), sql);
        assertNotEquals(TransformSql.mergeBronzeIntoSilver(config(), 7), sql);
    }

    @Test
    void templateKeepsLineageCommentsAndExplicitColumnList() {
        Map<String, String> vars = Map.of(
                "event_time_filter", "event_time >= CURRENT_DATE() - INTERVAL 7 DAYS",
                "matched_condition", "s.event_time > t.event_time",
                "bronze_table", "lake.bronze",
                "silver_table", "lake.silver");
        String template = SqlTemplate.renderResource(SqlResources.TRANSFORM_MERGE, vars);
        assertTrue(template.contains("@lineage table: bronze_orders -> silver_orders"));
        assertTrue(template.contains("@lineage column: bronze_orders.event_time -> silver_orders.dt"));
        assertTrue(template.contains("WHEN NOT MATCHED THEN INSERT ("));
        String executable = SqlScript.stripComments(template);
        assertFalse(executable.contains("UPDATE SET *"));
        assertFalse(executable.contains("INSERT *"));
    }

    @Test
    void invalidDateAndRangeAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> LogicalDateRange.parse("2026/12/01"));
        assertThrows(IllegalArgumentException.class, () -> LogicalDateRange.parse(""));
        assertThrows(IllegalArgumentException.class, () -> LogicalDateRange.parse(null));
        assertThrows(IllegalArgumentException.class,
                () -> LogicalDateRange.parse(LocalDate.now(ZoneOffset.UTC).plusDays(1).toString()));
        assertThrows(IllegalArgumentException.class, () -> LogicalDateRange.ofDay(null));
        assertThrows(IllegalArgumentException.class,
                () -> new LogicalDateRange(LocalDate.parse("2026-12-02"), LocalDate.parse("2026-12-02")));
        assertThrows(IllegalArgumentException.class,
                () -> new LogicalDateRange(LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-03")),
                "当前 SQL 渲染只支持单日，多日区间必须显式拒绝");

        LogicalDateRange range = LogicalDateRange.ofDay(LocalDate.parse("2026-12-01"));
        assertEquals("DATE '2026-12-01'", range.startDateLiteral());
        assertEquals("event_time >= TIMESTAMP '2026-12-01 00:00:00' "
                + "AND event_time < TIMESTAMP '2026-12-02 00:00:00'", range.eventTimeFilter("event_time"));
    }

    @Test
    void goldBackfillUsesStaticPartitionAndDailyKeepsDynamicOverwrite() {
        PlatformConfig config = config();
        String daily = TransformSql.rebuildGold(config, 7);
        assertTrue(daily.contains("event_time >= CURRENT_DATE() - INTERVAL 6 DAYS "
                + "AND event_time < CURRENT_DATE() + INTERVAL 1 DAY AND status <> 'CANCELLED'"), daily);
        assertFalse(daily.contains("PARTITION ("), "日常不应该写死分区");
        assertTrue(daily.contains("  dt, merchant_id, category, channel, order_cnt"), daily);
        assertFalse(daily.contains("TIMESTAMP '"), "日常不能带回填谓词");

        // 全量入口只给一次性重建与夹具用：它没有窗口，会把所有 dt 的 updated_at 刷成同一时刻
        String full = TransformSql.rebuildGold(config);
        assertTrue(full.contains("WHERE status <> 'CANCELLED'"), full);
        assertFalse(full.contains("CURRENT_DATE()"), "全量重建不带窗口，否则名不副实");
        assertThrows(IllegalArgumentException.class, () -> TransformSql.rebuildGold(config, 0));

        String backfill = TransformSql.rebuildGold(config, LogicalDateRange.parse("2026-12-01"));
        assertTrue(backfill.contains("PARTITION (dt = DATE '2026-12-01')"), backfill);
        assertTrue(backfill.contains("WHERE event_time >= TIMESTAMP '2026-12-01 00:00:00' AND "
                + "event_time < TIMESTAMP '2026-12-02 00:00:00' AND status <> 'CANCELLED'"), backfill);
        assertFalse(backfill.contains("WHERE dt ="), "静态覆盖已经约束目标分区，过滤条件不用再写 dt");
        assertFalse(backfill.contains("\nSELECT dt,"), "静态覆盖时外层 SELECT 不能带分区列（子查询内可取 dt 用于分组）");
        assertFalse(backfill.contains("  dt, merchant_id"), "列清单不能包含分区列");
        assertFalse(SqlTemplate.hasUnresolved(backfill), backfill);

        String delete = TransformSql.deleteGoldDay(config, LogicalDateRange.parse("2026-12-01"));
        assertTrue(delete.contains("DELETE FROM ") && delete.contains("WHERE dt = DATE '2026-12-01'"), delete);
        assertEquals(1, SqlScript.split(delete).size(), "空日 DELETE 必须是独立模板的单条语句");
    }

    @Test
    void renderedSqlIsSingleStatement() {
        PlatformConfig config = config();
        LogicalDateRange range = LogicalDateRange.parse("2026-12-01");
        assertEquals(1, SqlScript.split(TransformSql.mergeBronzeIntoSilver(config, 7)).size());
        assertEquals(1, SqlScript.split(TransformSql.mergeBronzeIntoSilver(config, range)).size());
        assertEquals(1, SqlScript.split(TransformSql.rebuildGold(config)).size());
        assertEquals(1, SqlScript.split(TransformSql.rebuildGold(config, range)).size());
    }
}
