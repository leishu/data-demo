package com.demo.lake.batch;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.batch.job.TransformJob;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 回填隔离的端到端数据断言：回填 D 不改 D+1，日常 transform 不回滚回填结果，空日删除 D 分区。
 *
 * <p>用独立的 catalog 与 SparkSession，避免打乱 {@link IcebergLocalRoundTripTest} 的有序状态。</p>
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IcebergBackfillIsolationTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig config;
    private static TableRef bronze;
    private static TableRef silver;
    private static TableRef gold;
    private static LocalDate day;
    private static LogicalDateRange range;
    private static String backfilledGoldDay;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_backfill_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        config = PlatformConfig.load();
        spark = SparkSessionFactory.create(config, "iceberg-backfill-isolation-test");
        LakeTables.all(config).forEach(ddl -> spark.sql(ddl));
        bronze = TableRef.of(config, LakeTables.BRONZE_ORDERS);
        silver = TableRef.of(config, LakeTables.SILVER_ORDERS);
        gold = TableRef.of(config, LakeTables.GOLD_DAILY_REVENUE);

        day = LocalDate.now(ZoneOffset.UTC).minusDays(1);
        range = LogicalDateRange.ofDay(day);
        insertBronze("O1", "U1", "M1", "3C", "10.00", day + " 10:00:00");
        insertBronze("O2", "U2", "M2", "HOME", "20.00", day + " 11:00:00");
        insertBronze("O3", "U3", "M1", "3C", "30.00", day.plusDays(1) + " 10:00:00");
        spark.sql(TransformSql.mergeBronzeIntoSilver(config, 7));
        spark.sql(TransformSql.rebuildGold(config));
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    private static void insertBronze(
            String orderId,
            String userId,
            String merchantId,
            String category,
            String amount,
            String eventTime) {
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('" + orderId + "','" + userId + "','"
                + merchantId + "','" + category + "', CAST(" + amount + " AS DECIMAL(12,2)), 'CNY', 'PAID', "
                + "TIMESTAMP '" + eventTime + "', current_timestamp(), 'f1', DATE '"
                + eventTime.substring(0, 10) + "', 'run-baseline')");
    }

    private static List<String> rows(
            String sql) {
        return spark.sql(sql).collectAsList().stream().map(Row::toString).toList();
    }

    private static String silverRows(
            String dt) {
        return rows("SELECT order_id, merchant_id, category, amount, status, event_time FROM "
                + silver.fqn() + " WHERE dt = DATE '" + dt + "' ORDER BY order_id").toString();
    }

    private static String goldRows(
            String dt) {
        return rows("SELECT dt, merchant_id, category, channel, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue "
                + "FROM " + gold.fqn() + " WHERE dt = DATE '" + dt
                + "' ORDER BY merchant_id, category, channel").toString();
    }

    /** 与 silver_to_gold.sql 相同的聚合口径（四维粒度含 channel 派生），用来独立校验回填后的 D 分区 */
    private static String expectedGoldRows(
            String dt) {
        return rows("SELECT dt, merchant_id, category, channel, COUNT(*) AS order_cnt, "
                + "COUNT(DISTINCT user_id) AS buyer_cnt, CAST(SUM(amount) AS DECIMAL(18,2)) AS gmv, "
                + "CAST(SUM(CAST(CASE WHEN is_refund THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END "
                + "AS DECIMAL(18,2))) AS DECIMAL(18,2)) AS refund_amount, "
                + "CAST(SUM(CASE WHEN is_refund THEN CAST(0 AS DECIMAL(12,2)) ELSE amount END) "
                + "AS DECIMAL(18,2)) AS net_revenue "
                + "FROM (SELECT dt, merchant_id, category, user_id, amount, is_refund, event_time, status, "
                + "CASE PMOD(HASH(user_id), 3) WHEN 0 THEN 'APP' WHEN 1 THEN 'MINI_APP' ELSE 'WEB' END AS channel "
                + "FROM " + silver.fqn() + " WHERE status <> 'CANCELLED' AND dt = DATE '" + dt + "') s "
                + "GROUP BY dt, merchant_id, category, channel ORDER BY merchant_id, category, channel").toString();
    }

    private static void runScopedTransform() {
        new TransformJob().run(spark, config,
                Args.parse(new String[]{"--job", "transform", "--logical-date", day.toString()}));
    }

    private static void runDailyTransform() {
        new TransformJob().run(spark, config, Args.parse(new String[]{"--job", "transform"}));
    }

    @Test
    @Order(1)
    void backfillOnlyRewritesLogicalDay() {
        String nextDay = day.plusDays(1).toString();
        String silverNextBefore = silverRows(nextDay);
        String goldNextBefore = goldRows(nextDay);

        // 修正 D 的 O1（同一业务日更晚的事件）+ 一条 D 的新订单
        insertBronze("O1", "U1", "M1", "3C", "100.00", day + " 15:00:00");
        insertBronze("O4", "U4", "M3", "NEW", "5.00", day + " 12:00:00");
        runScopedTransform();

        assertEquals(silverNextBefore, silverRows(nextDay), "回填不能改 D+1 的 silver 行");
        assertEquals(goldNextBefore, goldRows(nextDay), "回填不能改 D+1 的 gold 分区");
        assertEquals(expectedGoldRows(day.toString()), goldRows(day.toString()),
                "D 的 gold 分区应等于从当前 silver 重算的结果");

        backfilledGoldDay = goldRows(day.toString());
        runScopedTransform();
        assertEquals(backfilledGoldDay, goldRows(day.toString()), "同一逻辑日重跑两次必须幂等");
    }

    @Test
    @Order(2)
    void dailyTransformDoesNotRollBackBackfill() {
        runDailyTransform();
        assertEquals(backfilledGoldDay, goldRows(day.toString()),
                "日常全量重算不能把回填结果覆盖回去");
    }

    @Test
    @Order(3)
    void emptyDayRemovesGoldPartition() {
        String dt = day.toString();
        spark.sql("DELETE FROM " + bronze.fqn()
                + " WHERE CAST(event_time AS DATE) = DATE '" + dt + "'");
        spark.sql("DELETE FROM " + silver.fqn() + " WHERE dt = " + range.startDateLiteral());
        // 故意不清 gold：由作业的 DELETE 分支删掉旧分区，验证空日重算的完整路径
        runScopedTransform();

        assertEquals(0L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + dt + "'").head().getLong(0),
                "三层都为空时 gold 的 D 分区必须消失，不能留旧数据");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + day.plusDays(1) + "'").head().getLong(0),
                "空日重算不能影响 D+1");
    }

    @Test
    @Order(4)
    void dailyTransformDeletesGoldDayThatBecameEmpty() {
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        // today 仍有旧 gold 分区；把 bronze/silver 的清空模拟成「重投/纠错后当日已无有效订单」
        spark.sql("DELETE FROM " + bronze.fqn() + " WHERE CAST(event_time AS DATE) = DATE '" + today + "'");
        spark.sql("DELETE FROM " + silver.fqn() + " WHERE dt = DATE '" + today + "'");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + today + "'").head().getLong(0), "前置：旧 gold 分区应还在");

        runDailyTransform();

        assertEquals(0L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + today + "'").head().getLong(0),
                "日常 transform 必须删掉变空业务日的旧 gold 分区");
    }

    @Test
    @Order(6)
    void sameEventTimeContentCorrectionUpdatesSilverAndGold() {
        LocalDate oldDay = LocalDate.now(ZoneOffset.UTC).minusDays(20);
        // 同一 order、同一 event_time，只改金额与状态：重投后 silver 必须被纠正
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('O-OLD', 'U9', 'M9', '3C', CAST(99.00 AS DECIMAL(12,2)), 'CNY', 'REFUNDED',"
                + " TIMESTAMP '" + oldDay + " 10:00:00', current_timestamp(), 'f2', DATE '" + oldDay
                + "', 'run-correct')");

        runDailyTransform();

        Row corrected = spark.sql("SELECT amount, status, is_refund FROM " + silver.fqn()
                + " WHERE order_id = 'O-OLD'").head();
        assertEquals("99.00", corrected.getDecimal(0).toPlainString(), "同 event_time 的内容纠正必须更新 silver");
        assertEquals("REFUNDED", corrected.getString(1));
        assertTrue(corrected.getBoolean(2));
        Row goldRow = spark.sql("SELECT gmv, refund_amount, net_revenue FROM " + gold.fqn()
                + " WHERE dt = DATE '" + oldDay + "'").head();
        assertEquals("99.00", goldRow.getDecimal(0).toPlainString());
        assertEquals("99.00", goldRow.getDecimal(1).toPlainString());
        assertEquals("0.00", goldRow.getDecimal(2).toPlainString());

        java.sql.Timestamp updatedBefore = spark.sql("SELECT updated_at FROM " + silver.fqn()
                + " WHERE order_id = 'O-OLD'").head().getTimestamp(0);
        runDailyTransform();
        java.sql.Timestamp updatedAfter = spark.sql("SELECT updated_at FROM " + silver.fqn()
                + " WHERE order_id = 'O-OLD'").head().getTimestamp(0);
        assertEquals(updatedBefore, updatedAfter, "内容完全相同的重投不应刷新 silver.updated_at");
    }

    @Test
    @Order(5)
    void dailyTransformCoversOldBronzeDaysIngestedAfterLastTransform() {
        LocalDate oldDay = LocalDate.now(ZoneOffset.UTC).minusDays(20);
        long baselineMs = System.currentTimeMillis() - 1000;
        String runsTable = TableRef.of(config.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS).fqn();
        spark.sql("INSERT INTO " + runsTable
                + " (run_id, job, status, started_ms, finished_ms, run_kind)"
                + " VALUES ('run-prev-transform', 'transform', 'SUCCEEDED', "
                + (baselineMs - 500) + ", " + baselineMs + ", 'DAILY')");
        insertBronze("O-OLD", "U9", "M9", "3C", "12.00", oldDay + " 10:00:00");

        runDailyTransform();

        assertEquals(1L, spark.sql("SELECT count(*) FROM " + silver.fqn()
                + " WHERE order_id = 'O-OLD' AND dt = DATE '" + oldDay + "'").head().getLong(0),
                "窗口外但上次 transform 后入湖的 bronze 日必须被处理");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + oldDay + "'").head().getLong(0),
                "对应业务日的 gold 分区也必须产出");
    }

    @Test
    @Order(7)
    void explicitDaysStillExtendsForPreexistingBacklogOlderThanBaseline() {
        LocalDate oldDay = LocalDate.now(ZoneOffset.UTC).minusDays(30);
        // 修复上线前已积压：ingest_time 早于上次成功 transform，且 7 天窗口外从未处理
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('O-PRE', 'U8', 'M8', '3C', CAST(18.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " TIMESTAMP '" + oldDay + " 09:00:00', TIMESTAMP '" + oldDay + " 08:00:00',"
                + " 'pre', DATE '" + oldDay + "', 'run-pre')");

        new TransformJob().run(spark, config,
                Args.parse(new String[]{"--job", "transform", "--days", "7"}));

        assertEquals(1L, spark.sql("SELECT count(*) FROM " + silver.fqn()
                + " WHERE order_id = 'O-PRE' AND dt = DATE '" + oldDay + "'").head().getLong(0),
                "窗口外且 ingest_time 早于基准的积压 bronze 日也要自动补偿");
    }

    @Test
    @Order(8)
    void dailyTransformSkipsOldDayAlreadyCoveredByBackfillTransform() {
        LocalDate oldDay = LocalDate.now(ZoneOffset.UTC).minusDays(40);
        String oldDayStr = oldDay.toString();
        String runsTable = TableRef.of(config.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS).fqn();
        long baseline = System.currentTimeMillis() - 120_000L;
        spark.sql("INSERT INTO " + runsTable
                + " (run_id, job, status, started_ms, finished_ms, run_kind)"
                + " VALUES ('run-daily-before-bf', 'transform', 'SUCCEEDED', "
                + (baseline - 1000) + ", " + baseline + ", 'DAILY')");
        // ingest --backfill 旧日：入湖时间晚于上次日常 transform 基准
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('O-BF', 'U7', 'M7', '3C', CAST(21.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " TIMESTAMP '" + oldDayStr + " 10:00:00', current_timestamp(),"
                + " 'bf', DATE '" + oldDayStr + "', 'run-ingest-bf')");
        // transform --backfill 该旧日；同时落一条成功运行记录（与真实 BatchApp 记账一致）
        new TransformJob().run(spark, config,
                Args.parse(new String[]{"--job", "transform", "--logical-date", oldDayStr}));
        spark.sql("INSERT INTO " + runsTable
                + " (run_id, job, command, status, started_ms, finished_ms, logical_date, run_kind)"
                + " VALUES ('run-transform-bf', 'transform',"
                + " '--job transform --logical-date " + oldDayStr + "', 'SUCCEEDED',"
                + " " + baseline + ", " + (System.currentTimeMillis() + 60_000L)
                + ", DATE '" + oldDayStr + "', 'BACKFILL')");
        java.sql.Timestamp goldBefore = spark.sql("SELECT updated_at FROM " + gold.fqn()
                + " WHERE dt = DATE '" + oldDayStr + "'").head().getTimestamp(0);

        runDailyTransform();

        java.sql.Timestamp goldAfter = spark.sql("SELECT updated_at FROM " + gold.fqn()
                + " WHERE dt = DATE '" + oldDayStr + "'").head().getTimestamp(0);
        assertEquals(goldBefore, goldAfter,
                "已被成功回填 transform 覆盖的旧日不应再触发日常扩窗并重算历史 gold");
    }

    @Test
    @Order(9)
    void dailyTransformDoesNotExtendWindowForOrderWhoseLatestEventIsInsideWindow() throws Exception {
        LocalDate oldDay = LocalDate.now(ZoneOffset.UTC).minusDays(25);
        LocalDate recentDay = LocalDate.now(ZoneOffset.UTC).minusDays(2);
        String oldDayStr = oldDay.toString();
        String recentDayStr = recentDay.toString();
        String runsTable = TableRef.of(config.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS).fqn();
        long baseline = System.currentTimeMillis();
        spark.sql("INSERT INTO " + runsTable
                + " (run_id, job, status, started_ms, finished_ms, run_kind)"
                + " VALUES ('run-daily-before-sup', 'transform', 'SUCCEEDED', "
                + (baseline - 500) + ", " + baseline + ", 'DAILY')");
        // 旧日有一条事件，但同订单在默认 7 天窗口内还有更新事件；旧日 silver 缺失。
        // 只按窗口外行排行会误以为该旧日是「最新事件所在日」，每天把窗口左端拉回旧日。
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('O-SUPERSEDED', 'U6', 'M6', '3C', CAST(15.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " TIMESTAMP '" + oldDayStr + " 09:00:00', TIMESTAMP '" + oldDayStr + " 08:00:00',"
                + " 'sup-1', DATE '" + oldDayStr + "', 'run-sup')");
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('O-SUPERSEDED', 'U6', 'M6', '3C', CAST(16.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " TIMESTAMP '" + recentDayStr + " 09:00:00', TIMESTAMP '" + recentDayStr + " 08:00:00',"
                + " 'sup-2', DATE '" + recentDayStr + "', 'run-sup')");
        assertEquals(0L, spark.sql("SELECT count(*) FROM " + silver.fqn()
                + " WHERE dt = DATE '" + oldDayStr + "'").head().getLong(0), "前置：旧日 silver 应缺失");
        LocalDate probeDay = LocalDate.now(ZoneOffset.UTC).minusDays(20);
        java.sql.Timestamp goldBefore = spark.sql("SELECT updated_at FROM " + gold.fqn()
                + " WHERE dt = DATE '" + probeDay + "'").head().getTimestamp(0);
        Thread.sleep(20);

        runDailyTransform();

        java.sql.Timestamp goldAfter = spark.sql("SELECT updated_at FROM " + gold.fqn()
                + " WHERE dt = DATE '" + probeDay + "'").head().getTimestamp(0);
        assertEquals(goldBefore, goldAfter,
                "订单最新事件已在窗口内时，不能把窗口左端拉回缺失旧日并重写历史 gold");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + silver.fqn()
                + " WHERE order_id = 'O-SUPERSEDED' AND dt = DATE '" + recentDayStr + "'").head().getLong(0),
                "窗口内更晚事件仍应被正常处理");
    }
}
