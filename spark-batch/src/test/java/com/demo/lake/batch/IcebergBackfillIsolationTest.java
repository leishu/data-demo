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
        return rows("SELECT dt, merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue "
                + "FROM " + gold.fqn() + " WHERE dt = DATE '" + dt
                + "' ORDER BY merchant_id, category").toString();
    }

    /** 与 silver_to_gold.sql 相同的聚合口径，用来独立校验回填后的 D 分区 */
    private static String expectedGoldRows(
            String dt) {
        return rows("SELECT dt, merchant_id, category, COUNT(*) AS order_cnt, "
                + "COUNT(DISTINCT user_id) AS buyer_cnt, CAST(SUM(amount) AS DECIMAL(18,2)) AS gmv, "
                + "CAST(SUM(CAST(CASE WHEN is_refund THEN amount ELSE CAST(0 AS DECIMAL(12,2)) END "
                + "AS DECIMAL(18,2))) AS DECIMAL(18,2)) AS refund_amount, "
                + "CAST(SUM(CASE WHEN is_refund THEN CAST(0 AS DECIMAL(12,2)) ELSE amount END) "
                + "AS DECIMAL(18,2)) AS net_revenue "
                + "FROM " + silver.fqn() + " WHERE status <> 'CANCELLED' AND dt = DATE '" + dt
                + "' GROUP BY dt, merchant_id, category ORDER BY merchant_id, category").toString();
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
}
