package com.demo.lake.batch;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 写入账本的四条口径：只记本轮写过的日期、首次完成与重写分开标记、同一 run 幂等追加
 * 不覆盖旧事件、表不存在不炸作业。
 *
 * <p>任何一条破了，页面都会出现「假完成时间」或「没有 run 的写入记录」——后者正是
 * 2026-12-16 抽屉里 DWD/ADS 连任务都关联不到的病根。</p>
 */
class LayerWriteRecordWriterTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef silver;
    private static TableRef writes;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_writes_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "layer-writes-test");
        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));
        silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        writes = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES);
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void recordsOnlyDaysWrittenByThisRunWithRunIdAndFirstDoneFlag() {
        // 12-01 的 updated_at 是上一轮留下的，12-02 是本轮写的：since 落在两者之间
        insertSilver("o1", "2026-12-01", "2026-12-10 02:38:27");
        insertSilver("o2", "2026-12-02", "2026-12-11 02:00:00");

        LayerWriteRecordWriter.record(spark, platformConfig, "run-a", LayerWriteRecordWriter.LAYER_DWD,
                silver, LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-11"),
                Instant.parse("2026-12-11T01:00:00Z"));

        List<Row> rows = spark.sql("SELECT logical_date, written_ms, run_id, first_done FROM " + writes.fqn()
                + " WHERE logical_date IN (DATE '2026-12-01', DATE '2026-12-02')"
                + " ORDER BY logical_date").collectAsList();
        assertEquals(1, rows.size(), "窗口里没被本轮写到的 12-01 不能记账: " + rows);
        assertEquals(LocalDate.parse("2026-12-02"), rows.get(0).getDate(0).toLocalDate());
        assertEquals(Instant.parse("2026-12-11T02:00:00Z").toEpochMilli(), rows.get(0).getLong(1));
        assertEquals("run-a", rows.get(0).getString(2));
        assertTrue(rows.get(0).getBoolean(3));
    }

    @Test
    void rerunAppendsNewEventWithoutOverwritingFirstDone() {
        LocalDate day = LocalDate.parse("2026-12-05");
        insertSilver("o3", day.toString(), "2026-12-06 02:00:00");
        LocalDate from = day.minusDays(1);

        LayerWriteRecordWriter.record(spark, platformConfig, "run-first", LayerWriteRecordWriter.LAYER_ADS,
                silver, from, day, Instant.parse("2026-12-06T00:00:00Z"));
        // 同一天再跑一轮：新运行追加一条 first_done=false 的事件，首条保持 first_done=true
        insertSilver("o31", day.toString(), "2026-12-06 03:00:00");
        LayerWriteRecordWriter.record(spark, platformConfig, "run-second", LayerWriteRecordWriter.LAYER_ADS,
                silver, from, day, Instant.parse("2026-12-06T00:00:00Z"), Set.of(day));

        List<Row> rows = spark.sql("SELECT run_id, written_ms, first_done FROM " + writes.fqn()
                + " WHERE logical_date = DATE '" + day + "' AND layer = 'ADS' ORDER BY written_ms").collectAsList();
        assertEquals(2, rows.size(), "两次运行都应留痕: " + rows);
        assertEquals("run-first", rows.get(0).getString(0));
        assertTrue(rows.get(0).getBoolean(2), "首条是首次完成");
        assertEquals("run-second", rows.get(1).getString(0));
        assertFalse(rows.get(1).getBoolean(2), "后一轮是重写，仍带自己的 run_id");
    }

    @Test
    void sameRunIsIdempotent() {
        LocalDate day = LocalDate.parse("2026-12-09");
        insertSilver("o6", day.toString(), "2026-12-10 02:00:00");
        Instant since = Instant.parse("2026-12-10T00:00:00Z");

        LayerWriteRecordWriter.record(spark, platformConfig, "run-same", LayerWriteRecordWriter.LAYER_DWD,
                silver, day, day, since, Set.of());
        LayerWriteRecordWriter.record(spark, platformConfig, "run-same", LayerWriteRecordWriter.LAYER_DWD,
                silver, day, day, since, Set.of());

        long count = spark.sql("SELECT count(*) FROM " + writes.fqn()
                + " WHERE logical_date = DATE '" + day + "' AND layer = 'DWD' AND run_id = 'run-same'")
                .head().getLong(0);
        assertEquals(1, count, "同一 (业务日, 层, run) 只能有一条事件");
    }

    @Test
    void existingDayIsRecordedAsRewriteNotFirstDone() {
        // 12-07 在账本启用前就已经写过了（本轮之前已有行），今天被迟到数据重写：
        // 要记下这次重写与它的 run_id（页面才能关联任务），但 first_done 必须是 false，
        // 不能伪造成「今天首次完成」；12-08 是本轮第一次出现，才记 first_done=true。
        LocalDate oldDay = LocalDate.parse("2026-12-07");
        LocalDate newDay = LocalDate.parse("2026-12-08");
        insertSilver("o4", oldDay.toString(), "2026-12-12 03:00:00");
        insertSilver("o5", newDay.toString(), "2026-12-12 03:00:00");

        LayerWriteRecordWriter.record(spark, platformConfig, "run-late", LayerWriteRecordWriter.LAYER_DWD,
                silver, oldDay, newDay, Instant.parse("2026-12-12T00:00:00Z"), Set.of(oldDay));

        List<Row> rows = spark.sql("SELECT logical_date, run_id, first_done FROM " + writes.fqn()
                + " WHERE layer = 'DWD' AND logical_date IN (DATE '2026-12-07', DATE '2026-12-08')"
                + " ORDER BY logical_date").collectAsList();
        assertEquals(2, rows.size(), "重写事件和首次完成事件都要记账: " + rows);
        assertEquals(oldDay, rows.get(0).getDate(0).toLocalDate());
        assertEquals("run-late", rows.get(0).getString(1));
        assertFalse(rows.get(0).getBoolean(2), "老日子被重写不能记成首次完成");
        assertEquals(newDay, rows.get(1).getDate(0).toLocalDate());
        assertTrue(rows.get(1).getBoolean(2));
    }

    /** 记账是旁路：老仓库还没跑过 init 时这张表不存在，作业必须照常跑完。 */
    @Test
    void missingLedgerTableDoesNotFailJob() {
        spark.sql("DROP TABLE IF EXISTS " + writes.fqn());
        try {
            LayerWriteRecordWriter.record(spark, platformConfig, "run-x", LayerWriteRecordWriter.LAYER_DWD,
                    silver, LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-01"),
                    Instant.parse("2026-12-01T00:00:00Z"));
        } finally {
            for (String ddl : LakeTables.all(platformConfig)) {
                if (ddl.contains(LakeTables.OPS_SCHEMA + "." + LakeTables.LAYER_WRITES)) {
                    spark.sql(ddl);
                }
            }
        }
    }

    private static void insertSilver(
            String orderId,
            String dt,
            String updatedAt) {
        spark.sql("INSERT INTO " + silver.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, is_refund, dt,"
                + " event_time, updated_at) VALUES ('" + orderId + "', 'u1', 'm1', 'c1', 10.00, 'CNY',"
                + " 'PAID', false, DATE '" + dt + "', TIMESTAMP '" + dt + " 10:00:00',"
                + " TIMESTAMP '" + updatedAt + "')");
    }
}
