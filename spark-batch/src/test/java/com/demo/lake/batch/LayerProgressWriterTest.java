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

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 首次完成记账的三条口径：只记本轮写过的日期、只插不改、表不存在不炸作业。
 *
 * <p>这三条里任何一条破了，页面都会出现「假完成时间」——比没有这个数更糟，
 * 因为它看起来像真的，而且历史首条记录被覆盖后就再也反推不回来。</p>
 */
class LayerProgressWriterTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef silver;
    private static TableRef progress;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_progress_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "layer-progress-test");
        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));
        silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        progress = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS);
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void 只把本轮写过的业务日当候选() {
        // 12-01 的 updated_at 是上一轮留下的，12-02 是本轮写的：since 落在两者之间
        insertSilver("o1", "2026-12-01", "2026-12-10 02:38:27");
        insertSilver("o2", "2026-12-02", "2026-12-11 02:00:00");

        LayerProgressWriter.record(spark, platformConfig, "run-a", LayerProgressWriter.LAYER_DWD,
                silver, LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-11"),
                Instant.parse("2026-12-11T01:00:00Z"));

        List<Row> rows = spark.sql("SELECT logical_date, first_done_ms FROM " + progress.fqn()
                + " WHERE logical_date IN (DATE '2026-12-01', DATE '2026-12-02')"
                + " ORDER BY logical_date").collectAsList();
        assertEquals(1, rows.size(), "窗口里没被本轮写到的 12-01 不能记账: " + rows);
        assertEquals(LocalDate.parse("2026-12-02"), rows.get(0).getDate(0).toLocalDate());
        assertEquals(Instant.parse("2026-12-11T02:00:00Z").toEpochMilli(), rows.get(0).getLong(1));
    }

    @Test
    void 重复运行不覆盖首条记录() {
        LocalDate day = LocalDate.parse("2026-12-05");
        insertSilver("o3", day.toString(), "2026-12-06 02:00:00");
        LocalDate from = day.minusDays(1);

        LayerProgressWriter.record(spark, platformConfig, "run-first", LayerProgressWriter.LAYER_ADS,
                silver, from, day, Instant.parse("2026-12-06T00:00:00Z"));
        // 同一天再跑一轮（比如补跑），候选相同，但首条记录必须留着
        LayerProgressWriter.record(spark, platformConfig, "run-second", LayerProgressWriter.LAYER_ADS,
                silver, from, day, Instant.parse("2026-12-06T00:00:00Z"));

        List<Row> rows = spark.sql("SELECT first_done_ms, first_run_id FROM " + progress.fqn()
                + " WHERE logical_date = DATE '" + day + "' AND layer = 'ADS'").collectAsList();
        assertEquals(1, rows.size(), "同一天同一层只能有一行: " + rows);
        assertEquals(Instant.parse("2026-12-06T02:00:00Z").toEpochMilli(), rows.get(0).getLong(0));
        assertEquals("run-first", rows.get(0).getString(1), "首条记录不能被后一轮改写");
    }

    @Test
    void 本轮之前已存在的业务日不算首次完成() {
        // 12-07 在记账启用前就已经写过了（本轮之前已有行），今天被迟到数据重写：
        // 不能记成「今天首次完成」，留给服务端退回最近写入；12-08 是本轮第一次出现，才记账。
        LocalDate oldDay = LocalDate.parse("2026-12-07");
        LocalDate newDay = LocalDate.parse("2026-12-08");
        insertSilver("o4", oldDay.toString(), "2026-12-12 03:00:00");
        insertSilver("o5", newDay.toString(), "2026-12-12 03:00:00");

        LayerProgressWriter.record(spark, platformConfig, "run-late", LayerProgressWriter.LAYER_DWD,
                silver, oldDay, newDay, Instant.parse("2026-12-12T00:00:00Z"), java.util.Set.of(oldDay));

        List<Row> rows = spark.sql("SELECT logical_date FROM " + progress.fqn()
                + " WHERE layer = 'DWD' AND logical_date IN (DATE '2026-12-07', DATE '2026-12-08')"
                + " ORDER BY logical_date").collectAsList();
        assertEquals(1, rows.size(), "已存在过的老日子不能被记成今天首次完成: " + rows);
        assertEquals(newDay, rows.get(0).getDate(0).toLocalDate());
    }

    /** 记账是旁路：老仓库还没跑过 init 时这张表不存在，作业必须照常跑完。 */
    @Test
    void 记账表不存在时只提示不抛错() {
        spark.sql("DROP TABLE IF EXISTS " + progress.fqn());
        try {
            LayerProgressWriter.record(spark, platformConfig, "run-x", LayerProgressWriter.LAYER_DWD,
                    silver, LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-01"),
                    Instant.parse("2026-12-01T00:00:00Z"));
        } finally {
            for (String ddl : LakeTables.all(platformConfig)) {
                if (ddl.contains(LakeTables.OPS_SCHEMA + "." + LakeTables.LAYER_PROGRESS)) {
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
