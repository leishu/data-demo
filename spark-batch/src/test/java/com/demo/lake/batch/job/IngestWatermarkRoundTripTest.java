package com.demo.lake.batch.job;

import com.demo.lake.batch.SparkSessionFactory;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 入湖水位线的真实建表回归（P1 第一条）：
 *
 * <ul>
 *   <li>首次没有水位线 → 回退最近 7 天，把夹具里的两天都读进来；</li>
 *   <li>再跑一次（不带 {@code --days}）→ 水位线已覆盖今天，按成功跳过，bronze 不叠数；</li>
 *   <li>显式 {@code --days 2} → 仍可覆盖水位线重读（运维回放/重投路径）。</li>
 * </ul>
 */
class IngestWatermarkRoundTripTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef bronze;
    private static LocalDate today;

    @BeforeAll
    static void setUp() throws Exception {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_watermark_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        System.setProperty("platform.ingest.mode", "fixture");
        System.setProperty("platform.ingest.allow-fixture", "true");
        System.setProperty("platform.ingest.source.uri", tempDir.resolve("fixtures/orders").toString());
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "ingest-watermark-test");
        bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        today = LocalDate.now(ZoneOffset.UTC);

        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INIT}));
        new FixtureSourceJob().run(spark, platformConfig,
                Args.parse(new String[]{"--days", "2", "--orders-per-day", "20"}));
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void watermarkMakesDailyRerunANoOpAndExplicitDaysStillReingests() throws Exception {
        new IngestJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INGEST}));
        long afterFirst = spark.table(bronze.fqn()).count();
        assertTrue(afterFirst > 0, "首次入湖应写入夹具行");
        assertEquals(2L, distinctSourceDays(), "夹具两天都应进入 bronze");
        assertEquals(today, maxSourceDt().toLocalDate(), "水位线应推进到今天");

        // 同一天再跑（服务端「重跑全链路」/ 调度重放）：无新增落地日，必须成功跳过而不是报「没文件」
        new IngestJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INGEST}));
        assertEquals(afterFirst, spark.table(bronze.fqn()).count(), "水位线已追平时不得叠数");

        // 显式 --days 覆盖水位线：仍按最近 N 天重读，重投会叠行（幂等交给 DWD 的 MERGE）
        new IngestJob().run(spark, platformConfig,
                Args.parse(new String[]{"--job", LakeJobs.INGEST, "--days", "2"}));
        assertTrue(spark.table(bronze.fqn()).count() > afterFirst, "显式 --days 应覆盖水位线重新读取");
    }

    @Test
    void emptyWindowStillRunsPrepareBronzeCleanup() throws Exception {
        new IngestJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INGEST}));
        // 水位线已追平今天：窗口为空，但仍要执行老表清理（删除无法归属批次的 run_id IS NULL 旧行）
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id)"
                + " VALUES ('OLD-NULL-RUN', 'U1', 'M1', '3C', CAST(1.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " current_timestamp(), current_timestamp(), 'legacy', DATE '" + today + "', NULL)");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id IS NULL").head().getLong(0));

        new IngestJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INGEST}));

        assertEquals(0L, spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id IS NULL").head().getLong(0),
                "空窗口提前返回不能跳过 prepareBronze 的旧脏行清理");
    }

    private long distinctSourceDays() {
        return spark.sql("SELECT count(DISTINCT source_dt) FROM " + bronze.fqn()).head().getLong(0);
    }

    private java.sql.Date maxSourceDt() {
        Row row = spark.sql("SELECT max(source_dt) AS watermark FROM " + bronze.fqn()).head();
        return row.getDate(0);
    }
}
