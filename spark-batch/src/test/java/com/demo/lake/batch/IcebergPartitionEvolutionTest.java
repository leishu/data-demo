package com.demo.lake.batch;

import com.demo.lake.batch.job.InitJob;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.catalog.TablePartitioning;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * P2 分区演进：老表补 {@code source_dt} / {@code dt} 分区，新表 DDL 直接带两个字段。
 *
 * <p>要证明的三件事，缺一条这个改动就不算完成：</p>
 * <ol>
 *   <li>{@code ADD PARTITION FIELD} 在本地 Iceberg 上真能跑（不是只有 DDL 声明）；</li>
 *   <li>演进后的写入落到新 spec（文件路径里出现新分区段），否则「裁剪生效」只是想象；</li>
 *   <li>老数据不丢、不重写，按新字段过滤仍能读到演进前写入的行（多 spec 并存可读）。</li>
 * </ol>
 */
class IcebergPartitionEvolutionTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef bronze;
    private static TableRef silver;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_p2");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "iceberg-partition-evolution-test");
        bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @BeforeEach
    void freshTables() {
        spark.sql("DROP TABLE IF EXISTS " + bronze.fqn());
        spark.sql("DROP TABLE IF EXISTS " + silver.fqn());
        // P2 之前的老结构：列齐全，只有 days(event_time) 一个分区字段
        spark.sql("CREATE TABLE " + silver.fqn() + " ("
                + "order_id STRING, user_id STRING, merchant_id STRING, category STRING,"
                + "amount DECIMAL(12,2), currency STRING, status STRING, is_refund BOOLEAN,"
                + "dt DATE, event_time TIMESTAMP, updated_at TIMESTAMP, channel STRING)"
                + " USING iceberg PARTITIONED BY (days(event_time))");
        spark.sql("CREATE TABLE " + bronze.fqn() + " ("
                + "order_id STRING, user_id STRING, merchant_id STRING, category STRING,"
                + "amount DECIMAL(12,2), currency STRING, status STRING, event_time TIMESTAMP,"
                + "ingest_time TIMESTAMP, source_file STRING, source_dt DATE, run_id STRING)"
                + " USING iceberg PARTITIONED BY (days(event_time))");
    }

    @Test
    void silverGainsDtPartitionWithoutRewritingOldRows() {
        spark.sql("INSERT INTO " + silver.fqn() + " VALUES ('OLD','U1','M1','3C',"
                + " CAST(10.00 AS DECIMAL(12,2)), 'CNY', 'PAID', false, DATE '2026-12-01',"
                + " TIMESTAMP '2026-12-01 10:00:00', TIMESTAMP '2026-12-01 10:05:00', 'A')");
        assertFalse(TablePartitioning.hasField(showCreate(silver), "dt"), "老表本来没有 dt 分区");

        spark.sql(Migrations.addSilverDtPartition(platformConfig));
        assertTrue(TablePartitioning.hasField(showCreate(silver), "dt"), "迁移后应带上 dt 分区");
        assertTrue(TablePartitioning.hasField(showCreate(silver), "days(event_time)"),
                "必须保留 event_time 分区：质量检查按它裁剪");

        spark.sql("INSERT INTO " + silver.fqn() + " VALUES ('NEW','U2','M1','3C',"
                + " CAST(20.00 AS DECIMAL(12,2)), 'CNY', 'PAID', false, DATE '2026-12-02',"
                + " TIMESTAMP '2026-12-02 10:00:00', TIMESTAMP '2026-12-02 10:05:00', 'A')");

        // 新写入的文件必须落到新 spec（路径里出现 dt= 段）；老文件保持原样、行还在
        List<String> paths = spark.sql("SELECT file_path FROM " + silver.metadata("files"))
                .collectAsList().stream().map(row -> row.getString(0)).toList();
        assertTrue(paths.stream().anyMatch(path -> path.contains("/dt=")), paths.toString());
        assertTrue(paths.stream().anyMatch(path -> !path.contains("/dt=")), "老文件不该被重写: " + paths);
        assertEquals(2L, spark.table(silver.fqn()).count(), "演进不丢行");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + silver.fqn()
                + " WHERE dt = DATE '2026-12-01'").head().getLong(0),
                "按 dt 过滤要能读回演进前的行（多 spec 并存）");
    }

    @Test
    void bronzeGainsSourceDtPartitionAndNewFilesUseIt() {
        assertFalse(TablePartitioning.hasField(showCreate(bronze), "source_dt"));

        spark.sql(Migrations.addBronzeSourceDtPartition(platformConfig));
        assertTrue(TablePartitioning.hasField(showCreate(bronze), "source_dt"));
        assertTrue(TablePartitioning.hasField(showCreate(bronze), "days(event_time)"),
                "必须保留 event_time 分区：bronze -> silver 的 MERGE 按它读");

        // 投递日与业务日刻意不同：迟到事件的 source_dt 早于 event_time 所在日，
        // 正是「两个分区各有用途」的场景
        spark.sql("INSERT INTO " + bronze.fqn() + " VALUES ('L1','U1','M1','3C',"
                + " CAST(10.00 AS DECIMAL(12,2)), 'CNY', 'PAID', TIMESTAMP '2026-12-03 09:00:00',"
                + " TIMESTAMP '2026-12-04 08:00:00', 'f1', DATE '2026-12-04', 'run-1')");

        String path = spark.sql("SELECT file_path FROM " + bronze.metadata("files")).head().getString(0);
        assertTrue(path.contains("/source_dt=2026-12-04/"), path);
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE source_dt = DATE '2026-12-04'").head().getLong(0),
                "入湖账按 source_dt 过滤要读得到");
    }

    @Test
    void initEvolvesLegacyTableAndIsIdempotent() {
        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", "init"}));
        assertTrue(TablePartitioning.hasField(showCreate(silver), "dt"), "init 应补齐老表的 dt 分区");
        assertTrue(TablePartitioning.hasField(showCreate(bronze), "source_dt"), "init 应补齐 source_dt 分区");

        // 重复执行：分区字段已在时 addColumns / ADD PARTITION FIELD 都必须跳过，
        // 否则第二次 init 会因「redundant partition field」直接把作业判失败
        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", "init"}));
        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", "init"}));
        assertEquals(List.of("days(event_time)", "dt"), TablePartitioning.fields(showCreate(silver)),
                "重复 init 不能把 dt 分区加两遍");
        assertEquals(List.of("days(event_time)", "source_dt"), TablePartitioning.fields(showCreate(bronze)),
                "重复 init 不能把 source_dt 分区加两遍");
    }

    /**
     * 比「只有旧 spec」更老的一种仓库：bronze 连 {@code source_dt} 列都没有（V9 之前的 DDL，
     * 列由 {@code IngestJob} 首次运行时补，见 V9/V9b）。
     *
     * <p>Iceberg 的 {@code ADD PARTITION FIELD} 找不到源列会直接抛错，所以 init 必须先看列在不在：
     * 否则「先 init 后 ingest」这个正常上线顺序会让 init 失败，而 init 是部署第一步。
     * 跳过后不是永远不演进——列补上后的下一次 init 会再演进一次，这里把两步都断言住。</p>
     */
    @Test
    void initSkipsPartitionEvolutionUntilSourceColumnExists() {
        spark.sql("DROP TABLE IF EXISTS " + bronze.fqn());
        spark.sql("CREATE TABLE " + bronze.fqn() + " (order_id STRING, event_time TIMESTAMP,"
                + " source_file STRING) USING iceberg PARTITIONED BY (days(event_time))");

        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", "init"}));
        assertFalse(TablePartitioning.hasField(showCreate(bronze), "source_dt"),
                "源列还没补时不能硬加分区字段（ADD PARTITION FIELD 会抛错）");

        // 模拟 ingest 补列后的第二次 init
        spark.sql("ALTER TABLE " + bronze.fqn() + " ADD COLUMNS (source_dt DATE)");
        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", "init"}));
        assertEquals(List.of("days(event_time)", "source_dt"), TablePartitioning.fields(showCreate(bronze)),
                "列补上后 init 应补出 source_dt 分区");
    }

    @Test
    void freshDdlCarriesBothPartitionFields() {
        // 新装环境不跑迁移：基表 DDL 自己就得带两个字段，否则新表的入湖账/日历照样全表扫描
        spark.sql("DROP TABLE IF EXISTS " + silver.fqn());
        spark.sql("DROP TABLE IF EXISTS " + bronze.fqn());
        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));
        assertTrue(TablePartitioning.hasField(showCreate(silver), "dt"));
        assertTrue(TablePartitioning.hasField(showCreate(bronze), "source_dt"));
    }

    private static String showCreate(TableRef table) {
        StringBuilder ddl = new StringBuilder();
        for (Row row : spark.sql("SHOW CREATE TABLE " + table.fqn()).collectAsList()) {
            ddl.append(row.getString(0)).append('\n');
        }
        return ddl.toString();
    }
}
