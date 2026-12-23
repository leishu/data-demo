package com.demo.lake.batch;

import com.demo.lake.batch.job.FixtureSourceJob;
import com.demo.lake.batch.job.IngestJob;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.catalog.IngestSql;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 用本地 Hadoop catalog 跑一遍「建表 -> 入湖 -> MERGE 去重 -> 汇总 -> 加列 -> 维护」，
 * 验证 Spark + Iceberg 这套依赖在 JDK11 下确实能跑通（不依赖任何外部服务）。
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IcebergLocalRoundTripTest {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef bronze;
    private static TableRef silver;
    private static TableRef gold;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        System.setProperty("platform.ingest.mode", "fixture");
        System.setProperty("platform.ingest.allow-fixture", "true");
        System.setProperty("platform.ingest.source.uri", tempDir.resolve("fixtures/orders").toString());
        platformConfig = PlatformConfig.load();

        spark = SparkSessionFactory.create(platformConfig, "iceberg-roundtrip-test");
        bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    @Order(1)
    void createsTablesAndIngestsDuplicateRows() {
        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));

        // O1 出现两次（先 PAID 后 REFUNDED），O3 是取消单
        // 时间固定到 10:00/12:00，避免测试在 UTC 深夜跨天导致分区漂移
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id) VALUES "
                + "('O1','U1','M1','3C',   CAST(100.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " to_timestamp(concat(cast(date_sub(current_date(), 1) AS string), ' 10:00:00')),"
                + " current_timestamp(), 'f1', date_sub(current_date(), 1), 'run-unit-1'),"
                + "('O1','U1','M1','3C',   CAST(100.00 AS DECIMAL(12,2)), 'CNY', 'REFUNDED',"
                + " to_timestamp(concat(cast(date_sub(current_date(), 1) AS string), ' 12:00:00')),"
                + " current_timestamp(), 'f1', date_sub(current_date(), 1), 'run-unit-1'),"
                + "('O2','U2','M1','3C',   CAST(50.00  AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " to_timestamp(concat(cast(date_sub(current_date(), 1) AS string), ' 11:00:00')),"
                + " current_timestamp(), 'f1', date_sub(current_date(), 1), 'run-unit-1'),"
                + "('O3','U3','M2','HOME', CAST(30.00  AS DECIMAL(12,2)), 'CNY', 'CANCELLED',"
                + " to_timestamp(concat(cast(date_sub(current_date(), 2) AS string), ' 09:00:00')),"
                + " current_timestamp(), 'f1', date_sub(current_date(), 2), 'run-unit-1')");

        assertEquals(4L, spark.table(bronze.fqn()).count());
        assertEquals(4L, spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id = 'run-unit-1'").head().getLong(0), "每行都应带写入批次");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + bronze.metadata("snapshots")).head().getLong(0));
        // 分区由 Iceberg 按 days(event_time) 路由，应至少有 2 个分区
        assertTrue(spark.sql("SELECT count(*) FROM " + bronze.metadata("partitions")).head().getLong(0) >= 2);
    }

    @Test
    @Order(2)
    void mergeDedupesAndAggregates() {
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));

        assertEquals(3L, spark.table(silver.fqn()).count(), "O1 的两条应合并为一条");
        Row o1 = spark.sql("SELECT status, is_refund FROM " + silver.fqn() + " WHERE order_id = 'O1'").head();
        assertEquals("REFUNDED", o1.getString(0), "应取 event_time 最新的那条");
        assertTrue(o1.getBoolean(1));

        spark.sql(TransformSql.rebuildGold(platformConfig));
        // 汇总一次，避免按单行断言依赖分区边界
        Row m1 = spark.sql("SELECT sum(order_cnt), sum(gmv), sum(refund_amount), sum(net_revenue) "
                + "FROM " + gold.fqn() + " WHERE merchant_id = 'M1' AND category = '3C'").head();
        assertEquals(2L, m1.getLong(0), "取消单不参与 GMV");
        assertEquals(0, new BigDecimal("150.00").compareTo(m1.getDecimal(1)));
        assertEquals(0, new BigDecimal("100.00").compareTo(m1.getDecimal(2)));
        assertEquals(0, new BigDecimal("50.00").compareTo(m1.getDecimal(3)));
        // 渠道维度：gold 按 (dt, merchant_id, category, channel) 聚合，channel 由 user_id 哈希派生
        assertTrue(List.of(spark.table(gold.fqn()).columns()).contains("channel"));
        assertEquals(0L, spark.table(gold.fqn()).filter("channel IS NULL").count(),
                "gold 的 channel 不应为 NULL");
        assertTrue(spark.sql("SELECT count(DISTINCT channel) FROM " + gold.fqn()).head().getLong(0) >= 1);
    }

    @Test
    @Order(3)
    void schemaEvolutionAddsColumnWithoutRewritingHistory() {
        spark.sql("ALTER TABLE " + silver.fqn() + " ADD COLUMNS (channel STRING COMMENT '下单渠道')");
        assertTrue(List.of(spark.table(silver.fqn()).columns()).contains("channel"));

        spark.sql("UPDATE " + silver.fqn() + " SET channel = "
                + "CASE pmod(hash(user_id), 3) WHEN 0 THEN 'APP' WHEN 1 THEN 'MINI_APP' ELSE 'WEB' END");

        assertEquals(0L, spark.table(silver.fqn()).filter("channel IS NULL").count());
        assertTrue(spark.sql("SELECT count(*) FROM " + silver.metadata("snapshots")).head().getLong(0) >= 2,
                "加列 + 回填应各自产生快照");

        // 回归：加列后再跑一次 MERGE。原来用 UPDATE SET * / INSERT * 时，
        // source 的 11 列对不上 target 的 12 列，会报 channel 无法解析而失败。
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));
        assertEquals(3L, spark.table(silver.fqn()).count(), "加列后重跑 MERGE 仍是去重后的 3 行");
        assertEquals(3L, spark.table(silver.fqn()).filter("channel IS NOT NULL").count(),
                "MERGE 不应把已有行的 channel 清空");

        // 回归：silver 带 channel 后再跑 rebuildGold。
        // 子查询若用 SELECT * 再追加派生 channel，会出现两个同名 channel → AMBIGUOUS_REFERENCE。
        spark.sql(TransformSql.rebuildGold(platformConfig));
        assertEquals(0L, spark.table(gold.fqn()).filter("channel IS NULL").count(),
                "silver 已有 channel 列时 rebuildGold 仍应成功且 gold channel 非 NULL");
    }

    @Test
    @Order(4)
    void maintenanceProceduresWork() {
        spark.sql("CALL " + platformConfig.catalogName() + ".system.rewrite_data_files("
                + "table => '" + silver.fqn() + "', "
                + "options => map('min-input-files', '2', 'target-file-size-bytes', '1048576'))");

        spark.sql("CALL " + platformConfig.catalogName() + ".system.rewrite_manifests("
                + "table => '" + silver.fqn() + "')");

        String olderThan = LocalDateTime.now(ZoneOffset.UTC).plusMinutes(1).format(TS);
        spark.sql("CALL " + platformConfig.catalogName() + ".system.expire_snapshots("
                + "table => '" + silver.fqn() + "', "
                + "older_than => TIMESTAMP '" + olderThan + "', retain_last => 1)");

        assertEquals(1L, spark.sql("SELECT count(*) FROM " + silver.metadata("snapshots")).head().getLong(0));
        assertEquals(3L, spark.table(silver.fqn()).count(), "清理快照不应影响数据");
    }

    @Test
    @Order(5)
    void runRecordLandsInOpsTable() {
        Args args = Args.parse(new String[]{"--job", "client-test"});
        RunRecordWriter.record(spark, platformConfig, args, "run-unit-1", "--job client-test",
                BatchRunStatus.SUCCEEDED, 0, Instant.now().minusSeconds(1), "完成");

        TableRef ops = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        Row row = spark.sql("SELECT run_id, job, status, exit_code, log_file FROM " + ops.fqn()
                + " WHERE run_id = 'run-unit-1'").head();
        assertEquals("run-unit-1", row.getString(0));
        assertEquals("client-test", row.getString(1));
        assertEquals(BatchRunStatus.SUCCEEDED.name(), row.getString(2));
        assertEquals(0, row.getInt(3));
        assertTrue(row.isNullAt(4), "命令行跑的作业没有日志文件");
    }

    @Test
    @Order(6)
    void ingestBackfillsRunIdAndDropsLegacyRows() throws Exception {
        // 模拟升级前的老表：没有 run_id 列，且已有一行历史数据
        spark.sql("DROP TABLE IF EXISTS " + bronze.fqn());
        spark.sql("CREATE TABLE " + bronze.fqn() + " ("
                + "order_id STRING, user_id STRING, merchant_id STRING, category STRING,"
                + "amount DECIMAL(12,2), currency STRING, status STRING, event_time TIMESTAMP,"
                + "ingest_time TIMESTAMP, source_file STRING)"
                + " USING iceberg PARTITIONED BY (days(event_time))");
        spark.sql("INSERT INTO " + bronze.fqn() + " VALUES ('LEGACY','U0','M0','3C',"
                + " CAST(1.00 AS DECIMAL(12,2)), 'CNY', 'PAID', current_timestamp(), current_timestamp(), 'old')");

        Args fixtureArgs = Args.parse(new String[]{"--days", "1", "--orders-per-day", "20"});
        new FixtureSourceJob().run(spark, platformConfig, fixtureArgs);
        Args args = Args.parse(new String[]{"--days", "1", "--run-id", "run-legacy-upgrade"});
        new IngestJob().run(spark, platformConfig, args);

        assertTrue(List.of(spark.table(bronze.fqn()).columns()).contains("run_id"), "旧表应被补上 run_id 列");
        assertTrue(List.of(spark.table(bronze.fqn()).columns()).contains("source_dt"),
                "旧表应被补上 source_dt 列");
        assertEquals(0L, spark.table(bronze.fqn()).filter("source_dt IS NULL").count(),
                "本次写入的行都应带上游落地日（source_dt）");
        assertEquals(0L, spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE order_id = 'LEGACY'").head().getLong(0), "补列前的历史行应被清掉");
        assertTrue(spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id = 'run-legacy-upgrade'").head().getLong(0) > 0, "本次写入的行应带同一个 run_id");
        assertEquals(0L, spark.table(bronze.fqn()).filter("run_id IS NULL").count(), "表里不应残留无法归属的行");
    }

    @Test
    @Order(7)
    void fixture缺失时明确失败而不是造数冒充() {
        Args missing = Args.parse(new String[]{
                "--ingest-source", tempDir.resolve("missing/fixtures/orders").toString(), "--days", "1"});
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> new IngestJob().run(spark, platformConfig, missing));
        assertTrue(error.getMessage().contains("外部落地目录不存在"), error.getMessage());
    }

    @Test
    @Order(8)
    void 同一夹具重投两次silver行数一致() throws Exception {
        // 复用 @Order(6) 生成的夹具：先跑一次 transform 得到基线，再重投 ingest + transform
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));
        long before = spark.table(silver.fqn()).count();
        long bronzeBefore = spark.table(bronze.fqn()).count();

        Args replay = Args.parse(new String[]{"--days", "1", "--run-id", "run-fixture-replay"});
        new IngestJob().run(spark, platformConfig, replay);
        assertTrue(spark.table(bronze.fqn()).count() > bronzeBefore, "bronze 允许重投产生重复行");

        // 重投必须能从账上读出来：同一天两批，而不是让行数悄悄翻倍被当成业务增长
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        Row account = spark.sql("SELECT * FROM (" + IngestSql.bronzeSourceDtAccounting(platformConfig)
                + ") WHERE source_dt = DATE '" + today + "'").head();
        assertEquals(2L, account.getLong(account.fieldIndex("batch_cnt")),
                "同一天入湖两批，入湖账必须显示 batch_cnt=2");
        assertEquals("run-fixture-replay", account.getString(account.fieldIndex("last_run_id")),
                "最后写入批次应是本次重投的 run_id");

        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));
        assertEquals(before, spark.table(silver.fqn()).count(), "silver 必须靠 MERGE 收敛到同一行数");
    }

    @Test
    @Order(9)
    void 回填同一key重跑不叠数据() throws Exception {
        String logicalDate = LocalDate.now(ZoneOffset.UTC).toString();
        Args first = Args.parse(new String[]{"--backfill", "--logical-date", logicalDate,
                "--backfill-key", "oct-2026"});
        RunIds.resolveBackfill(first);
        new IngestJob().run(spark, platformConfig, first);

        long afterFirst = spark.table(bronze.fqn()).count();
        String backfillRowsSql = "SELECT count(*) FROM " + bronze.fqn() + " WHERE run_id = 'backfill-oct-2026'";
        long backfillRows = spark.sql(backfillRowsSql).head().getLong(0);
        assertTrue(backfillRows > 0, "回填应写入带 backfill-<key> 的 run_id");

        Args second = Args.parse(new String[]{"--backfill", "--logical-date", logicalDate,
                "--backfill-key", "oct-2026"});
        RunIds.resolveBackfill(second);
        new IngestJob().run(spark, platformConfig, second);

        assertEquals(afterFirst, spark.table(bronze.fqn()).count(), "同一回填键重跑应先删同键行再写，不叠数据");
        assertEquals(backfillRows, spark.sql(backfillRowsSql).head().getLong(0));
    }

    @Test
    @Order(10)
    void 上游新增列自动ADDCOLUMNS并当次写入() throws Exception {
        Path sourceRoot = tempDir.resolve("extra/fixtures/orders");
        String logicalDate = LocalDate.now(ZoneOffset.UTC).toString();
        Path dayDir = sourceRoot.resolve("dt=" + logicalDate);
        spark.read().parquet(tempDir.resolve("fixtures/orders/dt=" + logicalDate).toString())
                .withColumn("channel", functions.lit("APP"))
                .write().mode("overwrite").option("compression", "snappy").parquet(dayDir.toString());

        Args args = Args.parse(new String[]{"--ingest-source", sourceRoot.toString(),
                "--days", "1", "--run-id", "run-extra-column"});
        new IngestJob().run(spark, platformConfig, args);

        assertTrue(List.of(spark.table(bronze.fqn()).columns()).contains("channel"),
                "上游额外列应被 ADD COLUMNS 补进 bronze");
        assertTrue(spark.sql("SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id = 'run-extra-column' AND channel = 'APP'").head().getLong(0) > 0,
                "加列后的当次 INSERT 应带上新列");

        // 再跑一次：列已存在，不能重复 ADD COLUMNS，也不能丢数据
        Args replay = Args.parse(new String[]{"--ingest-source", sourceRoot.toString(),
                "--days", "1", "--run-id", "run-extra-column-replay"});
        new IngestJob().run(spark, platformConfig, replay);
        assertEquals(2L, spark.sql("SELECT count(DISTINCT run_id) FROM " + bronze.fqn()
                + " WHERE channel = 'APP'").head().getLong(0));
    }

    @Test
    @Order(12)
    void 回填key不能跨逻辑日复用() throws Exception {
        Path sourceRoot = tempDir.resolve("binding/fixtures/orders");
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate yesterday = today.minusDays(1);
        for (LocalDate day : List.of(today, yesterday)) {
            spark.read().parquet(tempDir.resolve("fixtures/orders/dt=" + today).toString())
                    .write().mode("overwrite").option("compression", "snappy")
                    .parquet(sourceRoot.resolve("dt=" + day).toString());
        }

        Args first = Args.parse(new String[]{"--ingest-source", sourceRoot.toString(),
                "--backfill", "--logical-date", today.toString(), "--backfill-key", "binding-key"});
        RunIds.resolveBackfill(first);
        new IngestJob().run(spark, platformConfig, first);
        String boundRowsSql = "SELECT count(*) FROM " + bronze.fqn()
                + " WHERE run_id = 'backfill-binding-key'";
        long boundRows = spark.sql(boundRowsSql).head().getLong(0);
        assertTrue(boundRows > 0, "首次回填应写入带 backfill-<key> 的行");

        Args second = Args.parse(new String[]{"--ingest-source", sourceRoot.toString(),
                "--backfill", "--logical-date", yesterday.toString(), "--backfill-key", "binding-key"});
        RunIds.resolveBackfill(second);
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> new IngestJob().run(spark, platformConfig, second));
        assertTrue(error.getMessage().contains("已绑定其他逻辑日"), error.getMessage());
        assertEquals(boundRows, spark.sql(boundRowsSql).head().getLong(0),
                "跨逻辑日复用 key 必须在删除前被拒绝，不能静默删掉上一次回填的数据");
    }

    @Test
    @Order(11)
    void 上游改已有额外列类型被拒绝() throws Exception {
        Path sourceRoot = tempDir.resolve("bad-type/fixtures/orders");
        String logicalDate = LocalDate.now(ZoneOffset.UTC).toString();
        Path dayDir = sourceRoot.resolve("dt=" + logicalDate);
        spark.read().parquet(tempDir.resolve("fixtures/orders/dt=" + logicalDate).toString())
                .withColumn("channel", functions.lit(1))
                .write().mode("overwrite").option("compression", "snappy").parquet(dayDir.toString());

        Args args = Args.parse(new String[]{"--ingest-source", sourceRoot.toString(),
                "--days", "1", "--run-id", "run-bad-type"});
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> new IngestJob().run(spark, platformConfig, args));
        assertTrue(error.getMessage().contains("channel"), error.getMessage());
    }

    @Test
    @Order(13)
    void 旧表缺source_dt时从source_file回填而不是删行() throws Exception {
        // 真实升级路径：表里已有 run_id（能归属批次），只是没有 source_dt。
        // 这类历史行不能像 run_id 为空的行那样删掉，否则「上游某天入湖了没有」会凭空少几天。
        LocalDate day = LocalDate.now(ZoneOffset.UTC).minusDays(3);
        spark.sql("DROP TABLE IF EXISTS " + bronze.fqn());
        spark.sql("CREATE TABLE " + bronze.fqn() + " ("
                + "order_id STRING, user_id STRING, merchant_id STRING, category STRING,"
                + "amount DECIMAL(12,2), currency STRING, status STRING, event_time TIMESTAMP,"
                + "ingest_time TIMESTAMP, source_file STRING, run_id STRING)"
                + " USING iceberg PARTITIONED BY (days(event_time))");
        spark.sql("INSERT INTO " + bronze.fqn() + " VALUES ('OLD-1','U1','M1','3C',"
                + " CAST(9.00 AS DECIMAL(12,2)), 'CNY', 'PAID',"
                + " TIMESTAMP '" + day + " 10:00:00', current_timestamp(),"
                + " 'file:/landing/orders/dt=" + day + "/part-00000.parquet', 'run-old')");

        new FixtureSourceJob().run(spark, platformConfig,
                Args.parse(new String[]{"--days", "1", "--orders-per-day", "5"}));
        new IngestJob().run(spark, platformConfig,
                Args.parse(new String[]{"--days", "1", "--run-id", "run-source-dt-backfill"}));

        Row row = spark.sql("SELECT source_dt FROM " + bronze.fqn()
                + " WHERE order_id = 'OLD-1'").head();
        assertEquals(java.sql.Date.valueOf(day), row.getDate(0),
                "历史行应能从 source_file 的 /dt= 段回填出 source_dt");
        assertEquals(0L, spark.table(bronze.fqn()).filter("source_dt IS NULL").count(),
                "回填后不应再有无法归属落地区日的行");
    }

    @Test
    @Order(14)
    void 渠道列迁移追加在末尾以兼容HiveMetastore() {
        TableRef probe = TableRef.of(platformConfig.catalogName(), platformConfig.database(), "gold_channel_probe");
        spark.sql("DROP TABLE IF EXISTS " + probe.fqn());
        spark.sql("CREATE TABLE " + probe.fqn() + " (dt DATE, merchant_id STRING, category STRING, order_cnt BIGINT)"
                + " USING iceberg PARTITIONED BY (dt)");
        try {
            // 与 V14__gold_add_channel.sql 相同：只追加到末尾，不动已有列的位置
            spark.sql(Migrations.addGoldChannel(platformConfig).replace(gold.fqn(), probe.fqn()));
            List<String> columns = List.of(spark.table(probe.fqn()).columns());
            assertEquals(List.of("dt", "merchant_id", "category", "order_cnt", "channel"), columns,
                    "迁移只能追加列，已有列位置不能移动（Hive Metastore alter_table 会拒绝）: " + columns);
        } finally {
            spark.sql("DROP TABLE IF EXISTS " + probe.fqn());
        }
    }
}
