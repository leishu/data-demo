package com.demo.lake.batch;

import com.demo.lake.batch.job.QualityJob;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实建表 + 真实写入：干净数据下质量检查通过；注入重复单/负金额后检查写出失败证据并让作业失败。
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DqQualityJobTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef results;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_dq_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "dq-quality-test");
        results = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DQ_RESULTS);

        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        String day = "date_sub(current_date(), 1)";
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id) VALUES "
                + "('Q1','U1','M1','3C', CAST(100.00 AS DECIMAL(12,2)), 'CNY','PAID',"
                + " to_timestamp(concat(cast(" + day + " AS string), ' 10:00:00')),"
                + " current_timestamp(), 'f1', " + day + ", 'run-dq-fixture'),"
                + "('Q2','U2','M1','3C', CAST(100.00 AS DECIMAL(12,2)), 'CNY','REFUNDED',"
                + " to_timestamp(concat(cast(" + day + " AS string), ' 11:00:00')),"
                + " current_timestamp(), 'f1', " + day + ", 'run-dq-fixture')");
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));
        spark.sql(TransformSql.rebuildGold(platformConfig));
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    @Order(1)
    void 干净数据下七项检查全部通过并落库() {
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-clean-run"});
        new QualityJob().run(spark, platformConfig, args);

        List<Row> rows = spark.sql("SELECT `check`, severity, observed, threshold FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run'").collectAsList();
        assertEquals(7, rows.size());
        for (Row row : rows) {
            assertTrue(row.getDouble(2) <= row.getDouble(3),
                    row.getString(0) + " 应通过: observed=" + row.getDouble(2));
        }

        // 日常模式逐日覆盖：6 项检查写 logical_date=有数据的那一天，行数波动保持全表口径（NULL）
        String day = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        long scoped = spark.sql("SELECT count(*) FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run' AND logical_date = DATE '" + day + "'")
                .head().getLong(0);
        assertEquals(6L, scoped, "有 silver 数据的历史日应写出 6 项逐日检查");
        List<Row> global = spark.sql("SELECT `check`, logical_date FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run' AND logical_date IS NULL").collectAsList();
        assertEquals(1, global.size(), "只有相邻天比值是全表口径");
        assertEquals("gold_row_count", global.get(0).getString(0));
        long blankDay = spark.sql("SELECT count(*) FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run' AND logical_date = DATE '" + today + "'")
                .head().getLong(0);
        assertEquals(0L, blankDay, "没有 silver 数据的日子不应写假 PASS");

        // 证据要指向被检查来源表最近一次提交，不能是随机 max(snapshot_id)
        List<Row> snapshots = spark.sql("SELECT `check`, snapshot_id FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run'").collectAsList();
        for (Row row : snapshots) {
            TableRef source = switch (row.getString(0).split("_")[0]) {
                case "bronze" -> TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
                case "silver" -> TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
                case "gold" -> TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
                default -> throw new IllegalStateException("未知检查来源: " + row.getString(0));
            };
            assertEquals(SparkSnapshots.latestId(spark, source.fqn()), row.getString(1),
                    row.getString(0) + " 的快照应指向最近一次提交");
        }
    }

    @Test
    @Order(2)
    void 注入重复单和负金额后作业失败且结果表留下证据() {
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-fault-run",
                "--inject-faults"});
        // ERROR 项超标走 BlockingJobException：BatchApp 映射成退出码 4，调度器不重试并阻断下游
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("数据质量检查失败"), failure.getMessage());

        List<Row> failed = spark.sql("SELECT `check`, severity, observed, threshold, detail FROM "
                + results.fqn() + " WHERE run_id = 'dq-fault-run' AND observed > threshold").collectAsList();
        assertEquals(2, failed.size(), "重复单 + 负金额应各命中一项 ERROR");
        for (Row row : failed) {
            assertEquals("ERROR", row.getString(1));
        }
        assertTrue(failed.stream().anyMatch(r -> "silver_unique".equals(r.getString(0))
                && r.getString(4).contains("DQ-DUP")), "唯一性失败应带上重复订单号证据");
        assertTrue(failed.stream().anyMatch(r -> "silver_amount_range".equals(r.getString(0))
                && r.getString(4).contains("DQ-NEG")), "金额范围失败应带上负金额订单号证据");
    }

    @Test
    @Order(3)
    void 回填模式按日收窄并写出逻辑日() {
        String day = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-scoped-run",
                "--logical-date", day});
        new QualityJob().run(spark, platformConfig, args);

        List<Row> rows = spark.sql("SELECT `check`, observed, threshold, detail, logical_date FROM "
                + results.fqn() + " WHERE run_id = 'dq-scoped-run'").collectAsList();
        assertEquals(7, rows.size());
        for (Row row : rows) {
            assertEquals(LocalDate.parse(day).toString(), row.getDate(4).toString(),
                    row.getString(0) + " 应带上逻辑日列");
            assertTrue(row.getDouble(1) <= row.getDouble(2), row.getString(0) + " 应通过");
        }
        assertTrue(rows.stream().anyMatch(r -> "gold_row_count".equals(r.getString(0))
                && r.getString(3).contains("回填模式跳过")), "行数波动在回填模式应记跳过证据");
    }

    @Test
    @Order(4)
    void 空日默认阻断且allowEmptyDay放行() {
        String emptyDay = LocalDate.now(ZoneOffset.UTC).minusDays(30).toString();
        Args strict = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-empty-strict",
                "--logical-date", emptyDay});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, strict));
        assertTrue(failure.getMessage().contains("无数据"), failure.getMessage());

        Args relaxed = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-empty-relaxed",
                "--logical-date", emptyDay, "--allow-empty-day"});
        new QualityJob().run(spark, platformConfig, relaxed);
        assertEquals(7L, spark.sql("SELECT count(*) FROM " + results.fqn()
                + " WHERE run_id = 'dq-empty-relaxed'").head().getLong(0));
    }

    @Test
    @Order(5)
    void silver有数据但gold分区缺失时阻断() {
        String day = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        spark.sql("DELETE FROM " + gold.fqn() + " WHERE dt = DATE '" + day + "'");
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-gold-missing",
                "--logical-date", day});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("transform"), failure.getMessage());
    }
}
