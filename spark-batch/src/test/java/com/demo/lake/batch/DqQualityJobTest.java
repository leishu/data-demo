package com.demo.lake.batch;

import com.demo.lake.batch.job.QualityJob;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.common.quality.QualityScope;
import com.demo.lake.common.quality.QualitySql;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    private static final int CHECK_COUNT = QualityChecks.ALL.size();
    private static final int DAILY_CHECK_COUNT = (int) QualityChecks.ALL.stream()
            .filter(check -> check.scope() == QualityScope.DAY)
            .count();

    @Test
    @Order(1)
    void 干净数据下全部检查通过并落库() {
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-clean-run"});
        new QualityJob().run(spark, platformConfig, args);

        List<Row> rows = spark.sql("SELECT `check`, severity, observed, threshold FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run'").collectAsList();
        assertEquals(CHECK_COUNT, rows.size());
        for (Row row : rows) {
            assertTrue(row.getDouble(2) <= row.getDouble(3),
                    row.getString(0) + " 应通过: observed=" + row.getDouble(2));
        }

        // 日常模式逐日覆盖：DAY 项写 logical_date=有数据的那一天，行数波动保持全表口径（NULL）
        String day = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        long scoped = spark.sql("SELECT count(*) FROM " + results.fqn()
                + " WHERE run_id = 'dq-clean-run' AND logical_date = DATE '" + day + "'")
                .head().getLong(0);
        assertEquals(DAILY_CHECK_COUNT, scoped, "有 silver 数据的历史日应写出全部逐日检查");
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
            String sourceLayer = QualityChecks.get(row.getString(0)).source();
            TableRef source = switch (sourceLayer) {
                case "bronze" -> TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
                case "silver" -> TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
                case "gold" -> TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
                default -> throw new IllegalStateException("未知检查来源: " + sourceLayer);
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
        List<String> failedNames = failed.stream().map(row -> row.getString(0)).toList();
        assertTrue(failedNames.size() >= 2, "注入脏数据后至少应命中唯一性与金额范围: " + failedNames);
        for (Row row : failed) {
            assertEquals("ERROR", row.getString(1), row.getString(0) + " 必须是 ERROR 级别才能阻断作业");
        }
        assertTrue(failedNames.contains("silver_gold_reconcile"),
                "注入行进了 silver 但 gold 未重算，跨层金额对账应报 ERROR: " + failedNames);
        // 两侧都有数据时 observed = abs(silver − gold) / gold（170 vs 200 → 0.15），不能被哨兵 0.1 压平
        Row silverGold = spark.sql("SELECT observed, detail FROM " + results.fqn()
                + " WHERE run_id = 'dq-fault-run' AND `check` = 'silver_gold_reconcile'").head();
        assertEquals(0.15, silverGold.getDouble(0), 0.0001,
                "observed 应是真实相对偏差 0.15: " + silverGold.getString(1));
        assertTrue(silverGold.getString(1).contains("dt="), silverGold.getString(1));
        assertTrue(failed.stream().anyMatch(r -> "silver_unique".equals(r.getString(0))
                && r.getString(4).contains("DQ-DUP")), "唯一性失败应带上重复订单号证据");
        assertTrue(failed.stream().anyMatch(r -> "silver_amount_range".equals(r.getString(0))
                && r.getString(4).contains("DQ-NEG")), "金额范围失败应带上负金额订单号证据");
        assertTrue(failedNames.contains("silver_bronze_reconcile"),
                "脏数据进了 silver 但没进 bronze，对账应能发现: " + failedNames);

        // 还原现场：注入行留在共享会话里会污染后续回填用例（回填只针对昨天）
        spark.sql("DELETE FROM " + TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn()
                + " WHERE order_id IN ('DQ-DUP', 'DQ-NEG')");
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
        assertEquals(CHECK_COUNT, rows.size());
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
        assertEquals(CHECK_COUNT, spark.sql("SELECT count(*) FROM " + results.fqn()
                + " WHERE run_id = 'dq-empty-relaxed'").head().getLong(0));
    }

    @Test
    @Order(5)
    void 合法重投不触发跨层对账误报() {
        // 上游重投同一批：bronze 整批再叠一份（order_id 相同），silver MERGE 后仍是一行一单
        String day = "date_sub(current_date(), 1)";
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id) VALUES "
                + "('Q1','U1','M1','3C', CAST(100.00 AS DECIMAL(12,2)), 'CNY','PAID',"
                + " to_timestamp(concat(cast(" + day + " AS string), ' 10:00:00')),"
                + " current_timestamp(), 'f2', " + day + ", 'run-dq-replay')");
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));

        String yesterday = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-replay-run",
                "--logical-date", yesterday});
        new QualityJob().run(spark, platformConfig, args);

        Row reconcile = spark.sql("SELECT observed, threshold FROM " + results.fqn()
                + " WHERE run_id = 'dq-replay-run' AND `check` = 'silver_bronze_reconcile'").head();
        assertTrue(reconcile.getDouble(0) <= reconcile.getDouble(1),
                "去重键对账不应把合法重投当异常: observed=" + reconcile.getDouble(0));

        // 还原现场：重投行留在共享 bronze 里会让后续用例的 bronze_duplicate_rate 永远是 FAIL
        spark.sql("DELETE FROM " + bronze.fqn() + " WHERE run_id = 'run-dq-replay'");
    }

    @Test
    @Order(6)
    void 整天缺silver的bronze日也要被日常窗口检查到() {
        // 只看 silver 的窗口会漏掉这一天：bronze 有、silver 整天为空，08 的空侧哨兵应报 ERROR
        // 用两单而不是一单：设计公式 max(b/max(s,1), s/max(b,1)) 在 b=1/s=0 时是 1.0（不超 1.2）
        String twoDaysAgo = "date_sub(current_date(), 2)";
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        spark.sql("INSERT INTO " + bronze.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id) VALUES "
                + "('Q-ORPHAN1','U3','M1','3C', CAST(30.00 AS DECIMAL(12,2)), 'CNY','PAID',"
                + " to_timestamp(concat(cast(" + twoDaysAgo + " AS string), ' 10:00:00')),"
                + " current_timestamp(), 'f3', " + twoDaysAgo + ", 'run-dq-orphan'),"
                + "('Q-ORPHAN2','U4','M1','3C', CAST(40.00 AS DECIMAL(12,2)), 'CNY','PAID',"
                + " to_timestamp(concat(cast(" + twoDaysAgo + " AS string), ' 11:00:00')),"
                + " current_timestamp(), 'f3', " + twoDaysAgo + ", 'run-dq-orphan')");

        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-orphan-run"});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("数据质量检查失败"), failure.getMessage());

        String day = LocalDate.now(ZoneOffset.UTC).minusDays(2).toString();
        Row reconcile = spark.sql("SELECT observed, threshold, detail FROM " + results.fqn()
                + " WHERE run_id = 'dq-orphan-run' AND `check` = 'silver_bronze_reconcile'"
                + " AND logical_date = DATE '" + day + "'").head();
        assertTrue(reconcile.getDouble(0) > reconcile.getDouble(1),
                "silver 整天为空时 08 应报 ERROR: observed=" + reconcile.getDouble(0));
        assertTrue(reconcile.getString(2).contains("empty_side=silver"), reconcile.getString(2));
        assertTrue(reconcile.getString(2).contains("Q-ORPHAN1"),
                "detail 要带 bronze_only 的订单号样例: " + reconcile.getString(2));

        // 清理：不把孤儿行留在共享 bronze 表里给后续用例埋状态耦合
        spark.sql("DELETE FROM " + bronze.fqn() + " WHERE order_id IN ('Q-ORPHAN1', 'Q-ORPHAN2')");
    }

    @Test
    @Order(7)
    void 注入缺失行让跨层对账阻断() {
        String yesterday = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-missing-run",
                "--logical-date", yesterday, "--inject-missing-rows", "1"});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("数据质量检查失败"), failure.getMessage());

        List<Row> rows = spark.sql("SELECT observed, threshold, detail FROM " + results.fqn()
                + " WHERE run_id = 'dq-missing-run' AND `check` = 'silver_bronze_reconcile'")
                .collectAsList();
        assertEquals(1, rows.size());
        Row reconcile = rows.get(0);
        assertTrue(reconcile.getDouble(0) > reconcile.getDouble(1),
                "少了一半应超过阈值: observed=" + reconcile.getDouble(0));
        assertTrue(reconcile.getString(2).contains("silver_rows=1"),
                "证据要列出两侧计数: " + reconcile.getString(2));

        // 还原现场：silver 里被删的一行重新从 bronze 收敛回来，不把残留缺口带进后续用例
        spark.sql(TransformSql.mergeBronzeIntoSilver(platformConfig, 7));
        spark.sql(TransformSql.rebuildGold(platformConfig));
    }

    @Test
    @Order(8)
    void silver有数据但gold分区缺失时阻断() {
        String day = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        spark.sql("DELETE FROM " + gold.fqn() + " WHERE dt = DATE '" + day + "'");
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-gold-missing",
                "--logical-date", day});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("transform"), failure.getMessage());

        // 还原现场：把删掉的 gold 分区重建回去，不让后续用例依赖「Order 10 开头恰好会重建」
        spark.sql(TransformSql.rebuildGold(platformConfig));
    }

    @Test
    @Order(9)
    void 两日窗口的分布异常在真实Spark上可执行() {
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        // 2026-01-01：M1 占比 0.2；2026-01-02：M1 占比 0.8（四倍，超过阈值 3.0）
        spark.sql("INSERT INTO " + gold.fqn()
                + " (dt, merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue, updated_at) VALUES"
                + " (DATE '2026-01-01', 'M1', '3C', 1, 1, CAST(20.00 AS DECIMAL(12,2)), CAST(0.00 AS DECIMAL(12,2)),"
                + " CAST(20.00 AS DECIMAL(12,2)), current_timestamp()),"
                + " (DATE '2026-01-01', 'M2', '3C', 1, 1, CAST(80.00 AS DECIMAL(12,2)), CAST(0.00 AS DECIMAL(12,2)),"
                + " CAST(80.00 AS DECIMAL(12,2)), current_timestamp()),"
                + " (DATE '2026-01-02', 'M1', '3C', 1, 1, CAST(80.00 AS DECIMAL(12,2)), CAST(0.00 AS DECIMAL(12,2)),"
                + " CAST(80.00 AS DECIMAL(12,2)), current_timestamp()),"
                + " (DATE '2026-01-02', 'M2', '3C', 1, 1, CAST(20.00 AS DECIMAL(12,2)), CAST(0.00 AS DECIMAL(12,2)),"
                + " CAST(20.00 AS DECIMAL(12,2)), current_timestamp())");

        String sql = QualitySql.render(QualityChecks.GOLD_SHARE_ANOMALY, platformConfig,
                LogicalDateRange.ofDay(LocalDate.parse("2026-01-02")));
        Row row = spark.sql(sql).head();
        assertEquals(4.0, ((Number) row.get(0)).doubleValue(), 0.0001,
                "M1 占比从 0.2 变 0.8，倍数应为 4");
        assertEquals(3.0, ((Number) row.get(1)).doubleValue(), 0.0001);
        assertTrue(String.valueOf(row.get(2)).contains("M1"), String.valueOf(row.get(2)));

        // 清理构造的两天 gold 行，避免影响全表口径检查
        spark.sql("DELETE FROM " + gold.fqn()
                + " WHERE dt IN (DATE '2026-01-01', DATE '2026-01-02')");
    }

    @Test
    @Order(10)
    void 域完整性检查能给出失败证据且级别正确() {
        String yesterday = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        spark.sql("INSERT INTO " + silver.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, is_refund,"
                + " dt, event_time, updated_at) VALUES "
                + "('Q-BADSTATUS','U5','M1','3C', CAST(10.00 AS DECIMAL(12,2)), 'CNY','BROKEN', false,"
                + " DATE '" + yesterday + "', to_timestamp('" + yesterday + " 12:00:00'), current_timestamp()),"
                + "('Q-BADCAT','U6','M1','TOYS', CAST(20.00 AS DECIMAL(12,2)), 'USD','PAID', false,"
                + " DATE '" + yesterday + "', to_timestamp('" + yesterday + " 12:30:00'), current_timestamp()),"
                // 只错 currency、category 合法：单独验证 currency 分支的谓词没有丢
                + "('Q-BADCCY','U7','M1','3C', CAST(30.00 AS DECIMAL(12,2)), 'JPY','PAID', false,"
                + " DATE '" + yesterday + "', to_timestamp('" + yesterday + " 13:00:00'), current_timestamp())");
        // 上一个用例删掉了昨天的 gold 分区；重建 gold 同时让跨层对账看到新增的 silver 行
        spark.sql(TransformSql.rebuildGold(platformConfig));

        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-domain-run",
                "--logical-date", yesterday});
        BlockingJobException failure = assertThrows(BlockingJobException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("数据质量检查失败"), failure.getMessage());

        List<Row> rows = spark.sql("SELECT `check`, severity, observed, threshold, detail FROM " + results.fqn()
                + " WHERE run_id = 'dq-domain-run' AND `check` IN ('silver_status_domain', 'silver_lookup_domain')")
                .collectAsList();
        assertEquals(2, rows.size());
        Row status = rows.stream().filter(r -> "silver_status_domain".equals(r.getString(0))).findFirst().orElseThrow();
        assertEquals("ERROR", status.getString(1), "status 是封闭三态，必须是 ERROR");
        assertTrue(status.getDouble(2) > status.getDouble(3), "非法 status 应计数 > 0");
        assertTrue(status.getString(4).contains("BROKEN"), "证据要带非法取值: " + status.getString(4));

        Row lookup = rows.stream().filter(r -> "silver_lookup_domain".equals(r.getString(0))).findFirst().orElseThrow();
        assertEquals("WARN", lookup.getString(1), "品类/币种只观测不阻断");
        assertTrue(lookup.getDouble(2) > lookup.getDouble(3), "非法品类/币种应计数 > 0");
        assertTrue(lookup.getString(4).contains("TOYS"), "证据要带非法取值: " + lookup.getString(4));
        assertTrue(lookup.getString(4).contains("Q-BADCCY"),
                "只错 currency 的行必须被单独抓到（避免只测到 category 分支）: " + lookup.getString(4));

        spark.sql("DELETE FROM " + silver.fqn()
                + " WHERE order_id IN ('Q-BADSTATUS', 'Q-BADCAT', 'Q-BADCCY')");
        spark.sql(TransformSql.rebuildGold(platformConfig));
    }

    @Test
    @Order(11)
    void 注入开关与逻辑日不是昨天时被拒() {
        String twoDaysAgo = LocalDate.now(ZoneOffset.UTC).minusDays(2).toString();
        Args args = Args.parse(new String[]{"--job", LakeJobs.QUALITY, "--run-id", "dq-inject-guard",
                "--logical-date", twoDaysAgo, "--inject-faults"});
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new QualityJob().run(spark, platformConfig, args));
        assertTrue(failure.getMessage().contains("UTC 昨天"), failure.getMessage());
    }

    @Test
    @Order(12)
    void 金额对账的空侧与均空场景在真实Spark上可执行() {
        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        // 2026-02-01：silver 有、gold 无（gold=0 → 哨兵 threshold*100 = 0.1）
        // 2026-02-02：gold 有、silver 无（相对偏差 100/100 = 1.0）
        // 2026-02-03：两侧均空（observed = 0）
        spark.sql("INSERT INTO " + silver.fqn()
                + " (order_id, user_id, merchant_id, category, amount, currency, status, is_refund,"
                + " dt, event_time, updated_at) VALUES "
                + "('Q-EMPTYSILVER','U8','M1','3C', CAST(100.00 AS DECIMAL(12,2)), 'CNY','PAID', false,"
                + " DATE '2026-02-01', TIMESTAMP '2026-02-01 10:00:00', current_timestamp())");
        spark.sql("INSERT INTO " + gold.fqn()
                + " (dt, merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue, updated_at) VALUES"
                + " (DATE '2026-02-02', 'M1', '3C', 1, 1, CAST(100.00 AS DECIMAL(12,2)), CAST(0.00 AS DECIMAL(12,2)),"
                + " CAST(100.00 AS DECIMAL(12,2)), current_timestamp())");

        Row goldEmpty = spark.sql(QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, platformConfig,
                LogicalDateRange.ofDay(LocalDate.parse("2026-02-01")))).head();
        assertEquals(0.1, ((Number) goldEmpty.get(0)).doubleValue(), 0.0001,
                "gold=0 用同量纲哨兵 threshold*100: " + goldEmpty.get(2));
        assertTrue(String.valueOf(goldEmpty.get(2)).contains("empty_side=gold"), String.valueOf(goldEmpty.get(2)));
        assertTrue(String.valueOf(goldEmpty.get(2)).contains("dt=2026-02-01"), String.valueOf(goldEmpty.get(2)));

        Row silverEmpty = spark.sql(QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, platformConfig,
                LogicalDateRange.ofDay(LocalDate.parse("2026-02-02")))).head();
        assertEquals(1.0, ((Number) silverEmpty.get(0)).doubleValue(), 0.0001,
                "silver=0 / gold>0 时 observed 是真实相对偏差 1.0: " + silverEmpty.get(2));
        assertTrue(String.valueOf(silverEmpty.get(2)).contains("empty_side=silver"), String.valueOf(silverEmpty.get(2)));

        Row bothEmpty = spark.sql(QualitySql.render(QualityChecks.SILVER_GOLD_RECONCILE, platformConfig,
                LogicalDateRange.ofDay(LocalDate.parse("2026-02-03")))).head();
        assertEquals(0.0, ((Number) bothEmpty.get(0)).doubleValue(), 0.0001,
                "两侧均空时 observed = 0");
        assertFalse(String.valueOf(bothEmpty.get(2)).contains("empty_side"), String.valueOf(bothEmpty.get(2)));

        spark.sql("DELETE FROM " + silver.fqn() + " WHERE order_id = 'Q-EMPTYSILVER'");
        spark.sql("DELETE FROM " + gold.fqn() + " WHERE dt = DATE '2026-02-02'");
    }
}
