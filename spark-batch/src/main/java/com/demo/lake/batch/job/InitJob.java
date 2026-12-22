package com.demo.lake.batch.job;

import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.cli.Args;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.catalog.TablePartitioning;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlScript;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

/** 建库建表：ODS / DWD / ADS 三层。幂等，可重复执行 */
public class InitJob implements LakeJob {

    private static final String SHOW_TABLES = "SHOW TABLES IN %s.%s";

    @Override
    public String name() {
        return LakeJobs.INIT;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        System.out.println("[init] catalog=" + platformConfig.catalogName() + " database=" + platformConfig.database()
                + " warehouse=" + platformConfig.warehouse());

        for (String ddl : LakeTables.all(platformConfig)) {
            System.out.println("  DDL> " + SqlScript.oneLine(ddl, 110));
            spark.sql(ddl);
        }
        // CREATE TABLE IF NOT EXISTS 不会改老表结构：新增列单独补
        prepareBatchRuns(spark, platformConfig);
        prepareDqResults(spark, platformConfig);
        prepareReadiness(spark, platformConfig);
        prepareLayerWrites(spark, platformConfig);
        prepareGold(spark, platformConfig);
        // 分区演进同理：老表的分区 spec 不会因为 DDL 改了而跟着变
        prepareSilverPartition(spark, platformConfig);
        prepareBronzePartition(spark, platformConfig);

        System.out.println("[init] 当前库表：");
        spark.sql(String.format(SHOW_TABLES, platformConfig.catalogName(), platformConfig.database())).show(false);
    }

    /**
     * 老表升级：时间的权威表示从「UTC 墙钟 timestamp」改成「epoch 毫秒 bigint」。
     * 先 ADD COLUMNS（纯元数据），再把旧行的 epoch 按 UTC 墙钟回填——
     * 会话时区在 PlatformConfig 里钉死为 UTC，所以 unix_millis 的解释是无歧义的。
     */
    private void prepareBatchRuns(SparkSession spark, PlatformConfig platformConfig) {
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        if (!spark.catalog().tableExists(table.fqn())) {
            return; // 表还没建：上面的 CREATE TABLE 已经是最新结构
        }
        List<String> columns = Arrays.asList(spark.table(table.fqn()).columns());
        List<String> missing = new ArrayList<>();
        if (!columns.contains("started_ms")) {
            missing.add(Migrations.columnDefinition("started_ms"));
        }
        if (!columns.contains("finished_ms")) {
            missing.add(Migrations.columnDefinition("finished_ms"));
        }
        if (!missing.isEmpty()) {
            System.out.println("[init] ops.batch_runs 缺少 epoch 时间列，ADD COLUMNS: " + missing);
            spark.sql(Migrations.addBatchRunsEpochColumns(platformConfig, missing));
        }
        long legacy = spark.table(table.fqn()).filter("started_ms IS NULL OR finished_ms IS NULL").count();
        if (legacy > 0) {
            System.out.println("[init] 回填旧运行记录的时间列 " + legacy + " 行（按 UTC 墙钟解释旧 timestamp）");
            spark.sql(Migrations.backfillBatchRunsEpoch(platformConfig));
        }
        // G02/G03：逻辑日、运行类型、失败分级、运行序号列
        addColumnsIfMissing(spark, platformConfig, columns,
                Migrations::addBatchRunsRunMeta, "ops.batch_runs", "logical_date", "run_kind");
        addColumnsIfMissing(spark, platformConfig, columns,
                Migrations::addBatchRunsFailureClass, "ops.batch_runs", "failure_class");
        addColumnsIfMissing(spark, platformConfig, columns,
                Migrations::addBatchRunsRunSeq, "ops.batch_runs", "run_seq");
    }

    /** G02 PR3：老表的 dq_results 补逻辑日列，新表已由基表 DDL 带上。 */
    private void prepareDqResults(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DQ_RESULTS);
        if (!spark.catalog().tableExists(table.fqn())) {
            return;
        }
        List<String> columns = Arrays.asList(spark.table(table.fqn()).columns());
        if (columns.contains("logical_date")) {
            return;
        }
        // 列定义按表取：dq_results.logical_date 与 batch_runs.logical_date 同名不同注释
        applyColumns(spark, platformConfig, Migrations::addDqResultsLogicalDate, "ops.dq_results",
                List.of(Migrations.dqResultsLogicalDate()));
    }

    /**
     * G03 PR3：老表的 data_readiness 补库存扫描列，新表已由基表 DDL 带上。
     *
     * <p>四列只属于这张表（注释与 batch_runs 的通用列不是一个口径），走
     * {@link Migrations#readinessColumnDefinition} 按表取定义，不能经通用列注册表。</p>
     */
    private void prepareReadiness(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        if (!spark.catalog().tableExists(table.fqn())) {
            return;
        }
        List<String> columns = Arrays.asList(spark.table(table.fqn()).columns());
        List<String> missing = new ArrayList<>();
        for (String col : List.of("check_kind", "bytes", "arrived_ms", "arrival_basis")) {
            if (!columns.contains(col)) {
                missing.add(Migrations.readinessColumnDefinition(col));
            }
        }
        applyColumns(spark, platformConfig, Migrations::addReadinessScanColumns, "ops.data_readiness", missing);
    }

    /**
     * V13：老仓库把 {@code ops.layer_progress} 的首次完成记录搬进新的 append-only 账本
     * {@code ops.layer_writes}。只在账本为空且老表有行时执行一次；新写入器不再写老表。
     */
    private void prepareLayerWrites(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef writes = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES);
        TableRef legacy = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS);
        if (!spark.catalog().tableExists(writes.fqn()) || !spark.catalog().tableExists(legacy.fqn())) {
            return;
        }
        if (spark.table(writes.fqn()).count() > 0) {
            return;
        }
        long legacyRows = spark.table(legacy.fqn()).count();
        if (legacyRows == 0) {
            return;
        }
        System.out.println("[init] 从 ops.layer_progress 迁移 " + legacyRows
                + " 条首次完成记录到 ops.layer_writes（V13）");
        spark.sql(Migrations.migrateLayerProgressToWrites(platformConfig));
    }

    /**
     * 老表升级：gold 补 channel 列（V14，纯元数据变更）。历史分区的 channel 为 NULL，
     * 需重跑 transform 重算——gold 是聚合表，不能仅靠 UPDATE 拆分渠道。
     */
    private void prepareGold(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef table = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        if (!spark.catalog().tableExists(table.fqn())) {
            return;
        }
        List<String> columns = Arrays.asList(spark.table(table.fqn()).columns());
        if (columns.contains("channel")) {
            return;
        }
        System.out.println("[init] gold_daily_revenue 缺少 channel 列，ADD COLUMNS（V14；历史分区需重跑 transform 重算）");
        spark.sql(Migrations.addGoldChannel(platformConfig));
    }

    /**
     * 按实际缺失的列补 ADD COLUMNS；列已存在时跳过，幂等可重跑。
     *
     * <p>迁移模板由调用方按列组传进来，而不是在方法里按列名 if/else 猜：
     * 每加一组列都要改这段判断的话，迟早有人漏改、让新列走错模板。</p>
     */
    private void addColumnsIfMissing(
            SparkSession spark,
            PlatformConfig platformConfig,
            List<String> existingColumns,
            BiFunction<PlatformConfig, List<String>, String> renderMigration,
            String table,
            String... expectedColumns) {
        List<String> missing = new ArrayList<>();
        for (String col : expectedColumns) {
            if (!existingColumns.contains(col)) {
                missing.add(Migrations.columnDefinition(col));
            }
        }
        applyColumns(spark, platformConfig, renderMigration, table, missing);
    }

    /** P2：silver 补 dt 身份分区，让「按业务日」的聚合（管道日历）能裁剪。 */
    private void prepareSilverPartition(
            SparkSession spark,
            PlatformConfig platformConfig) {
        applyPartitionField(spark, platformConfig,
                TableRef.of(platformConfig, LakeTables.SILVER_ORDERS), "dt",
                Migrations::addSilverDtPartition);
    }

    /** P2：bronze 补 source_dt 身份分区，让按投递日的入湖账能裁剪。 */
    private void prepareBronzePartition(
            SparkSession spark,
            PlatformConfig platformConfig) {
        applyPartitionField(spark, platformConfig,
                TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS), "source_dt",
                Migrations::addBronzeSourceDtPartition);
    }

    /**
     * 分区演进：spec 里还没有 {@code field} 时执行 ADD PARTITION FIELD。
     *
     * <p>两个前提都在这里：</p>
     * <ol>
     *   <li>「有没有这个字段」只能从 {@code SHOW CREATE TABLE} 读——V2 表没有 spec 查询接口，
     *       而 {@code ADD PARTITION FIELD} 不是幂等的（重复执行抛
     *       {@code Cannot add redundant partition field}），见 {@link TablePartitioning}。</li>
     *   <li>并发执行（两个 init 同时跑）仍可能撞上，所以失败后重读一次元数据：
     *       字段已经在就视为成功，不让一次正常的重复执行把 init 判失败。</li>
     * </ol>
     *
     * <p>新旧 spec 并存：老数据文件保持老 layout，读结果不变，只是它们不参与新字段的裁剪——
     * 由 maintain 的文件重写逐步收敛，不需要重写整表。</p>
     */
    private void applyPartitionField(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef table,
            String field,
            Function<PlatformConfig, String> migration) {
        if (!spark.catalog().tableExists(table.fqn())) {
            return; // 表还没建：上面的 CREATE TABLE 已按最新 DDL 带上分区字段
        }
        if (TablePartitioning.hasField(showCreateTable(spark, table), field)) {
            return;
        }
        // 分区字段必须建在一个已存在的列上：Iceberg 的 ADD PARTITION FIELD 找不到源列会直接抛错。
        // 老仓库的 bronze 可能还没跑过 ingest（source_dt 是 IngestJob 补的列，见 V9/V9b），
        // 这时跳过而不是让 init 失败——列补上之后的下一次 init 会再演进一次。
        if (!Arrays.asList(spark.table(table.fqn()).columns()).contains(field)) {
            System.out.println("[init] " + table.fqn() + " 还没有 " + field
                    + " 列，跳过分区演进（补列复跑一次 init 即可）");
            return;
        }
        System.out.println("[init] " + table.fqn() + " 缺少 " + field
                + " 分区字段，ADD PARTITION FIELD（分区演进，仅元数据变更）");
        try {
            spark.sql(migration.apply(platformConfig));
        } catch (RuntimeException e) {
            spark.catalog().refreshTable(table.fqn());
            if (TablePartitioning.hasField(showCreateTable(spark, table), field)) {
                System.out.println("[init] " + table.fqn() + " 已被另一实例补上 " + field + " 分区，跳过");
                return;
            }
            throw e;
        }
        spark.catalog().refreshTable(table.fqn());
    }

    /** {@code SHOW CREATE TABLE} 的多行结果拼成一段文本（分区子句解析只在 TablePartitioning 里做）。 */
    private static String showCreateTable(SparkSession spark, TableRef table) {
        StringBuilder ddl = new StringBuilder();
        for (Row row : spark.sql("SHOW CREATE TABLE " + table.fqn()).collectAsList()) {
            ddl.append(row.getString(0)).append('\n');
        }
        return ddl.toString();
    }

    /** 列定义已就绪时执行 ADD COLUMNS；列定义可以来自列名注册表，也可以由调用方按表给出。 */
    private void applyColumns(
            SparkSession spark,
            PlatformConfig platformConfig,
            BiFunction<PlatformConfig, List<String>, String> renderMigration,
            String table,
            List<String> missing) {
        if (missing.isEmpty()) {
            return;
        }
        System.out.println("[init] " + table + " 缺少列，ADD COLUMNS: " + missing);
        spark.sql(renderMigration.apply(platformConfig, missing));
    }
}
