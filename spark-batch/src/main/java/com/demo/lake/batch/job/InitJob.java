package com.demo.lake.batch.job;

import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.cli.Args;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlScript;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;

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
