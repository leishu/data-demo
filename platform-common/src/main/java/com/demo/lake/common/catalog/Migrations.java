package com.demo.lake.common.catalog;

import com.demo.lake.common.config.PlatformConfig;
import lombok.experimental.UtilityClass;
import com.demo.lake.common.sql.SqlResources;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 存量表结构迁移 SQL（Spark SQL / Iceberg 语法）。
 *
 * <p>语句文本放在 classpath 的 {@code sql/migrate/} 下，按 V1/V2 编号。
 * 本类只负责绑定表名、组装缺失列，以及把「列是否已存在 / 是否有旧行要回填」的判断
 * 留给调用方（InitJob / EvolveJob / IngestJob）——SQL 文件里不放控制流。</p>
 */
@UtilityClass
public final class Migrations {

    /** 支持按列名取到对应的列定义片段，避免把 DDL 片段重新写回 Java。 */
    private static final Map<String, String> COLUMN_FRAGMENTS = new LinkedHashMap<>();

    static {
        COLUMN_FRAGMENTS.put("started_ms", SqlResources.MIGRATE_COL_STARTED_MS);
        COLUMN_FRAGMENTS.put("finished_ms", SqlResources.MIGRATE_COL_FINISHED_MS);
        COLUMN_FRAGMENTS.put("logical_date", SqlResources.MIGRATE_COL_LOGICAL_DATE);
        COLUMN_FRAGMENTS.put("run_kind", SqlResources.MIGRATE_COL_RUN_KIND);
        COLUMN_FRAGMENTS.put("failure_class", SqlResources.MIGRATE_COL_FAILURE_CLASS);
        COLUMN_FRAGMENTS.put("run_seq", SqlResources.MIGRATE_COL_RUN_SEQ);
    }

    /** 取迁移用的列定义（不含前后逗号，由调用方 join）。列名未在注册表中时直接报错。 */
    public static String columnDefinition(String column) {
        String resource = COLUMN_FRAGMENTS.get(column);
        if (resource == null) {
            throw new IllegalArgumentException("未知的迁移列定义: " + column);
        }
        return SqlScript.readResource(resource).trim();
    }

    /**
     * ops.dq_results 的 logical_date 列定义。
     *
     * <p>不走 {@link #columnDefinition(String)}：同名不同表，注释不一样
     * （dq_results 没有 run_kind，不能沿用 batch_runs 那句「与 run_kind 一起做唯一约束」），
     * 按列名查注册表只能取到其中一份。</p>
     */
    public static String dqResultsLogicalDate() {
        return SqlScript.readResource(SqlResources.MIGRATE_COL_DQ_LOGICAL_DATE).trim();
    }

    /** V10：ops.data_readiness 补库存扫描列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addReadinessScanColumns(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        vars.put("data_readiness_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS).fqn());
        return one(SqlResources.MIGRATE_DATA_READINESS_ADD_SCAN_COLUMNS, vars);
    }

    /**
     * ops.data_readiness 的库存扫描列定义（按表取，不进通用注册表）。
     *
     * <p>四列只属于 data_readiness：bytes / arrived_ms / arrival_basis / check_kind 的注释
     * 与引擎无关，是这条管道的专属口径；走 {@link #columnDefinition(String)} 会因未注册直接
     * 抛 IllegalArgumentException。示意写法与 {@link #dqResultsLogicalDate()} 一致。</p>
     */
    public static String readinessColumnDefinition(String column) {
        String resource = switch (column) {
            case "check_kind" -> SqlResources.MIGRATE_COL_READINESS_CHECK_KIND;
            case "bytes" -> SqlResources.MIGRATE_COL_READINESS_BYTES;
            case "arrived_ms" -> SqlResources.MIGRATE_COL_READINESS_ARRIVED_MS;
            case "arrival_basis" -> SqlResources.MIGRATE_COL_READINESS_ARRIVAL_BASIS;
            default -> throw new IllegalArgumentException("未知的 data_readiness 迁移列: " + column);
        };
        return SqlScript.readResource(resource).trim();
    }

    /** V1a：只补实际缺失的列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addBatchRunsEpochColumns(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        return one(SqlResources.MIGRATE_BATCH_RUNS_ADD, vars);
    }

    /** V1b：按 UTC 墙钟回填旧行的 epoch 列，只更新仍为 NULL 的行，可重复执行。 */
    public static String backfillBatchRunsEpoch(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_BATCH_RUNS_BACKFILL, vars(platformConfig));
    }

    /** V2a：silver 加 channel 列（纯元数据变更）。 */
    public static String addSilverChannel(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_SILVER_ADD_CHANNEL, vars(platformConfig));
    }

    /** V2b：回填 channel，CoW 会重写受影响的数据文件。 */
    public static String backfillSilverChannel(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_SILVER_BACKFILL_CHANNEL, vars(platformConfig));
    }

    /** V14：gold 加 channel 列（纯元数据变更）；历史分区需重跑 transform 重算。 */
    public static String addGoldChannel(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_GOLD_ADD_CHANNEL, vars(platformConfig));
    }

    /** V3：bronze 补 run_id 列（加列前的历史行由 IngestJob 删除）。 */
    public static String addBronzeRunId(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_BRONZE_ADD_RUN_ID, vars(platformConfig));
    }

    /** V9：bronze 补 source_dt 列（上游落地日，纯元数据变更，历史行由 V9b 回填）。 */
    public static String addBronzeSourceDt(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_BRONZE_ADD_SOURCE_DT, vars(platformConfig));
    }

    /**
     * V9b：从 source_file 回填历史行的 source_dt，只更新仍为 NULL 的行，可重复执行。
     * CoW 下会重写受影响的数据文件；解析不出 dt= 段的旧行保持 NULL，由入湖账单独显示。
     */
    public static String backfillBronzeSourceDt(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_BRONZE_BACKFILL_SOURCE_DT, vars(platformConfig));
    }

    /** V5：ops.batch_runs 补逻辑日与运行类型列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addBatchRunsRunMeta(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        return one(SqlResources.MIGRATE_BATCH_RUNS_ADD_RUN_META, vars);
    }

    /** V6：ops.batch_runs 补失败分级列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addBatchRunsFailureClass(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        return one(SqlResources.MIGRATE_BATCH_RUNS_ADD_FAILURE_CLASS, vars);
    }

    /** V7：ops.batch_runs 补运行序号列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addBatchRunsRunSeq(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        return one(SqlResources.MIGRATE_BATCH_RUNS_ADD_RUN_SEQ, vars);
    }

    /** V8：ops.dq_results 补逻辑日列；missingColumns 为空时调用方不应执行本语句。 */
    public static String addDqResultsLogicalDate(PlatformConfig platformConfig, List<String> missingColumns) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", String.join(", ", missingColumns));
        vars.put("dq_results_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DQ_RESULTS).fqn());
        return one(SqlResources.MIGRATE_DQ_RESULTS_ADD_LOGICAL_DATE, vars);
    }

    /** V4：bronze 按上游新增列自动加列；columnDefinitions 每项形如 {@code `col` TYPE}。 */
    public static String addBronzeColumns(PlatformConfig platformConfig, String columnDefinitions) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("columns", columnDefinitions);
        return one(SqlResources.MIGRATE_BRONZE_ADD_COLUMNS, vars);
    }

    /**
     * V11：silver 增加 dt 身份分区（分区演进，纯元数据变更）。
     *
     * <p>不是列变更：重复执行会抛 {@code Cannot add redundant partition field}，
     * 所以调用方必须先读 {@code SHOW CREATE TABLE} 用
     * {@link TablePartitioning#hasField} 判断（InitJob 的 prepareSilverPartition）。</p>
     */
    public static String addSilverDtPartition(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_SILVER_ADD_DT_PARTITION, vars(platformConfig));
    }

    /** V12：bronze 增加 source_dt 身份分区（同上，幂等性由调用方的分区 spec 判断保证）。 */
    public static String addBronzeSourceDtPartition(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_BRONZE_ADD_SOURCE_DT_PARTITION, vars(platformConfig));
    }

    /**
     * V13：把老表 ops.layer_progress 的首次完成记录搬进 ops.layer_writes。
     * 调用方只在 layer_writes 为空时执行一次；新写入器不再写老表。
     */
    public static String migrateLayerProgressToWrites(PlatformConfig platformConfig) {
        return one(SqlResources.MIGRATE_LAYER_PROGRESS_TO_WRITES, vars(platformConfig));
    }

    private static Map<String, String> vars(PlatformConfig platformConfig) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("batch_runs_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS).fqn());
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("silver_table", TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        vars.put("gold_table", TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn());
        vars.put("layer_progress_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS).fqn());
        vars.put("layer_writes_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES).fqn());
        return vars;
    }

    private static String one(String resource, Map<String, String> vars) {
        List<String> statements = SqlScript.split(SqlTemplate.renderResource(resource, vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("迁移 SQL 模板应只有一条语句: " + resource);
        }
        // 同上：模板注释不进 spark.sql()
        return SqlScript.stripComments(statements.get(0)).trim();
    }
}
