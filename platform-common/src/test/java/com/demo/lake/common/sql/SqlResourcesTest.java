package com.demo.lake.common.sql;

import com.demo.lake.common.catalog.IngestSql;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.LakeViews;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.catalog.TablePartitioning;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.governance.MaskingCatalog;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 外置 SQL 模板的守卫：模板拼错、占位符写错、表名与 Java 常量漂移都会在这里挂掉。 */
class SqlResourcesTest {

    private static PlatformConfig platformConfig() {
        return PlatformConfig.load();
    }

    /** 覆盖所有模板可能用到的占位符；值本身不重要，这里只校验结构。 */
    private static Map<String, String> allVars(PlatformConfig platformConfig) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("table_properties", "'format-version' = '2'");
        vars.put("days", "7");
        vars.put("event_time_filter", "event_time >= CURRENT_DATE() - INTERVAL 7 DAYS");
        vars.put("matched_condition", "s.event_time > t.event_time");
        vars.put("gold_filter", "status <> 'CANCELLED'");
        vars.put("gold_partition", "");
        vars.put("gold_columns", "dt, merchant_id");
        vars.put("gold_select", "dt, merchant_id,");
        vars.put("gold_day", "DATE '2026-12-01'");
        vars.put("touched_filter", "");
        vars.put("quality_where", "");
        vars.put("range_where", "");
        vars.put("range_and", "");
        vars.put("range_prefix", "");
        vars.put("range_label", "'all'");
        vars.put("threshold", "1.0");
        vars.put("status_domain", "'PAID', 'REFUNDED', 'CANCELLED'");
        vars.put("category_domain", "'3C'");
        vars.put("currency_domain", "'CNY'");
        vars.put("quality_detail_filter", "order_id IS NOT NULL");
        vars.put("dq_results_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DQ_RESULTS).fqn());
        vars.put("data_readiness_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS).fqn());
        vars.put("columns", "started_ms BIGINT, finished_ms BIGINT");
        vars.put("expressions", "order_id, event_time");
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("silver_table", TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        vars.put("gold_table", TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn());
        vars.put("batch_runs_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS).fqn());
        vars.put("layer_progress_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS).fqn());
        vars.put("layer_writes_table",
                TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES).fqn());
        return vars;
    }

    @Test
    void everyRegisteredTemplateLoadsWithoutUnresolvedPlaceholders() {
        Map<String, String> vars = allVars(platformConfig());
        for (String resource : SqlResources.all()) {
            String rendered = SqlTemplate.renderResource(resource, vars);
            assertFalse(rendered.trim().isEmpty(), resource + " 渲染结果为空");
            assertFalse(SqlTemplate.hasUnresolved(rendered),
                    resource + " 残留未解析占位符: " + SqlScript.oneLine(rendered, 120));
            if (!SqlResources.isFragment(resource)) {
                assertFalse(SqlScript.split(rendered).isEmpty(), resource + " 没有可执行语句");
            }
        }
    }

    /**
     * 基表 DDL 必须覆盖 {@code RunRecordWriter} 显式写入的全部列。
     *
     * <p>Iceberg 的 {@code append()} 不做列匹配：DDL 少一列，归档写入就会以
     * {@code INSERT_COLUMN_ARITY_MISMATCH} 失败，而且异常被旁路吞掉、作业仍显示成功。
     * 新装环境不会跑 V5/V6 迁移，所以这些列必须同时出现在基表 DDL 里。</p>
     */
    @Test
    void batchRunsDdlContainsColumnsWrittenByRunRecordWriter() {
        String rendered = SqlTemplate.renderResource(
                SqlResources.DDL_BATCH_RUNS, allVars(platformConfig()));
        List<String> required = List.of(
                "run_id", "job", "command", "status", "exit_code",
                "started_at", "finished_at", "duration_ms", "log_file", "message",
                "started_ms", "finished_ms", "logical_date", "run_kind", "failure_class", "run_seq");
        for (String column : required) {
            assertTrue(rendered.contains(column),
                    "ops.batch_runs 基表 DDL 缺少 RunRecordWriter 会写的列: " + column);
        }
    }

    @Test
    void ddlRenderingKeepsTableNamesAndPropertyDifferences() {
        PlatformConfig platformConfig = platformConfig();
        List<String> ddl = LakeTables.all(platformConfig);
        assertEquals(12, ddl.size()); // 2 建库 + 10 建表（业务 3 + ops 7）
        for (String stmt : ddl) {
            assertFalse(SqlTemplate.hasUnresolved(stmt), "DDL 残留占位符: " + stmt);
        }
        // 00_databases.sql 里有两条建库语句，表从索引 2 开始
        assertTrue(ddl.get(0).contains("CREATE DATABASE"));
        assertTrue(ddl.get(1).contains("CREATE DATABASE"));
        assertTrue(ddl.get(2).contains(LakeTables.BRONZE_ORDERS));
        assertTrue(ddl.get(3).contains(LakeTables.SILVER_ORDERS));
        assertTrue(ddl.get(4).contains(LakeTables.GOLD_DAILY_REVENUE));
        assertTrue(ddl.get(5).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.BATCH_RUNS));
        assertTrue(ddl.get(6).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.DQ_RESULTS));
        assertTrue(ddl.get(7).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.LINEAGE_RUNS));
        assertTrue(ddl.get(8).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.RETENTION_AUDIT));
        assertTrue(ddl.get(9).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS));
        assertTrue(ddl.get(10).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.LAYER_PROGRESS));
        assertTrue(ddl.get(11).contains(LakeTables.OPS_SCHEMA + "." + LakeTables.LAYER_WRITES));

        // bronze/silver 有行级写入属性，gold/ops 没有
        assertTrue(ddl.get(2).contains("'write.merge.mode'"));
        assertTrue(ddl.get(3).contains("'write.delete.mode'"));
        assertFalse(ddl.get(4).contains("'write.merge.mode'"));
        assertFalse(ddl.get(5).contains("'write.delete.mode'"));
    }

    @Test
    void transformRenderingSubstitutesDaysAndTableNames() {
        PlatformConfig platformConfig = platformConfig();
        String merge = TransformSql.mergeBronzeIntoSilver(platformConfig, 7);
        assertTrue(merge.contains("INTERVAL 6 DAYS"));
        assertTrue(merge.contains("CURRENT_DATE() + INTERVAL 1 DAY"));
        assertTrue(merge.contains(TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn()));
        assertFalse(SqlTemplate.hasUnresolved(merge));
        // 回归：target 会被加列，MERGE 必须显式列，不能用依赖完整 schema 的 *
        assertFalse(merge.contains("UPDATE SET *"), "MERGE 不能用 UPDATE SET *");
        assertFalse(merge.contains("INSERT *"), "MERGE 不能用 INSERT *");
        assertTrue(merge.contains("WHEN NOT MATCHED THEN INSERT ("));

        String gold = TransformSql.rebuildGold(platformConfig);
        assertTrue(gold.contains(TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn()));
        assertFalse(SqlTemplate.hasUnresolved(gold));
        // 回归：INSERT OVERWRITE 必须带列列表，不能靠位置匹配（gold 加列后会挂）
        assertTrue(gold.contains("INSERT OVERWRITE "
                        + TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn() + " ("),
                "INSERT OVERWRITE 必须显式列列表");
    }

    /**
     * 基表 DDL 必须覆盖 {@code ReadinessWriter} 显式写入的全部 12 列。
     *
     * <p>Iceberg 的 {@code append()} 不做列匹配：DDL 少一列，AppendData 就会以
     * {@code INSERT_COLUMN_ARITY_MISMATCH} 失败。新装环境不跑 V10 迁移，
     * 所以新列必须直接进基表 DDL（readiness-scan 首跑不白等迁移）。</p>
     */
    @Test
    void dataReadinessDdlContainsColumnsWrittenByReadinessWriter() {
        String rendered = SqlTemplate.renderResource(
                SqlResources.DDL_DATA_READINESS, allVars(platformConfig()));
        List<String> required = List.of(
                "source", "logical_date", "ready", "reason", "file_count", "latest_event_time",
                "checked_ms", "run_id", "check_kind", "bytes", "arrived_ms", "arrival_basis");
        for (String column : required) {
            assertTrue(rendered.contains(column),
                    "ops.data_readiness 基表 DDL 缺少 ReadinessWriter 会写的列: " + column);
        }
    }

    /**
     * 首次完成记账老表（只读迁移源）：DDL 少一列，V13 搬运就会以 arity mismatch 失败。
     */
    @Test
    void layerProgressDdlContainsColumnsWrittenByLayerProgressWriter() {
        String rendered = SqlTemplate.renderResource(
                SqlResources.DDL_LAYER_PROGRESS, allVars(platformConfig()));
        List<String> required = List.of(
                "logical_date", "layer", "first_done_ms", "first_run_id", "recorded_ms");
        for (String column : required) {
            assertTrue(rendered.contains(column),
                    "ops.layer_progress 基表 DDL 缺少老写入器会写的列: " + column);
        }
    }

    /**
     * 写入账本同理：DDL 少一列，MERGE 的显式列清单就会以 arity mismatch 失败，
     * 而且失败只在记账侧（旁路，吞掉异常）——页面会安静地退回「最近写入」，很难追。
     */
    @Test
    void layerWritesDdlContainsColumnsWrittenByLayerWriteRecordWriter() {
        String rendered = SqlTemplate.renderResource(
                SqlResources.DDL_LAYER_WRITES, allVars(platformConfig()));
        List<String> required = List.of(
                "logical_date", "layer", "run_id", "written_ms", "first_done", "recorded_ms");
        for (String column : required) {
            assertTrue(rendered.contains(column),
                    "ops.layer_writes 基表 DDL 缺少 LayerWriteRecordWriter 会写的列: " + column);
        }
    }

    @Test
    void layerProgressMigrationRendersBothTableNames() {
        PlatformConfig platformConfig = platformConfig();
        String migration = Migrations.migrateLayerProgressToWrites(platformConfig);
        assertTrue(migration.contains("INSERT INTO "
                + TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES).fqn()));
        assertTrue(migration.contains("FROM "
                + TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS).fqn()));
        assertTrue(migration.contains("first_run_id"), migration);
        assertTrue(migration.contains("first_done_ms"), migration);
        assertFalse(SqlTemplate.hasUnresolved(migration), migration);
    }

    @Test
    void readinessMigrationRendersDedicatedColumnFragments() {
        PlatformConfig platformConfig = platformConfig();
        String add = Migrations.addReadinessScanColumns(platformConfig, List.of(
                Migrations.readinessColumnDefinition("check_kind"),
                Migrations.readinessColumnDefinition("bytes"),
                Migrations.readinessColumnDefinition("arrived_ms"),
                Migrations.readinessColumnDefinition("arrival_basis")));
        assertTrue(add.contains("ALTER TABLE " + TableRef.of(platformConfig.catalogName(),
                LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS).fqn() + " ADD COLUMNS"));
        assertTrue(add.contains("check_kind STRING"));
        assertTrue(add.contains("bytes BIGINT"));
        assertTrue(add.contains("arrival_basis STRING"));
        assertFalse(SqlTemplate.hasUnresolved(add));
        // 四列按表专用：字节数/到达时刻的注释与 batch_runs 的通用列不是一个口径，不该进注册表
        assertFalse(SqlTemplate.hasUnresolved(Migrations.readinessColumnDefinition("arrived_ms")));
    }

    /**
     * DDL 漂移守卫：基表 DDL 与 V10 迁移的四列必须逐字同定义。
     *
     * <p>挡的是"新环境建表缺列、老库升级正常"这种只在第一次部署时才炸的问题：
     * 基表少列，新仓库 {@code init} 建的表就不是 12 列，readiness-scan 首跑直接失败；
     * V10 少列，老库补完仍缺列。两处文本不必同名变量，但列的类型与注释必须严格一致。
     * 基表行是 {@code "  col      TYPE    COMMENT '...'"}（对齐空格），片段是单空格，
     * 比较时压缩空白；类型与注释的原文必须逐字相等。</p>
     */
    @Test
    void dataReadinessDdlAndV10ShareSameColumnDefinitions() {
        String ddl = SqlTemplate.renderResource(SqlResources.DDL_DATA_READINESS, allVars(platformConfig()));
        String normalized = ddl.replaceAll("\\s+", " ");
        for (String column : List.of("check_kind", "bytes", "arrived_ms", "arrival_basis")) {
            String fragment = Migrations.readinessColumnDefinition(column).replaceAll("\\s+", " ");
            assertTrue(normalized.contains(fragment),
                    "基表 DDL 与 V10 的列定义逐字漂移: " + column + " => " + fragment);
        }
    }

    @Test
    void viewTemplatesRenderMaskedColumnsAndRoleScopedMerchant() {
        PlatformConfig platformConfig = platformConfig();
        List<String> views = LakeViews.all(platformConfig);
        assertEquals(4, views.size(), "两张明细表 × 两档角色视图");
        for (String view : views) {
            assertTrue(view.startsWith("CREATE OR REPLACE VIEW"), view);
            assertFalse(SqlTemplate.hasUnresolved(view), "视图残留占位符: " + view);
        }

        String analyst = views.stream()
                .filter(v -> v.contains(LakeTables.SILVER_ORDERS_MASKED)).findFirst().orElseThrow();
        for (String column : MaskingCatalog.MASKED_COLUMNS) {
            assertTrue(analyst.contains("AS " + column), "视图缺少脱敏列 " + column);
        }
        assertTrue(analyst.contains("sha256(to_utf8(user_id))"));
        assertTrue(analyst.contains("AS amount"));
        assertFalse(analyst.contains("sha256(to_utf8(merchant_id))"), "analyst 视图应保留 merchant_id 明文");

        String restricted = views.stream()
                .filter(v -> v.contains(LakeTables.SILVER_ORDERS_RESTRICTED)).findFirst().orElseThrow();
        assertTrue(restricted.contains("sha256(to_utf8(merchant_id))"), "viewer 视图必须哈希 merchant_id");
    }

    @Test
    void migrationRenderingUsesRegisteredColumnFragments() {
        PlatformConfig platformConfig = platformConfig();
        String add = Migrations.addBatchRunsEpochColumns(platformConfig, Arrays.asList(
                Migrations.columnDefinition("started_ms"), Migrations.columnDefinition("finished_ms")));
        assertTrue(add.contains("started_ms BIGINT"));
        assertTrue(add.contains("finished_ms BIGINT"));
        assertTrue(add.contains(TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA,
                LakeTables.BATCH_RUNS).fqn()));
        assertFalse(SqlTemplate.hasUnresolved(add));

        assertTrue(Migrations.backfillBatchRunsEpoch(platformConfig).contains("unix_millis(started_at)"));
        assertTrue(Migrations.addSilverChannel(platformConfig).contains("ADD COLUMNS (channel STRING"));
        String goldChannel = Migrations.addGoldChannel(platformConfig);
        assertTrue(goldChannel.contains("ADD COLUMNS (channel STRING"), goldChannel);
        assertFalse(goldChannel.contains("AFTER "),
                "V14 不能把列插到中段：Hive Metastore 会按位置拒绝已有列类型变化: " + goldChannel);
        assertTrue(Migrations.backfillSilverChannel(platformConfig).contains("PMOD(HASH(user_id), 3)"));
        assertTrue(Migrations.addBronzeRunId(platformConfig).contains("ADD COLUMNS (run_id STRING"));
        assertTrue(Migrations.addBronzeColumns(platformConfig, "`channel` STRING")
                .contains("ADD COLUMNS (`channel` STRING)"));
    }

    @Test
    void dqLogicalDateFragmentIsNotBorrowedFromBatchRuns() {
        // 两张表都有 logical_date，但 dq_results 没有 run_kind：
        // 按列名查注册表会取到 batch_runs 的注释，把「唯一约束」写进 dq_results 的列注释里
        String dq = Migrations.dqResultsLogicalDate();
        assertTrue(dq.startsWith("logical_date DATE"), dq);
        assertTrue(dq.contains("质量检查覆盖的逻辑日"), dq);
        assertFalse(dq.contains("run_kind"), dq);
        assertFalse(dq.contains(";"), "列定义片段不能带分号");
        assertTrue(Migrations.columnDefinition("logical_date").contains("run_kind"),
                "batch_runs 的片段保持原语义");
    }

    @Test
    void ingestInsertRendersExplicitColumnsWithoutStar() {
        PlatformConfig platformConfig = platformConfig();
        String sql = IngestSql.insertBronze(platformConfig,
                List.of(SqlTemplate.quoteIdentifier("order_id"), SqlTemplate.quoteIdentifier("channel")),
                List.of(SqlTemplate.quoteIdentifier("order_id"), SqlTemplate.quoteIdentifier("channel")));
        assertTrue(sql.contains("INSERT INTO " + TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn()));
        assertTrue(sql.contains("(`order_id`, `channel`)"), sql);
        assertTrue(sql.contains("SELECT `order_id`, `channel` FROM raw_orders"), sql);
        assertFalse(sql.contains("*"), "入湖 INSERT 不能用 *");
        assertFalse(SqlTemplate.hasUnresolved(sql));
    }

    @Test
    void identifierQuotingEscapesBackticks() {
        assertEquals("`channel`", SqlTemplate.quoteIdentifier("channel"));
        assertEquals("`a``b`", SqlTemplate.quoteIdentifier("a`b"));
    }

    /**
     * P2 分区演进：基表 DDL 与 V11/V12 必须成对落地。
     *
     * <p>只有 DDL 时老库永不补齐分区（新库看起来正常）；只有迁移时新库第一步就没分区
     * （老库反而正常）。两种部署各自只坏一边，正是这种「只在第一次部署才炸」的问题。
     * 另外两条分区字段都不能退化成一条：{@code days(event_time)} 服务事件时间窗口的裁剪
     * （质量检查、bronze -> silver 的 MERGE），{@code source_dt} / {@code dt} 服务按日期聚合的裁剪
     * （入湖账、管道日历）。删掉任一条，就有一类查询退化为全表扫描。</p>
     */
    @Test
    void partitionEvolutionDeclaredInDdlAndMigrations() {
        PlatformConfig platformConfig = platformConfig();
        List<String> ddl = LakeTables.all(platformConfig);
        String bronze = ddl.stream().filter(s -> s.contains(LakeTables.BRONZE_ORDERS)).findFirst().orElseThrow();
        String silver = ddl.stream().filter(s -> s.contains(LakeTables.SILVER_ORDERS)).findFirst().orElseThrow();
        assertTrue(TablePartitioning.hasField(bronze, "source_dt"), bronze);
        assertTrue(TablePartitioning.hasField(bronze, "days(event_time)"), bronze);
        assertTrue(TablePartitioning.hasField(silver, "dt"), silver);
        assertTrue(TablePartitioning.hasField(silver, "days(event_time)"), silver);

        String silverMigration = Migrations.addSilverDtPartition(platformConfig);
        assertEquals("ALTER TABLE " + TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn()
                + " ADD PARTITION FIELD dt", silverMigration);
        String bronzeMigration = Migrations.addBronzeSourceDtPartition(platformConfig);
        assertEquals("ALTER TABLE " + TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn()
                + " ADD PARTITION FIELD source_dt", bronzeMigration);
        // 迁移语句不是列变更：ADDPARTITION FIELD 重复执行会抛 redundant partition field，
        // 所以幂等性由 InitJob 读 SHOW CREATE TABLE 判断，不能说「ADD COLUMNS 那样幂等」
        assertFalse(silverMigration.contains("ADD COLUMNS"), silverMigration);
    }
}
