package com.demo.lake.common.sql;

import lombok.experimental.UtilityClass;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * 外置 SQL 模板的注册表（单一事实源）。
 *
 * <p>资源放在 platform-common 的 classpath 下，Spark 作业、lake-adhoc 和单测拿到的是同一份。
 * 路径以 {@code _} 开头的文件是片段（如表属性、单个列定义），不能单独执行；
 * 其余文件每个都对应一条或多条可执行语句。</p>
 */
@UtilityClass
public final class SqlResources {

    public static final String DDL_DATABASES = "sql/ddl/00_databases.sql";
    public static final String DDL_BRONZE = "sql/ddl/10_bronze_orders.sql";
    public static final String DDL_SILVER = "sql/ddl/20_silver_orders.sql";
    public static final String DDL_GOLD = "sql/ddl/30_gold_daily_revenue.sql";
    public static final String DDL_BATCH_RUNS = "sql/ddl/40_ops_batch_runs.sql";
    public static final String DDL_DQ_RESULTS = "sql/ddl/50_ops_dq_results.sql";
    public static final String DDL_LINEAGE_RUNS = "sql/ddl/60_ops_lineage_runs.sql";
    public static final String DDL_RETENTION_AUDIT = "sql/ddl/70_ops_retention_audit.sql";
    public static final String DDL_DATA_READINESS = "sql/ddl/55_ops_data_readiness.sql";
    /** 老表：只保留首次完成（V13 会搬进 LAYER_WRITES，新写入器不再写它） */
    public static final String DDL_LAYER_PROGRESS = "sql/ddl/80_ops_layer_progress.sql";
    /** 写入账本：append-only，一行一次 (业务日, 层, 运行) 的实际写入 */
    public static final String DDL_LAYER_WRITES = "sql/ddl/85_ops_layer_writes.sql";

    public static final String VIEW_BRONZE_MASKED = "sql/view/10_bronze_orders_masked.sql";
    public static final String VIEW_BRONZE_RESTRICTED = "sql/view/11_bronze_orders_restricted.sql";
    public static final String VIEW_SILVER_MASKED = "sql/view/20_silver_orders_masked.sql";
    public static final String VIEW_SILVER_RESTRICTED = "sql/view/21_silver_orders_restricted.sql";

    public static final String PROPS_ROW_LEVEL = "sql/ddl/_properties_row_level.sql";
    public static final String PROPS_PLAIN = "sql/ddl/_properties_plain.sql";

    public static final String INGEST_BRONZE_INSERT = "sql/ingest/bronze_orders_insert.sql";
    public static final String INGEST_BRONZE_SOURCE_DT_ACCOUNTING =
            "sql/ingest/bronze_source_dt_accounting.sql";

    public static final String TRANSFORM_MERGE = "sql/transform/bronze_to_silver.sql";
    public static final String TRANSFORM_GOLD = "sql/transform/silver_to_gold.sql";
    public static final String TRANSFORM_DELETE_GOLD_DAY = "sql/transform/delete_gold_day.sql";

    public static final String MIGRATE_BATCH_RUNS_ADD = "sql/migrate/V1a__batch_runs_add_epoch.sql";
    public static final String MIGRATE_BATCH_RUNS_BACKFILL = "sql/migrate/V1b__batch_runs_backfill_epoch.sql";
    public static final String MIGRATE_COL_STARTED_MS = "sql/migrate/_col_started_ms.sql";
    public static final String MIGRATE_COL_FINISHED_MS = "sql/migrate/_col_finished_ms.sql";
    public static final String MIGRATE_SILVER_ADD_CHANNEL = "sql/migrate/V2a__silver_add_channel.sql";
    public static final String MIGRATE_SILVER_BACKFILL_CHANNEL = "sql/migrate/V2b__silver_backfill_channel.sql";
    public static final String MIGRATE_GOLD_ADD_CHANNEL = "sql/migrate/V14__gold_add_channel.sql";
    public static final String MIGRATE_BRONZE_ADD_RUN_ID = "sql/migrate/V3__bronze_add_run_id.sql";
    public static final String MIGRATE_BRONZE_ADD_COLUMNS = "sql/migrate/V4__bronze_add_columns.sql";
    public static final String MIGRATE_BATCH_RUNS_ADD_RUN_META = "sql/migrate/V5__ops_batch_runs_add_run_meta.sql";
    public static final String MIGRATE_BATCH_RUNS_ADD_FAILURE_CLASS = "sql/migrate/V6__ops_batch_runs_add_failure_class.sql";
    public static final String MIGRATE_BATCH_RUNS_ADD_RUN_SEQ = "sql/migrate/V7__ops_batch_runs_add_run_seq.sql";
    public static final String MIGRATE_DQ_RESULTS_ADD_LOGICAL_DATE =
            "sql/migrate/V8__ops_dq_results_add_logical_date.sql";
    public static final String MIGRATE_BRONZE_ADD_SOURCE_DT = "sql/migrate/V9__bronze_add_source_dt.sql";
    public static final String MIGRATE_BRONZE_BACKFILL_SOURCE_DT =
            "sql/migrate/V9b__bronze_backfill_source_dt.sql";
    public static final String MIGRATE_DATA_READINESS_ADD_SCAN_COLUMNS =
            "sql/migrate/V10__ops_readiness_add_scan_columns.sql";
    public static final String MIGRATE_SILVER_ADD_DT_PARTITION = "sql/migrate/V11__silver_add_dt_partition.sql";
    public static final String MIGRATE_BRONZE_ADD_SOURCE_DT_PARTITION =
            "sql/migrate/V12__bronze_add_source_dt_partition.sql";
    public static final String MIGRATE_LAYER_PROGRESS_TO_WRITES =
            "sql/migrate/V13__ops_layer_progress_to_layer_writes.sql";
    public static final String MIGRATE_COL_LOGICAL_DATE = "sql/migrate/_col_logical_date.sql";
    public static final String MIGRATE_COL_DQ_LOGICAL_DATE = "sql/migrate/_col_logical_date_dq.sql";
    public static final String MIGRATE_COL_READINESS_CHECK_KIND = "sql/migrate/_col_check_kind_readiness.sql";
    public static final String MIGRATE_COL_READINESS_BYTES = "sql/migrate/_col_bytes_readiness.sql";
    public static final String MIGRATE_COL_READINESS_ARRIVED_MS = "sql/migrate/_col_arrived_ms_readiness.sql";
    public static final String MIGRATE_COL_READINESS_ARRIVAL_BASIS =
            "sql/migrate/_col_arrival_basis_readiness.sql";
    public static final String MIGRATE_COL_RUN_KIND = "sql/migrate/_col_run_kind.sql";
    public static final String MIGRATE_COL_FAILURE_CLASS = "sql/migrate/_col_failure_class.sql";
    public static final String MIGRATE_COL_RUN_SEQ = "sql/migrate/_col_run_seq.sql";

    public static final String QUALITY_SILVER_UNIQUE = "sql/quality/01_silver_unique.sql";
    public static final String QUALITY_SILVER_NOT_NULL = "sql/quality/02_silver_not_null.sql";
    public static final String QUALITY_SILVER_AMOUNT_RANGE = "sql/quality/03_silver_amount_range.sql";
    public static final String QUALITY_GOLD_REFUND_RATE = "sql/quality/04_gold_refund_rate.sql";
    public static final String QUALITY_GOLD_NET_REVENUE = "sql/quality/05_gold_net_revenue.sql";
    public static final String QUALITY_GOLD_ROW_COUNT = "sql/quality/06_gold_row_count.sql";
    public static final String QUALITY_BRONZE_DUPLICATE_RATE = "sql/quality/07_bronze_duplicate_rate.sql";
    public static final String QUALITY_SILVER_BRONZE_RECONCILE = "sql/quality/08_silver_bronze_reconcile.sql";
    public static final String QUALITY_SILVER_GOLD_RECONCILE = "sql/quality/09_silver_gold_reconcile.sql";
    public static final String QUALITY_SILVER_STATUS_DOMAIN = "sql/quality/10_silver_status_domain.sql";
    public static final String QUALITY_SILVER_LOOKUP_DOMAIN = "sql/quality/11_silver_lookup_domain.sql";
    public static final String QUALITY_GOLD_SHARE_ANOMALY = "sql/quality/12_gold_share_anomaly.sql";

    private static final List<String> ALL = Collections.unmodifiableList(Arrays.asList(
            DDL_DATABASES, DDL_BRONZE, DDL_SILVER, DDL_GOLD, DDL_BATCH_RUNS, DDL_DQ_RESULTS,
            DDL_LINEAGE_RUNS, DDL_RETENTION_AUDIT, DDL_DATA_READINESS, DDL_LAYER_PROGRESS, DDL_LAYER_WRITES,
            VIEW_BRONZE_MASKED, VIEW_BRONZE_RESTRICTED, VIEW_SILVER_MASKED, VIEW_SILVER_RESTRICTED,
            PROPS_ROW_LEVEL, PROPS_PLAIN,
            INGEST_BRONZE_INSERT, INGEST_BRONZE_SOURCE_DT_ACCOUNTING,
            TRANSFORM_MERGE, TRANSFORM_GOLD, TRANSFORM_DELETE_GOLD_DAY,
            QUALITY_BRONZE_DUPLICATE_RATE,
            QUALITY_SILVER_UNIQUE, QUALITY_SILVER_NOT_NULL, QUALITY_SILVER_AMOUNT_RANGE,
            QUALITY_GOLD_REFUND_RATE, QUALITY_GOLD_NET_REVENUE, QUALITY_GOLD_ROW_COUNT,
            QUALITY_SILVER_BRONZE_RECONCILE, QUALITY_SILVER_GOLD_RECONCILE,
            QUALITY_SILVER_STATUS_DOMAIN, QUALITY_SILVER_LOOKUP_DOMAIN, QUALITY_GOLD_SHARE_ANOMALY,
            MIGRATE_BATCH_RUNS_ADD, MIGRATE_BATCH_RUNS_BACKFILL,
            MIGRATE_COL_STARTED_MS, MIGRATE_COL_FINISHED_MS,
            MIGRATE_SILVER_ADD_CHANNEL, MIGRATE_SILVER_BACKFILL_CHANNEL, MIGRATE_GOLD_ADD_CHANNEL,
            MIGRATE_BRONZE_ADD_RUN_ID, MIGRATE_BRONZE_ADD_COLUMNS,
            MIGRATE_BRONZE_ADD_SOURCE_DT, MIGRATE_BRONZE_BACKFILL_SOURCE_DT,
            MIGRATE_DATA_READINESS_ADD_SCAN_COLUMNS,
            MIGRATE_SILVER_ADD_DT_PARTITION, MIGRATE_BRONZE_ADD_SOURCE_DT_PARTITION,
            MIGRATE_LAYER_PROGRESS_TO_WRITES,
            MIGRATE_BATCH_RUNS_ADD_RUN_META, MIGRATE_BATCH_RUNS_ADD_FAILURE_CLASS,
            MIGRATE_BATCH_RUNS_ADD_RUN_SEQ, MIGRATE_DQ_RESULTS_ADD_LOGICAL_DATE,
            MIGRATE_COL_LOGICAL_DATE, MIGRATE_COL_DQ_LOGICAL_DATE,
            MIGRATE_COL_READINESS_CHECK_KIND, MIGRATE_COL_READINESS_BYTES,
            MIGRATE_COL_READINESS_ARRIVED_MS, MIGRATE_COL_READINESS_ARRIVAL_BASIS,
            MIGRATE_COL_RUN_KIND, MIGRATE_COL_FAILURE_CLASS, MIGRATE_COL_RUN_SEQ));

    /** 全部模板，含下划线开头的片段；单测遍历它保证没有漏登记、没有残留占位符。 */
    public static List<String> all() {
        return ALL;
    }

    /** 下划线开头的文件是供其他模板 include 的片段，不能单独执行。 */
    public static boolean isFragment(String resource) {
        int slash = resource.lastIndexOf('/');
        String name = slash < 0 ? resource : resource.substring(slash + 1);
        return name.startsWith("_");
    }
}
