package com.demo.lake.server.support;

import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 状态库（H2 / Postgres 双兼容）的 DDL 装载器。
 *
 * <p>SQL 文本放在 classpath 的 {@code sql/state/} 下，由各 Store 的 {@code @PostConstruct}
 * 按需取用。本类只负责读文件、按分号切句；「初始化失败是否阻止启动」仍由各 Store 自己决定
 * （审计保险箱 fail closed，状态库/日志表降级不阻止启动）。</p>
 *
 * <p>索引单独成文件，因为老版本 H2 不支持 {@code CREATE INDEX IF NOT EXISTS}，
 * 调用方需要能单独 try/catch 掉索引失败而保留建表成功。</p>
 */
public final class StateDbDdl {

    private static final String SCHEMA_BATCH = "sql/state/00_schema_batch.sql";
    private static final String SCHEMA_AUDIT = "sql/state/01_schema_audit.sql";
    private static final String SERVER_LOCKS = "sql/state/10_server_locks.sql";
    private static final String QUERY_LEASES = "sql/state/20_query_leases.sql";
    private static final String QUERY_EVENTS = "sql/state/21_query_events.sql";
    private static final String QUERY_INDEXES = "sql/state/22_query_indexes.sql";
    private static final String QUERY_LEASES_ADD_SHARD = "sql/state/23_query_leases_add_shard.sql";
    private static final String QUERY_WINDOWS = "sql/state/24_query_windows.sql";
    private static final String QUERY_COUNTERS = "sql/state/25_query_counters.sql";
    private static final String BATCH_RUNS = "sql/state/30_batch_runs.sql";
    private static final String BATCH_RUNS_INDEX = "sql/state/31_batch_runs_index.sql";
    private static final String BATCH_RUNS_ADD_HANDLE = "sql/state/32_batch_runs_add_handle.sql";
    private static final String IDEMPOTENCY = "sql/state/33_idempotency.sql";
    private static final String BATCH_RUNS_STATUS_INDEX = "sql/state/34_batch_runs_status_index.sql";
    private static final String BATCH_COUNTERS = "sql/state/35_batch_counters.sql";
    private static final String BATCH_RUNS_ADD_QUEUED = "sql/state/36_batch_runs_add_queued.sql";
    private static final String BATCH_RUNS_ADD_RECOVERABLE = "sql/state/37_batch_runs_add_recoverable.sql";
    private static final String BATCH_RUNS_ADD_LOGICAL_DATE = "sql/state/38_batch_runs_add_logical_date.sql";
    private static final String BATCH_RUNS_ADD_RUN_KIND = "sql/state/39_batch_runs_add_run_kind.sql";
    private static final String BATCH_LOG_LINES = "sql/state/40_batch_log_lines.sql";
    private static final String BATCH_RUNS_ADD_FAILURE_CLASS = "sql/state/41_batch_runs_add_failure_class.sql";
    private static final String BATCH_RUNS_LOGICAL_INDEX = "sql/state/42_batch_runs_logical_index.sql";
    private static final String BATCH_RUNS_ADD_RUN_SEQ = "sql/state/43_batch_runs_add_run_seq.sql";
    private static final String BATCH_RUNS_DROP_LEGACY_LOGICAL_INDEX =
            "sql/state/45_batch_runs_drop_legacy_index.sql";
    private static final String PIPELINE_LOCKS = "sql/state/46_batch_pipeline_locks.sql";
    private static final String QUERY_FAVORITES = "sql/state/47_query_favorites.sql";
    private static final String QUERY_TEXT = "sql/state/50_query_text.sql";
    private static final String AUDIT_EVENTS = "sql/state/51_audit_events.sql";
    private static final String AUDIT_EVENTS_INDEXES = "sql/state/52_audit_events_indexes.sql";
    private static final String PIPELINE_ALERTS = "sql/state/53_pipeline_alerts.sql";
    private static final String BACKFILL_BATCHES = "sql/state/54_backfill_batches.sql";
    private static final String BACKFILL_BATCH_RUNS = "sql/state/55_backfill_batch_runs.sql";
    private static final String PIPELINE_ALERTS_FINGERPRINT_INDEX =
            "sql/state/56_pipeline_alerts_fingerprint_index.sql";
    private static final String PIPELINE_ALERTS_WINDOW_INDEX =
            "sql/state/57_pipeline_alerts_window_index.sql";
    private static final String DQ_THRESHOLDS = "sql/state/61_dq_thresholds.sql";
    private static final String EXPORT_APPROVALS = "sql/state/62_export_approvals.sql";
    private static final String EXPORT_APPROVALS_INDEXES = "sql/state/63_export_approvals_indexes.sql";
    private static final String RESTORE_RESET = "sql/state/60_restore_reset.sql";

    private static final List<String> ALL = Collections.unmodifiableList(Arrays.asList(
            SCHEMA_BATCH, SCHEMA_AUDIT, SERVER_LOCKS,
            QUERY_LEASES, QUERY_EVENTS, QUERY_INDEXES, QUERY_LEASES_ADD_SHARD,
            QUERY_WINDOWS, QUERY_COUNTERS,
            BATCH_RUNS, BATCH_RUNS_INDEX, BATCH_RUNS_ADD_HANDLE, IDEMPOTENCY, BATCH_RUNS_STATUS_INDEX,
            BATCH_COUNTERS, BATCH_RUNS_ADD_QUEUED, BATCH_RUNS_ADD_RECOVERABLE,
            BATCH_RUNS_ADD_LOGICAL_DATE, BATCH_RUNS_ADD_RUN_KIND,
            BATCH_LOG_LINES, BATCH_RUNS_ADD_FAILURE_CLASS, BATCH_RUNS_LOGICAL_INDEX,
            BATCH_RUNS_ADD_RUN_SEQ, BATCH_RUNS_DROP_LEGACY_LOGICAL_INDEX,
            PIPELINE_LOCKS, QUERY_FAVORITES, QUERY_TEXT, AUDIT_EVENTS, AUDIT_EVENTS_INDEXES,
            PIPELINE_ALERTS, BACKFILL_BATCHES, BACKFILL_BATCH_RUNS,
            PIPELINE_ALERTS_FINGERPRINT_INDEX, PIPELINE_ALERTS_WINDOW_INDEX,
            RESTORE_RESET, DQ_THRESHOLDS, EXPORT_APPROVALS, EXPORT_APPROVALS_INDEXES));

    private StateDbDdl() {
    }

    /** 全部模板，供单测遍历守卫。 */
    public static List<String> all() {
        return ALL;
    }

    public static String schemaBatch() {
        return one(SCHEMA_BATCH);
    }

    public static String schemaAudit() {
        return one(SCHEMA_AUDIT);
    }

    public static String serverLocks() {
        return one(SERVER_LOCKS);
    }

    /** 质量检查阈值覆盖表（P1）。 */
    public static String dqThresholds() {
        return one(DQ_THRESHOLDS);
    }

    /** 数据导出审批单（PRD Q7）。 */
    public static String exportApprovals() {
        return one(EXPORT_APPROVALS);
    }

    /** 导出审批单的 2 条索引，缺了只影响性能，调用方可单独吞异常。 */
    public static List<String> exportApprovalsIndexes() {
        return statements(EXPORT_APPROVALS_INDEXES);
    }

    public static String queryLeases() {
        return one(QUERY_LEASES);
    }

    public static String queryEvents() {
        return one(QUERY_EVENTS);
    }

    /** 查询配额的 4 条索引，缺了只影响性能，调用方可单独吞异常。 */
    public static List<String> queryIndexes() {
        return statements(QUERY_INDEXES);
    }

    /** 老库升级：租约表的分片列定义（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String queryLeasesAddShard() {
        return one(QUERY_LEASES_ADD_SHARD);
    }

    public static String queryWindows() {
        return one(QUERY_WINDOWS);
    }

    public static String queryCounters() {
        return one(QUERY_COUNTERS);
    }

    public static String batchCounters() {
        return one(BATCH_COUNTERS);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddQueued() {
        return one(BATCH_RUNS_ADD_QUEUED);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddRecoverable() {
        return one(BATCH_RUNS_ADD_RECOVERABLE);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddLogicalDate() {
        return one(BATCH_RUNS_ADD_LOGICAL_DATE);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddRunKind() {
        return one(BATCH_RUNS_ADD_RUN_KIND);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddFailureClass() {
        return one(BATCH_RUNS_ADD_FAILURE_CLASS);
    }

    /** 同一 (job, logical_date, run_kind, run_seq) 的唯一索引，缺了只影响性能，调用方单独吞异常。 */
    public static String batchRunsLogicalIndex() {
        return one(BATCH_RUNS_LOGICAL_INDEX);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddRunSeq() {
        return one(BATCH_RUNS_ADD_RUN_SEQ);
    }

    /** 老库升级：删掉三列版本的 uq_batch_runs_logical（它等价于「每类每天一条」）。 */
    public static String batchRunsDropLegacyLogicalIndex() {
        return one(BATCH_RUNS_DROP_LEGACY_LOGICAL_INDEX);
    }

    public static String batchRuns() {
        return one(BATCH_RUNS);
    }

    public static String batchRunsIndex() {
        return one(BATCH_RUNS_INDEX);
    }

    /** 调度按状态计数/认领用的索引，缺了只影响性能，调用方单独吞异常。 */
    public static String batchRunsStatusIndex() {
        return one(BATCH_RUNS_STATUS_INDEX);
    }

    /** 老库升级用的列定义片段（不带分号，供 ALTER TABLE ... ADD COLUMN 拼接）。 */
    public static String batchRunsAddHandle() {
        return one(BATCH_RUNS_ADD_HANDLE);
    }

    public static String idempotency() {
        return one(IDEMPOTENCY);
    }

    public static String batchLogLines() {
        return one(BATCH_LOG_LINES);
    }

    public static String pipelineLocks() {
        return one(PIPELINE_LOCKS);
    }

    public static String queryFavorites() {
        return one(QUERY_FAVORITES);
    }

    public static String pipelineAlerts() {
        return one(PIPELINE_ALERTS);
    }

    public static String backfillBatches() {
        return one(BACKFILL_BATCHES);
    }

    public static String backfillBatchRuns() {
        return one(BACKFILL_BATCH_RUNS);
    }

    public static String pipelineAlertsFingerprintIndex() {
        return one(PIPELINE_ALERTS_FINGERPRINT_INDEX);
    }

    public static String pipelineAlertsWindowIndex() {
        return one(PIPELINE_ALERTS_WINDOW_INDEX);
    }

    public static String queryText() {
        return one(QUERY_TEXT);
    }

    public static String auditEvents() {
        return one(AUDIT_EVENTS);
    }

    /** 审计事件的 6 条索引，缺了只影响性能，调用方可单独吞异常。 */
    public static List<String> auditEventsIndexes() {
        return statements(AUDIT_EVENTS_INDEXES);
    }

    /**
     * 恢复后临时态重置语句（G03.DESIGN §3.2.6 第 5 步），已把 {@code ${now_ms}} 渲染成给定毫秒时间戳。
     *
     * <p>执行顺序即模板顺序：先作废未完成运行，再清空/归零临时态表。</p>
     */
    public static List<String> restoreResetStatements(long nowMs) {
        String rendered = SqlTemplate.renderResource(RESTORE_RESET, Map.of("now_ms", String.valueOf(nowMs)));
        if (SqlTemplate.hasUnresolved(rendered)) {
            throw new IllegalStateException("恢复重置模板残留未解析占位符: " + RESTORE_RESET);
        }
        return splitStatements(rendered);
    }

    private static String one(String resource) {
        List<String> statements = statements(resource);
        if (statements.size() != 1) {
            throw new IllegalStateException("状态库 DDL 模板应只有一条语句: " + resource);
        }
        return statements.getFirst();
    }

    private static List<String> statements(String resource) {
        return splitStatements(SqlScript.readResource(resource));
    }

    private static List<String> splitStatements(String script) {
        List<String> statements = SqlScript.split(script);
        // 去掉文件头注释：列定义片段要拼进 ALTER TABLE ... ADD COLUMN，不能带注释；
        // 其余语句也只返回纯 SQL，便于日志与跨库执行。
        List<String> clean = new ArrayList<>();
        for (String stmt : statements) {
            String sql = SqlScript.stripComments(stmt).trim();
            if (!sql.isEmpty()) {
                clean.add(sql);
            }
        }
        if (clean.isEmpty()) {
            throw new IllegalStateException("状态库 SQL 模板为空");
        }
        return clean;
    }
}
