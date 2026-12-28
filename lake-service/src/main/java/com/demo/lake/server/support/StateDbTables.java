package com.demo.lake.server.support;

import java.util.Set;

/**
 * 状态库表名（lake_batch / lake_audit）的单一事实源。
 *
 * <p>各 Store 里的私有 TABLE 常量都指向这里；外置 DDL 模板的表名由单测与本类校对，
 * 避免改名时 Java 和 SQL 各改一半。</p>
 */
public final class StateDbTables {

    public static final String BATCH_SCHEMA = "lake_batch";
    public static final String AUDIT_SCHEMA = "lake_audit";

    public static final String BATCH_RUNS = "lake_batch.batch_runs";
    public static final String BATCH_LOG_LINES = "lake_batch.batch_log_lines";
    public static final String IDEMPOTENCY = "lake_batch.idempotency";
    public static final String SERVER_LOCKS = "lake_batch.server_locks";
    public static final String QUERY_LEASES = "lake_batch.query_leases";
    public static final String QUERY_EVENTS = "lake_batch.query_events";
    public static final String QUERY_WINDOWS = "lake_batch.query_windows";
    public static final String QUERY_COUNTERS = "lake_batch.query_counters";
    public static final String BATCH_COUNTERS = "lake_batch.batch_counters";
    public static final String PIPELINE_LOCKS = "lake_batch.batch_pipeline_locks";
    /** 到达与处理监控告警事件（P1）：按 fingerprint 归并、条件消失后 RESOLVED */
    public static final String PIPELINE_ALERTS = "lake_batch.pipeline_alerts";
    /** 质量检查阈值覆盖（P1）：只存改过的检查项，改阈值留审计 */
    public static final String DQ_THRESHOLDS = "lake_batch.dq_thresholds";
    /** 回填批次与每日运行明细（P1） */
    public static final String BACKFILL_BATCHES = "lake_batch.backfill_batches";
    public static final String BACKFILL_BATCH_RUNS = "lake_batch.backfill_batch_runs";
    /** 自助查询门户的个人收藏：按 actor 隔离，不跨用户展示 */
    public static final String QUERY_FAVORITES = "lake_batch.query_favorites";
    /** 数据导出审批单（PRD Q7）：审批事实长期保留，不进 {@link #EPHEMERAL} */
    public static final String EXPORT_APPROVALS = "lake_batch.export_approvals";
    public static final String QUERY_TEXT = "lake_audit.query_text";
    /** 集中审计事件表（G04.8）：重启 / 多实例后仍可查，不进 {@link #EPHEMERAL}。 */
    public static final String AUDIT_EVENTS = "lake_audit.events";

    /**
     * 恢复后必须归零的「临时态」表集合（G03.DESIGN §3.2.6 第 5 步）。
     *
     * <p>这是「哪些表恢复后要清」的单一判定依据：{@code sql/state/60_restore_reset.sql}
     * 的清理语句与它双向相等（{@code RestoreResetSqlTest} 守卫），新增临时态表时
     * 漏加进这里或漏改模板都会挂测试。</p>
     *
     * <p>不包含：{@link #BATCH_RUNS}（只 UPDATE 作废，不删）、{@link #BATCH_LOG_LINES}
     * （排障日志保留）、{@link #IDEMPOTENCY}（幂等键保留，删了会丢外部映射与对账线索）、
     * {@link #QUERY_TEXT}（审计原文保险箱保留）、{@link #AUDIT_EVENTS}（审计事件是合规事实，恢复后必须保留）。</p>
     */
    public static final Set<String> EPHEMERAL = Set.of(
            SERVER_LOCKS, QUERY_LEASES, QUERY_WINDOWS, QUERY_COUNTERS, QUERY_EVENTS,
            BATCH_COUNTERS, PIPELINE_LOCKS);

    private StateDbTables() {
    }
}
