package com.demo.lake.batch;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * 把「业务日 × 层的首次完成」落进 {@code ops.layer_progress}，**只插不改**。
 *
 * <p>为什么需要一张专门的表：{@code max(updated_at) where dt = D} 回答不了「这天几点跑完」。
 * 日常转换按窗口重写分区，同一次运行的 {@code CURRENT_TIMESTAMP()} 在一次查询内是常量，
 * 所以窗口内每天的 {@code updated_at} 都一样，而且每天被刷成最新一次运行时刻
 * （见 {@code PIPELINE_CALENDAR_DESIGN} §4.1 / §7.2）。首次完成时刻一旦被覆盖就反推不回来。</p>
 *
 * <p>记账口径（三条，合起来才诚实）：</p>
 * <ol>
 *   <li><b>只记本轮真写过的日期</b>：写完后回查 {@code max(updated_at) per dt}，只把
 *       {@code updated_at >= 本轮开始时刻} 的日子当候选——窗口里没被写到的分区还挂着上一轮的时刻，
 *       拿它记账会把「上次跑完」当成「这次跑完」。候选范围还要夹到「不晚于今天」：日常转换没有
 *       事件时间上界，夹具里存在明天的数据时 `gold` 真的会写出 `dt = 明天` 的分区，
 *       把那天记成「已完成」会让它真正到来时的延迟变成负数。</li>
 *   <li><b>只插不改</b>：{@code MERGE ... WHEN NOT MATCHED}，已有记账的日子原样保留。
 *       重复跑、补跑、回填都不会改掉首条记录。</li>
 *   <li><b>旁路</b>：表不存在、catalog 挂了、权限不对都只打一行提示，绝不改变作业退出码
 *       （与 {@link RunRecordWriter} / {@link LineageWriter} 同一纪律）。</li>
 * </ol>
 *
 * <p>启用记账之前就已经处理完的日子没有首条记录：服务端会退回「最近写入」并如实标注，
 * 不会伪造一个「今天完成」。所以这张表的价值是「从启用之日起准确」，不是「补齐历史」。</p>
 *
 * <p>与 {@link RunRecordWriter} / {@link LineageWriter} 不同，这个写入器由作业自己调用
 * （{@code TransformJob} 在 {@code job} 子包里），所以是 {@code public}——记账时机必须贴着
 * 那一层写完的时刻，交给 BatchApp 统一收尾就取不到「本轮写完」这个时间点。</p>
 */
public final class LayerProgressWriter {

    /** 层名与 {@code PipelineLayer} 对齐：DWD = silver，ADS = gold */
    public static final String LAYER_DWD = "DWD";
    public static final String LAYER_ADS = "ADS";

    /** 临时视图名：同一 session 内串行调用，重名即覆盖，不会互相踩 */
    private static final String SOURCE_VIEW = "layer_progress_candidates";

    private static final String DONE_SQL =
            "SELECT dt, max(updated_at) AS done_at FROM %s WHERE dt BETWEEN DATE '%s' AND DATE '%s' GROUP BY dt";

    private static final String MERGE_SQL = """
            MERGE INTO %s t
            USING %s s
            ON t.logical_date = s.logical_date AND t.layer = s.layer
            WHEN NOT MATCHED THEN INSERT (logical_date, layer, first_done_ms, first_run_id, recorded_ms)
            VALUES (s.logical_date, s.layer, s.first_done_ms, s.first_run_id, s.recorded_ms)
            """;

    private LayerProgressWriter() {
    }

    /**
     * 记一层本轮写过的业务日（调用方没有提前快照既有日期时使用；等价于没有已存在的日子）。
     *
     * @see #record(SparkSession, PlatformConfig, String, String, TableRef, LocalDate, LocalDate, Instant, java.util.Set)
     */
    public static void record(
            SparkSession spark,
            PlatformConfig platformConfig,
            String runId,
            String layer,
            TableRef source,
            LocalDate from,
            LocalDate to,
            Instant since) {
        record(spark, platformConfig, runId, layer, source, from, to, since, java.util.Set.of());
    }

    /**
     * 记一层本轮写过的业务日。
     *
     * @param layer  层名（{@link #LAYER_DWD} / {@link #LAYER_ADS}）
     * @param source 刚写完的业务表（silver / gold）
     * @param from   本轮窗口起点（含）
     * @param to     本轮窗口终点（含）。写侧只能记「已经发生的业务日」：日常转换不带事件时间上界，
     *               夹具里若存在明天的数据，`gold` 会真的写出 `dt = 明天` 的分区；把那天也记成
     *               「已完成」，等它真正到来时延迟会算成负数
     * @param since  本轮写操作的开始时刻；早于它的 {@code updated_at} 说明这天没被本轮写到
     * @param existingDaysBefore 本轮写入之前该层已经存在的业务日集合。这些日子不是本轮首次完成
     *               （典型：记账启用前就已处理完的老日子，今天因迟到数据被重写）；跳过记账，
     *               让服务端退回「最近写入」而不是伪造一个「今天首次完成」
     */
    public static void record(
            SparkSession spark,
            PlatformConfig platformConfig,
            String runId,
            String layer,
            TableRef source,
            LocalDate from,
            LocalDate to,
            Instant since,
            java.util.Set<LocalDate> existingDaysBefore) {
        TableRef target = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_PROGRESS);
        if (!spark.catalog().tableExists(target.fqn())) {
            System.out.println("[progress] " + target.fqn() + " 不存在，跳过记账（跑一次 --job init 建表）");
            return;
        }

        long sinceMs = since.toEpochMilli();
        long recordedMs = System.currentTimeMillis();
        List<Row> candidates = new ArrayList<>();
        for (Row row : spark.sql(String.format(DONE_SQL, source.fqn(), from, to)).collectAsList()) {
            Timestamp doneAt = null;
            if (!row.isNullAt(0) && !row.isNullAt(1)) {
                doneAt = row.getTimestamp(1);
            }
            if (doneAt == null) {
                continue;
            }
            long doneMs = doneAt.getTime();
            if (doneMs < sinceMs) {
                continue; // 不是本轮写的：这一天保留原来的记账
            }
            LocalDate day = row.getDate(0).toLocalDate();
            if (existingDaysBefore != null && existingDaysBefore.contains(day)) {
                continue; // 本轮之前这一层就有这一天的行：这是重写，不是首次完成
            }
            candidates.add(RowFactory.create(
                    java.sql.Date.valueOf(day),
                    layer,
                    doneMs,
                    runId,
                    recordedMs));
        }
        if (candidates.isEmpty()) {
            System.out.println("[progress] layer=" + layer + " 本轮没有可记账的业务日");
            return;
        }

        StructType schema = new StructType()
                .add("logical_date", DataTypes.DateType, false)
                .add("layer", DataTypes.StringType, false)
                .add("first_done_ms", DataTypes.LongType, false)
                .add("first_run_id", DataTypes.StringType, true)
                .add("recorded_ms", DataTypes.LongType, false);
        try {
            spark.createDataFrame(candidates, schema).createOrReplaceTempView(SOURCE_VIEW);
            spark.sql(String.format(MERGE_SQL, target.fqn(), SOURCE_VIEW));
            System.out.printf("[progress] layer=%s 候选 %d 个业务日，已写入尚未记账的（已记账的不改，run=%s）%n",
                    layer, candidates.size(), runId);
        } catch (Exception e) {
            System.out.println("[progress] 写入 " + target.fqn() + " 失败（不影响作业结果）: " + e.getMessage());
        }
    }
}
