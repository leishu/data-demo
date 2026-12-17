package com.demo.lake.batch;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 把 DWD / ADS 的实际写入记进 append-only 账本 {@code ops.layer_writes}：一次
 * {@code (业务日, 层, 运行)} 实际写入一行，带 {@code run_id} 与 {@code first_done} 标记。
 *
 * <p>为什么不能继续只靠 {@code ops.layer_progress} + {@code min/max(updated_at)}：</p>
 * <ul>
 *   <li>老表只记「每层每业务日首次完成」一行，后来重写/重算/回填的那次运行不落账，
 *       页面上的「最近写入」只能从 {@code max(updated_at)} 反推一个没有 {@code run_id} 的时刻；</li>
 *   <li>老写入器会跳过「本轮之前已有行」的业务日（典型的 2026-12-16：被更早一轮的
 *       未来日期写入带出来），于是那天连一条记录都没有，抽屉里全部 {@code runId=null}；</li>
 *   <li>写入账本按 {@code (logical_date, layer, run_id)} 追加，既保留首次完成（只写一次、
 *       不覆盖），也保留每一次真实写入的运行归属。</li>
 * </ul>
 *
 * <p>记账口径（四条，合起来才诚实）：</p>
 * <ol>
 *   <li><b>只记本轮真写过的日期</b>：写完后回查 {@code max(updated_at) per dt}，只把
 *       {@code updated_at >= 本轮开始时刻} 的日子当候选——窗口里没被写到的分区还挂着上一轮的时刻，
 *       拿它记账会把「上次跑完」当成「这次跑完」。</li>
 *   <li><b>首次完成单独标记</b>：写入前快照本层已存在的业务日；已存在的日子本轮是重写，
 *       记 {@code first_done=false}，但仍记下 {@code run_id}（页面能点回这次运行）。
 *       不存在的日子记 {@code first_done=true}——只有它才算「首次完成」。</li>
 *   <li><b>只插不改</b>：{@code MERGE ... WHEN NOT MATCHED}（键为业务日 + 层 + run），
 *       重复记账不会追加同一运行的第二行，也不会改写首条记录。</li>
 *   <li><b>旁路</b>：表不存在、catalog 挂了、权限不对都只打一行提示，绝不改变作业退出码
 *       （与 {@link RunRecordWriter} / {@link LineageWriter} 同一纪律）。</li>
 * </ol>
 *
 * <p>启用账本之前就已处理完的日子没有写入事件：服务端会退回 {@code min/max(updated_at)}
 * 并如实标注「推断」，不会伪造一个 {@code run_id}。这张账本的价值是「从启用之日起完整」，
 * 不是「补齐历史」。</p>
 *
 * <p>与 {@link RunRecordWriter} / {@link LineageWriter} 不同，这个写入器由作业自己调用
 * （{@code TransformJob} 在 {@code job} 子包里），所以是 {@code public}——记账时机必须贴着
 * 那一层写完的时刻，交给 BatchApp 统一收尾就取不到「本轮写完」这个时间点。</p>
 */
public final class LayerWriteRecordWriter {

    /** 层名与 {@code PipelineLayer} 对齐：DWD = silver，ADS = gold */
    public static final String LAYER_DWD = "DWD";
    public static final String LAYER_ADS = "ADS";

    /** 临时视图名：同一 session 内串行调用，重名即覆盖，不会互相踩 */
    private static final String SOURCE_VIEW = "layer_write_candidates";

    private static final String DONE_SQL =
            "SELECT dt, max(updated_at) AS done_at FROM %s WHERE dt BETWEEN DATE '%s' AND DATE '%s' GROUP BY dt";

    private static final String MERGE_SQL = """
            MERGE INTO %s t
            USING %s s
            ON t.logical_date = s.logical_date AND t.layer = s.layer AND t.run_id = s.run_id
            WHEN NOT MATCHED THEN INSERT
              (logical_date, layer, run_id, written_ms, first_done, recorded_ms)
            VALUES
              (s.logical_date, s.layer, s.run_id, s.written_ms, s.first_done, s.recorded_ms)
            """;

    private LayerWriteRecordWriter() {
    }

    /**
     * 记一层本轮写过的业务日（没有提前快照既有日期时使用；等价于本轮之前该层没有任何业务日）。
     *
     * @see #record(SparkSession, PlatformConfig, String, String, TableRef, LocalDate, LocalDate, Instant, Set)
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
        record(spark, platformConfig, runId, layer, source, from, to, since, Set.of());
    }

    /**
     * 记一层本轮写过的业务日。
     *
     * @param layer  层名（{@link #LAYER_DWD} / {@link #LAYER_ADS}）
     * @param source 刚写完的业务表（silver / gold）
     * @param from   本轮写入窗口起点（含）
     * @param to     本轮写入窗口终点（含）
     * @param since  本轮写操作的开始时刻；早于它的 {@code updated_at} 说明这天没被本轮写到
     * @param existingDaysBefore 本轮写入之前该层已经存在的业务日集合。这些日子本轮写入是重写：
     *               照常记事件（带 {@code run_id}），但 {@code first_done=false}，不能把重写
     *               伪造成「今天首次完成」；不在集合里的日子才记 {@code first_done=true}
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
            Set<LocalDate> existingDaysBefore) {
        TableRef target = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.LAYER_WRITES);
        if (!spark.catalog().tableExists(target.fqn())) {
            System.out.println("[writes] " + target.fqn() + " 不存在，跳过记账（跑一次 --job init 建表）");
            return;
        }

        long sinceMs = since.toEpochMilli();
        long recordedMs = System.currentTimeMillis();
        Set<LocalDate> existingDays = existingDaysBefore == null ? Set.of() : new HashSet<>(existingDaysBefore);
        List<Row> candidates = new ArrayList<>();
        for (Row row : spark.sql(String.format(DONE_SQL, source.fqn(), from, to)).collectAsList()) {
            if (row.isNullAt(0) || row.isNullAt(1)) {
                continue;
            }
            Timestamp doneAt = row.getTimestamp(1);
            if (doneAt == null) {
                continue;
            }
            long writtenMs = doneAt.getTime();
            if (writtenMs < sinceMs) {
                continue; // 不是本轮写的：这一天保留原来的记录
            }
            LocalDate day = row.getDate(0).toLocalDate();
            boolean firstDone = !existingDays.contains(day);
            candidates.add(RowFactory.create(
                    Date.valueOf(day),
                    layer,
                    runId,
                    writtenMs,
                    firstDone,
                    recordedMs));
        }
        if (candidates.isEmpty()) {
            System.out.println("[writes] layer=" + layer + " 本轮没有可记账的业务日");
            return;
        }

        StructType schema = new StructType()
                .add("logical_date", DataTypes.DateType, false)
                .add("layer", DataTypes.StringType, false)
                .add("run_id", DataTypes.StringType, true)
                .add("written_ms", DataTypes.LongType, false)
                .add("first_done", DataTypes.BooleanType, false)
                .add("recorded_ms", DataTypes.LongType, false);
        try {
            spark.createDataFrame(candidates, schema).createOrReplaceTempView(SOURCE_VIEW);
            spark.sql(String.format(MERGE_SQL, target.fqn(), SOURCE_VIEW));
            long firstDoneCount = candidates.stream()
                    .filter(candidate -> Boolean.TRUE.equals(candidate.getBoolean(4)))
                    .count();
            System.out.printf("[writes] layer=%s 候选 %d 个业务日（首次完成 %d，重写 %d），已写入 %s（run=%s）%n",
                    layer, candidates.size(), firstDoneCount, candidates.size() - firstDoneCount,
                    target.fqn(), runId);
        } catch (Exception e) {
            System.out.println("[writes] 写入 " + target.fqn() + " 失败（不影响作业结果）: " + e.getMessage());
        }
    }
}
