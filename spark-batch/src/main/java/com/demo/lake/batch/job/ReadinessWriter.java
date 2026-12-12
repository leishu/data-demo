package com.demo.lake.batch.job;

import com.demo.lake.common.batch.RetryableJobException;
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
 * 把就绪结论落成 {@code ops.data_readiness} 的行（12 列）。
 *
 * <p>与 {@code RunRecordWriter} 同风格（final class + 私有构造 + 静态方法），但语义必须相反：
 * 就绪信号就是这个作业的产物，写不进去必须抛 {@link RetryableJobException}（退出码 3），
 * 不能像旁路记账那样只打一行提示就返回 0——「结论发布不出去不算成功」。</p>
 *
 * <p>双轨 {@code check_kind}：{@link #CHECK_KIND_GATE}（readiness 闸门，含 schema 校验）与
 * {@link #CHECK_KIND_INVENTORY}（readiness-scan 库存），由调用方按作业传入。四个库存列
 * （{@code bytes / arrived_ms / arrival_basis}，以及 {@code check_kind} 本身）在新行上
 * 必须显式带值或 NULL：GATE 行显式写 {@code check_kind='GATE'}、库存列写 NULL，避免「到达量」
 * 出现在闸门行上让读侧拿错行；读取侧用 {@code check_kind='GATE' OR NULL} 兼容 V10 之前的历史行。</p>
 *
 * <p>{@link #recordAll} 是库存扫描的入口：一次扫描的 N 行必须<b>一次 append 落地</b>。
 * 逐行 append 会让每次扫描变成 N 次 Iceberg 提交（默认窗口 92 行），慢且中断后留下半批库存；
 * 一批一个 {@code checked_ms} 也让「这批库存是哪一次扫的」有唯一判据（读侧按
 * {@code checked_ms DESC, run_id DESC} 收敛到每天最新）。</p>
 */
final class ReadinessWriter {

    public static final String CHECK_KIND_GATE = "GATE";
    public static final String CHECK_KIND_INVENTORY = "INVENTORY";

    /** 一行就绪信号；字段顺序与表列一致，便于 {@link #recordAll} 直接映射。 */
    record Signal(
            String source,
            LocalDate logicalDate,
            boolean ready,
            String reason,
            long fileCount,
            Timestamp latestEventTime,
            String runId,
            String checkKind,
            Long bytes,
            Long arrivedMs,
            String arrivalBasis) {
    }

    private static final StructType SCHEMA = new StructType()
            .add("source", DataTypes.StringType, false)
            .add("logical_date", DataTypes.DateType, false)
            .add("ready", DataTypes.BooleanType, false)
            .add("reason", DataTypes.StringType, true)
            .add("file_count", DataTypes.LongType, false)
            .add("latest_event_time", DataTypes.TimestampType, true)
            .add("checked_ms", DataTypes.LongType, false)
            .add("run_id", DataTypes.StringType, false)
            .add("check_kind", DataTypes.StringType, false)
            .add("bytes", DataTypes.LongType, true)
            .add("arrived_ms", DataTypes.LongType, true)
            .add("arrival_basis", DataTypes.StringType, true);

    private ReadinessWriter() {
    }

    /** 写一行就绪信号。 */
    static void record(
            SparkSession spark,
            PlatformConfig platformConfig,
            Signal signal) {
        recordAll(spark, platformConfig, List.of(signal));
    }

    /**
     * 一批信号一次 append 落地（库存扫描用；一次扫描一个 {@code checked_ms}）。
     *
     * <p>空列表直接返回：没有要写的结论，不该因为「0 行 DataFrame」去碰表。</p>
     */
    static void recordAll(
            SparkSession spark,
            PlatformConfig platformConfig,
            List<Signal> signals) {
        if (signals.isEmpty()) {
            return;
        }
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        if (!spark.catalog().tableExists(table.fqn())) {
            // 没表 = 这一轮检查的结论发布不出去，作业不能算成功（与 ReadinessJob 原语义一致）
            throw new RetryableJobException("就绪信号表不存在，先跑一次 init: " + table.fqn());
        }
        long checkedMs = Instant.now().toEpochMilli();
        List<Row> rows = new ArrayList<>(signals.size());
        for (Signal signal : signals) {
            rows.add(RowFactory.create(
                    signal.source(),
                    java.sql.Date.valueOf(signal.logicalDate()),
                    signal.ready(),
                    signal.reason(),
                    signal.fileCount(),
                    signal.latestEventTime(),
                    checkedMs,
                    signal.runId(),
                    signal.checkKind(),
                    signal.bytes(),
                    signal.arrivedMs(),
                    signal.arrivalBasis()));
        }
        try {
            // 显式 StructType：writeTo(...).append() 按列名对齐，顺序无关但必须全覆盖
            spark.createDataFrame(rows, SCHEMA)
                    .writeTo(table.fqn())
                    .append();
            System.out.printf("[readsig] 已写入 %s %d 行 kind=%s checked_ms=%d%n",
                    table.fqn(), rows.size(), signals.get(0).checkKind(), checkedMs);
        } catch (Exception e) {
            // 写不进去不是「旁路失败」：信号没落地，下游永远等不到，必须让调度器看到可重试的失败
            System.out.println("[readsig] 写入失败: " + e.getMessage());
            throw new RetryableJobException("写就绪信号失败: " + e.getMessage(), e);
        }
    }
}
