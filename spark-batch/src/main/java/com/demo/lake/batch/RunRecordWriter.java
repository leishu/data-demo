package com.demo.lake.batch;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Collections;

/**
 * 把一次运行落成 {@code ops.batch_runs} 的一行终态记录。
 *
 * <p>写账是旁路：表没建、catalog 挂了、权限不对，都只打一行提示，绝不改变作业退出码——
 * 「作业跑成功了但记账失败」和「作业失败」是两件事，不能混成一个非 0 退出码。</p>
 *
 * <p>时间写两份：{@code started_ms}/{@code finished_ms} 是权威列，直接存 epoch 毫秒，
 * 与 JVM / 会话时区完全无关；{@code started_at}/{@code finished_at} 是废弃的 UTC 墙钟列，
 * 只为兼容旧的外部读者。lake-service 只读 epoch 列。</p>
 *
 * <p>不带 run_id 时由本进程自己编一个；被 lake-service 拉起时会通过环境变量
 * {@code BATCH_RUN_ID} / {@code BATCH_RUN_LOG} 注入服务端的运行 ID 与日志路径，
 * 这样服务端重启后从表里读回来的记录还能和原来的日志文件对上。</p>
 */
final class RunRecordWriter {

    /** message 可能是一整段堆栈摘要，截断到能放下的长度即可 */
    private static final int MAX_MESSAGE = 500;
    private static final int MAX_COMMAND = 500;

    private RunRecordWriter() {
    }

    static void record(SparkSession spark, PlatformConfig platformConfig, Args args, String runId, String command,
                       BatchRunStatus status, int exitCode, Instant startedAt, String message) {
        if (args.flag("no-record")) {
            System.out.println("[run-record] 已跳过（--no-record）");
            return;
        }
        Instant finishedAt = Instant.now();
        long durationMs = finishedAt.toEpochMilli() - startedAt.toEpochMilli();
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        try {
            // 显式列清单：Iceberg 表加列后 writeTo(...).append() 不写列会挂
            StructType schema = new StructType()
                    .add("run_id", DataTypes.StringType, false)
                    .add("job", DataTypes.StringType, false)
                    .add("command", DataTypes.StringType, true)
                    .add("status", DataTypes.StringType, false)
                    .add("exit_code", DataTypes.IntegerType, true)
                    .add("started_at", DataTypes.TimestampType, false)
                    .add("finished_at", DataTypes.TimestampType, false)
                    .add("duration_ms", DataTypes.LongType, false)
                    .add("log_file", DataTypes.StringType, true)
                    .add("message", DataTypes.StringType, true)
                    // 权威时间：epoch 毫秒。旧 timestamp 列保留可读墙钟，但读取侧不再依赖它
                    .add("started_ms", DataTypes.LongType, false)
                    .add("finished_ms", DataTypes.LongType, false)
                    .add("logical_date", DataTypes.DateType, true)
                    .add("run_kind", DataTypes.StringType, true)
                    .add("failure_class", DataTypes.StringType, true)
                    .add("run_seq", DataTypes.IntegerType, true);

            LocalDate logicalDate = resolveLogicalDate(args);
            RunKind runKind = resolveRunKind(args);
            FailureClass failureClass = FailureClass.fromExitCode(exitCode);
            Row row = RowFactory.create(
                    runId,
                    args.job(),
                    truncate(command, MAX_COMMAND),
                    status.name(),
                    exitCode,
                    Timestamp.from(startedAt),
                    Timestamp.from(finishedAt),
                    durationMs,
                    env(),
                    truncate(message, MAX_MESSAGE),
                    startedAt.toEpochMilli(),
                    finishedAt.toEpochMilli(),
                    logicalDate == null ? null : java.sql.Date.valueOf(logicalDate),
                    runKind.name(),
                    failureClass == null ? null : failureClass.name(),
                    resolveRunSeq());

            spark.createDataFrame(Collections.singletonList(row), schema)
                    .writeTo(table.fqn())
                    .append();
            System.out.printf("[run-record] 已写入 %s run_id=%s status=%s%n", table.fqn(), runId, status.name());
        } catch (Exception e) {
            // 明确告诉人「这不是作业失败」，否则看日志的人会以为要重跑
            System.out.println("[run-record] 写入 " + table.fqn() + " 失败（不影响作业结果）: " + e.getMessage());
        }
    }

    /** 逻辑日优先级：--logical-date &gt; 服务端注入的 BATCH_LOGICAL_DATE &gt; UTC 今天。 */
    private static LocalDate resolveLogicalDate(Args args) {
        String raw = args.get("logical-date");
        if (raw != null && !raw.isBlank()) {
            return LocalDate.parse(raw.trim());
        }
        String fromEnv = envValue("BATCH_LOGICAL_DATE");
        if (fromEnv != null) {
            return LocalDate.parse(fromEnv);
        }
        return LocalDate.now(ZoneOffset.UTC);
    }

    /** 运行类型优先级：服务端注入的 BATCH_RUN_KIND &gt; --backfill 标志 &gt; DAILY。 */
    private static RunKind resolveRunKind(Args args) {
        String fromEnv = envValue("BATCH_RUN_KIND");
        if (fromEnv != null) {
            return RunKind.valueOf(fromEnv.toUpperCase(java.util.Locale.ROOT));
        }
        return args.flag("backfill") ? RunKind.BACKFILL : RunKind.DAILY;
    }

    /**
     * 第几次运行：只由服务端在提交锁里分配，进程侧不猜。
     *
     * <p>命令行直跑没有服务端，按 1 写——那次运行在这套记录里就是「这个逻辑日的第一次」。</p>
     */
    private static Integer resolveRunSeq() {
        String fromEnv = envValue("BATCH_RUN_SEQ");
        if (fromEnv == null) {
            return 1;
        }
        try {
            return Integer.valueOf(fromEnv);
        } catch (NumberFormatException e) {
            // 环境变量被污染不该影响记账，退化成第一次
            return 1;
        }
    }

    private static String envValue(String key) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? null : value.trim();
    }

    static String env() {
        String logFile = System.getenv("BATCH_RUN_LOG");
        return logFile == null || logFile.isBlank() ? null : logFile.trim();
    }

    private static String truncate(String text, int max) {
        if (text == null) {
            return null;
        }
        String single = text.replaceAll("\\s+", " ").trim();
        return single.length() <= max ? single : single.substring(0, max - 3) + "...";
    }
}
