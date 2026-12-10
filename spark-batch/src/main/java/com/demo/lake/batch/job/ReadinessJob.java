package com.demo.lake.batch.job;

import com.demo.lake.batch.IngestSchemaGuard;
import com.demo.lake.batch.IngestSourceGuard;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RetryableJobException;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.cli.Args;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 数据就绪信号：只读检查落地区，不写业务数据。
 *
 * <p>检查项：分区存在、parquet 文件数达标、schema 契约兼容。
 * 结果追加写 {@code ops.data_readiness}（时间序列，最新一条生效）。
 * 调度器通过 lake-service 的 {@code /api/batch/readiness/{job}} 查询。</p>
 *
 * <p>退出码契约：本作业的全部价值就是「发布一条信号」，所以<b>信号没写进去就是失败</b>。
 * 表不存在 / append 失败一律抛 {@link RetryableJobException}（退出码 3，failure_class=RETRYABLE），
 * 不能像旁路记账那样只打一行提示就返回 0：那样服务侧会记 SUCCEEDED，同逻辑日的幂等键被占死，
 * 当天再也提交不出第二次检查（{@code (job, logical_date, run_kind)} 唯一），
 * 下游只能一直看到 STALE。落地分区不存在则是正常的「未就绪」结论，照常发布 ready=false 并返回 0。</p>
 */
public class ReadinessJob implements LakeJob {

    private static final String DT_PREFIX = "dt=";
    private static final String PARQUET_SUFFIX = ".parquet";
    private static final String SUCCESS_MARKER = "_SUCCESS";

    @Override
    public String name() {
        return LakeJobs.READINESS;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) throws Exception {
        // 与 ingest 走同一套来源校验：readiness 报告的是「这条落地链路能不能被入湖」，
        // 模式/格式/夹具路径任一不一致，信号就会指向另一个 source，下游拿它放行等于没拦
        String mode = IngestSourceGuard.mode(args, platformConfig);
        IngestSourceGuard.format(args, platformConfig);
        String sourceUri = IngestSourceGuard.sourceUri(args, platformConfig);
        IngestSourceGuard.validateFixture(mode, sourceUri,
                IngestSourceGuard.allowFixture(args, platformConfig), platformConfig);
        String logicalDateRaw = args.get("logical-date");
        if (logicalDateRaw == null || logicalDateRaw.isBlank()) {
            throw new IllegalArgumentException("readiness 必须提供 --logical-date YYYY-MM-DD");
        }
        LocalDate logicalDate = LocalDate.parse(logicalDateRaw.trim());
        String runId = RunIds.resolve(args);
        int minFiles = platformConfig.getInt("platform.readiness.min-files", 1);
        boolean requireSuccessMarker = platformConfig.getBoolean("platform.readiness.require-success-marker", false);

        System.out.println("[readiness] 检查落地区 " + sourceUri + " 逻辑日=" + logicalDate
                + " min-files=" + minFiles + " require-success-marker=" + requireSuccessMarker);

        String source = deriveSource(sourceUri);
        boolean ready = false;
        String reason = null;
        long fileCount = 0;
        Timestamp latestEventTime = null;

        try {
            Path root = new Path(hadoopUri(sourceUri));
            FileSystem fileSystem = root.getFileSystem(spark.sparkContext().hadoopConfiguration());
            Path partition = new Path(root, DT_PREFIX + logicalDate);

            if (!fileSystem.exists(partition)) {
                reason = "落地分区不存在: " + partition;
            } else if (requireSuccessMarker && !fileSystem.exists(new Path(partition, SUCCESS_MARKER))) {
                reason = "缺少 _SUCCESS 标记: " + partition;
            } else {
                List<String> files = listParquetFiles(fileSystem, partition);
                fileCount = files.size();
                if (fileCount < minFiles) {
                    reason = "parquet 文件数不足: " + fileCount + " < " + minFiles;
                } else {
                    // 抽样 schema 校验（只读，不写表）
                    Dataset<Row> sample = spark.read().parquet(files.get(0));
                    List<String> violations = IngestSchemaGuard.violations(sample.schema());
                    if (!violations.isEmpty()) {
                        reason = "schema 契约不兼容: " + String.join("; ", violations);
                    } else {
                        ready = true;
                        latestEventTime = readLatestEventTime(spark, files);
                    }
                }
            }
        } catch (Exception e) {
            // 落地区不可读、schema 抽样失败都写成 ready=false 的信号，
            // 让调度器看到「未就绪」而不是整条 readiness 作业失败、下游连信号都没有。
            reason = "读取落地区失败: " + e.getMessage();
        }

        System.out.println("[readiness] 结果: ready=" + ready + " reason=" + reason
                + " fileCount=" + fileCount);
        writeReadiness(spark, platformConfig, source, logicalDate, ready, reason, fileCount,
                latestEventTime, runId);
    }

    /** 从落地路径推导逻辑源名：取最后一段非 dt= 的目录名，如 orders。 */
    private static String deriveSource(String sourceUri) {
        String cleaned = sourceUri.replaceAll("/+$", "");
        int slash = cleaned.lastIndexOf('/');
        return slash >= 0 ? cleaned.substring(slash + 1) : cleaned;
    }

    private static List<String> listParquetFiles(
            FileSystem fileSystem,
            Path partition) throws IOException {
        List<String> files = new ArrayList<>();
        RemoteIterator<LocatedFileStatus> iterator = fileSystem.listFiles(partition, true);
        while (iterator.hasNext()) {
            FileStatus status = iterator.next();
            String fileName = status.getPath().getName();
            if (status.isFile() && fileName.endsWith(PARQUET_SUFFIX) && !fileName.startsWith("_")) {
                files.add(status.getPath().toString());
            }
        }
        Collections.sort(files);
        return files;
    }

    /** 抽样读最新事件时间；读不到就返回 null，不就绪判断失败。 */
    private static Timestamp readLatestEventTime(
            SparkSession spark,
            List<String> files) {
        try {
            Row row = spark.read().parquet(files.toArray(new String[0]))
                    .select(org.apache.spark.sql.functions.max("event_time").alias("latest"))
                    .head();
            Object value = row.get(0);
            return value == null ? null : (Timestamp) value;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private void writeReadiness(
            SparkSession spark,
            PlatformConfig platformConfig,
            String source,
            LocalDate logicalDate,
            boolean ready,
            String reason,
            long fileCount,
            Timestamp latestEventTime,
            String runId) {
        TableRef table = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        if (!spark.catalog().tableExists(table.fqn())) {
            // 没表 = 这一轮检查的结论发布不出去，作业不能算成功（理由见类注释）
            throw new RetryableJobException("就绪信号表不存在，先跑一次 init: " + table.fqn());
        }
        StructType schema = new StructType()
                .add("source", DataTypes.StringType, false)
                .add("logical_date", DataTypes.DateType, false)
                .add("ready", DataTypes.BooleanType, false)
                .add("reason", DataTypes.StringType, true)
                .add("file_count", DataTypes.LongType, false)
                .add("latest_event_time", DataTypes.TimestampType, true)
                .add("checked_ms", DataTypes.LongType, false)
                .add("run_id", DataTypes.StringType, false);

        Row row = RowFactory.create(
                source,
                java.sql.Date.valueOf(logicalDate),
                ready,
                reason,
                fileCount,
                latestEventTime,
                Instant.now().toEpochMilli(),
                runId);
        try {
            spark.createDataFrame(Collections.singletonList(row), schema)
                    .writeTo(table.fqn())
                    .append();
            System.out.printf("[readiness] 已写入 %s source=%s date=%s ready=%s%n",
                    table.fqn(), source, logicalDate, ready);
        } catch (Exception e) {
            // 写不进去不是「旁路失败」：信号没落地，下游永远等不到，必须让调度器看到可重试的失败
            System.out.println("[readiness] 写入失败: " + e.getMessage());
            throw new RetryableJobException("写就绪信号失败: " + e.getMessage(), e);
        }
    }

    private static String hadoopUri(String sourceUri) {
        if (sourceUri.contains("://")) {
            return sourceUri;
        }
        return java.nio.file.Paths.get(sourceUri).toAbsolutePath().normalize().toUri().toString();
    }
}
