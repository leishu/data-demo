package com.demo.lake.batch.job;

import com.demo.lake.batch.IngestSourceGuard;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RetryableJobException;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.pipeline.PipelineLimits;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * 落地库存扫描：把落地区窗口内每天的目录物化成 {@code ops.data_readiness} 的 INVENTORY 行。
 *
 * <p>与 {@link ReadinessJob} 的分工：readiness 是调度闸门，只查 {@code --logical-date} 那一天、
 * 做 schema 抽样、写一条 {@code GATE} 行；readiness-scan 是观测链路，扫窗口内<b>每一天</b>、
 * 只列文件（不读内容），写一批 {@code INVENTORY} 行。两者共用同一张表，靠 {@code check_kind}
 * 区分，否则一次扫描会让闸门跳过 schema 校验直接放行（§5.3）。</p>
 *
 * <p>窗口内<b>目录不存在也写一行</b>：只列存在的目录，就永远无法区分「上游那天没投」和
 * 「根本没扫到」，页面的 {@code NO_DATA} 与 {@code UNKNOWN} 就分不开。行数 = {@code --days}
 * （不是目录数），缺目录写 {@code ready=false + reason=落地分区不存在}。</p>
 *
 * <p>单个目录读失败（权限、损坏）只让该目录写 {@code ready=false + reason}，不整批失败：
 * 一次扫描不该因为一天读不了就丢掉窗口里其余的天。但<b>整窗都读不到</b>是环境故障而不是
 * 「上游没投」——那种情况必须让作业失败，否则页面会把全部日期标成红点，运维去催一批根本
 * 不是上游责任的批次（§4.5「狼来了」）。根目录本身不存在同样按「落地区不可达」处理：
 * 路径配错时逐天判定只会安静地写出整窗 NO_DATA，比作业失败更难发现问题。</p>
 *
 * <p>列文件的深度与 {@code IngestJob} 一致（递归到底）：库存回答的是「ingest 会读到哪些文件」，
 * 两个口径一旦分叉，落地区多一层子目录就会出现「页面说没数据、数据却已入湖」。</p>
 *
 * <p>写失败同样是 {@link RetryableJobException}（与 ReadinessJob 一致）：库存行是页面 LANDING
 * 矩阵的唯一事实源，写不进去下一次扫描仍会是空，调度器必须能重试。</p>
 */
public class ReadinessScanJob implements LakeJob {

    private static final String DT_PREFIX = "dt=";
    private static final String PARQUET_SUFFIX = ".parquet";
    private static final String SUCCESS_MARKER = "_SUCCESS";
    private static final String SCAN_DEPTH_FILES = "files";
    private static final String SCAN_DEPTH_SAMPLE = "sample";
    private static final String READ_FAILURE = "读取落地区失败: ";

    /** 库存窗口的默认天数；与 {@link PipelineLimits#MAX_WINDOW_DAYS} 必须同值，由测试断言锁住 */
    public static final int DEFAULT_DAYS = PipelineLimits.MAX_WINDOW_DAYS;

    @Override
    public String name() {
        return LakeJobs.READINESS_SCAN;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) throws Exception {
        // 与 ingest / readiness 同一套来源校验：扫的是「这条落地链路」，不是任意目录
        String mode = IngestSourceGuard.mode(args, platformConfig);
        IngestSourceGuard.format(args, platformConfig);
        String sourceUri = IngestSourceGuard.sourceUri(args, platformConfig);
        IngestSourceGuard.validateFixture(mode, sourceUri,
                IngestSourceGuard.allowFixture(args, platformConfig), platformConfig);

        String scanDepth = args.get("scan-depth", SCAN_DEPTH_FILES).toLowerCase(Locale.ROOT);
        if (!SCAN_DEPTH_FILES.equals(scanDepth) && !SCAN_DEPTH_SAMPLE.equals(scanDepth)) {
            throw new IllegalArgumentException("scan-depth 只能取 files 或 sample: " + scanDepth
                    + "（旧的 --scan-depth 1 写法已作废）");
        }
        int days = args.getInt("days", DEFAULT_DAYS);
        if (days <= 0) {
            throw new IllegalArgumentException("--days 必须为正整数: " + days);
        }
        String runId = RunIds.resolve(args);
        String source = deriveSource(sourceUri);
        int minFiles = platformConfig.getInt("platform.readiness.min-files", 1);

        // 运行记录只需一个逻辑日（幂等键/租约用），取 UTC 今天；
        // INVENTORY 行的 logical_date 是「目录日」，与这条运行记录的运行日不是一回事
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate first = today.minusDays(days - 1L);

        System.out.println("[readiness-scan] 扫落地区 " + sourceUri + " source=" + source
                + " window=" + first + ".." + today + " (" + days + " 天) scan-depth=" + scanDepth);

        Path root = new Path(hadoopUri(sourceUri));
        FileSystem fileSystem = fileSystem(spark, root);
        // 根目录不存在 ≠「窗口内 92 天都没投」：路径配错/挂载没挂上时 exists(子目录) 一律返回 false，
        // 逐天判定只会安静地写出 92 行 NO_DATA，页面变成一整片「无数据」而没有任何失败信号。
        // 这里先探一次根目录，把它归到「落地区不可达」这条可重试失败上（§5.6）。
        if (!rootReachable(fileSystem, root)) {
            throw new RetryableJobException("落地区不可达（根目录不存在）: " + root
                    + "，本批 " + days + " 天不做库存（不写「上游没投」的假行）");
        }

        List<ReadinessWriter.Signal> signals = new ArrayList<>(days);
        int readFailures = 0;
        for (int i = 0; i < days; i++) {
            LocalDate date = first.plusDays(i);
            if (!scanDay(spark, fileSystem, root, source, date, runId, scanDepth, minFiles, signals)) {
                readFailures++;
            }
        }
        if (readFailures == days) {
            // 整窗读不到 = 落地区不可达（挂载/权限/HDFS），不是「上游 92 天都没投」：
            // 写 92 行 ready=false 会把页面变成一整片红点，比作业失败更难排查。
            throw new RetryableJobException("落地区整窗读取失败（" + days + " 天全部不可读）: " + sourceUri);
        }
        // 一批一次 append：逐行写会变成 92 次 Iceberg 提交，中断还会留下半批库存
        ReadinessWriter.recordAll(spark, platformConfig, signals);
        System.out.println("[readiness-scan] 完成: 写入 " + signals.size() + " 行 INVENTORY"
                + "（读取失败 " + readFailures + " 天）");
    }

    /**
     * 落地区文件系统。抽成一个方法只为一件事：**本地 `file://` 造不出「目录在、但列不出来」**——
     * `java.io.File` 在权限不足时安静返回 `false`（表现为"目录不存在"），只有 HDFS/S3 的
     * `listStatus` 才会抛 `AccessDenied`。失败路径的单测要能注入后者的行为，否则
     * 「整窗读不到判失败」这段逻辑在测试里就永远走不到（§5.6）。
     */
    FileSystem fileSystem(
            SparkSession spark,
            Path root) throws IOException {
        return root.getFileSystem(spark.sparkContext().hadoopConfiguration());
    }

    /**
     * 落地区根目录是否可访问；探测本身抛异常（权限、命名空间不可达）也按不可达处理。
     *
     * <p>不把探测异常当成「目录不存在」：两者都写不出可信库存，但前者要留给调度器重试。</p>
     */
    private static boolean rootReachable(
            FileSystem fileSystem,
            Path root) {
        try {
            return fileSystem.exists(root);
        } catch (IOException | RuntimeException e) {
            throw new RetryableJobException("落地区根目录探测失败（按不可达处理）: " + root
                    + " — " + e.getMessage());
        }
    }

    /**
     * 扫一个目录日，往 {@code signals} 追加一行 INVENTORY；目录不存在也写（ready=false）。
     *
     * @return 该目录是否读成功；false 表示该目录自身的读取失败（已按 ready=false 记录）
     */
    private static boolean scanDay(
            SparkSession spark,
            FileSystem fileSystem,
            Path root,
            String source,
            LocalDate date,
            String runId,
            String scanDepth,
            int minFiles,
            List<ReadinessWriter.Signal> signals) {
        Path partition = new Path(root, DT_PREFIX + date);
        boolean exists;
        try {
            exists = fileSystem.exists(partition);
        } catch (IOException | RuntimeException e) {
            signals.add(notReady(source, date, runId, READ_FAILURE + e.getMessage()));
            System.out.println("[readiness-scan] " + date + " 目录探测失败: " + e.getMessage());
            return false;
        }

        List<String> files = new ArrayList<>();
        long bytes = 0L;
        long newestMtime = 0L;
        Long arrivedMs = null;
        String arrivalBasis = null;
        if (exists) {
            try {
                // 递归列到底：`IngestJob.listParquetFiles` 也是 `listFiles(dir, true)`，库存必须和
                // 「ingest 会读到哪些文件」同口径——落地区一旦多一层子目录，非递归会让页面报
                // file_count=0 / 未就绪，而 ingest 照常入湖，两边就各说各话（§5.2）。
                RemoteIterator<LocatedFileStatus> iterator = fileSystem.listFiles(partition, true);
                while (iterator.hasNext()) {
                    FileStatus status = iterator.next();
                    String fileName = status.getPath().getName();
                    if (status.isFile() && fileName.endsWith(PARQUET_SUFFIX) && !fileName.startsWith("_")) {
                        files.add(status.getPath().toString());
                        bytes += status.getLen();
                        newestMtime = Math.max(newestMtime, status.getModificationTime());
                    }
                }
            } catch (IOException | RuntimeException e) {
                // 单个目录坏了不该丢掉窗口里其余的天（§5.6）；整窗都坏由调用方判成作业失败
                signals.add(notReady(source, date, runId, READ_FAILURE + e.getMessage()));
                System.out.println("[readiness-scan] " + date + " 列目录失败: " + e.getMessage());
                return false;
            }
            // 到达时刻：_SUCCESS 的 mtime 优先（上游按契约写在最后），否则取最新 parquet 的 mtime；
            // 空目录两者都不存在，arrived_ms/arrival_basis 保持 NULL，ready=false 已经说明了问题。
            // 读 _SUCCESS 元数据失败只降级成 FILE_MTIME（arrival_basis 会如实标出它不可用于 SLA）。
            if (successMarkerExists(fileSystem, partition)) {
                arrivedMs = successMarkerMtime(fileSystem, partition);
                arrivalBasis = arrivedMs == null ? null : "SUCCESS_MARKER";
            }
            if (arrivedMs == null && !files.isEmpty()) {
                arrivedMs = newestMtime;
                arrivalBasis = "FILE_MTIME";
            }
        }

        long fileCount = files.size();
        boolean ready = exists && fileCount >= minFiles;
        String reason = null;
        if (!exists) {
            reason = "落地分区不存在: " + partition;
        } else if (fileCount < minFiles) {
            reason = "parquet 文件数不足: " + fileCount + " < " + minFiles;
        }

        Timestamp latestEventTime = null;
        if (SCAN_DEPTH_SAMPLE.equals(scanDepth) && !files.isEmpty()) {
            latestEventTime = readLatestEventTime(spark, files);
        } else if (SCAN_DEPTH_SAMPLE.equals(scanDepth)) {
            System.out.println("[readiness-scan] " + date + " sample 模式但无 parquet 文件，latest_event_time 保持 NULL");
        }

        System.out.println("[readiness-scan] " + date + " exists=" + exists
                + " files=" + fileCount + " bytes=" + bytes
                + " ready=" + ready + " reason=" + reason
                + " arrival=" + arrivalBasis);
        // INVENTORY 行：check_kind 显式落 INVENTORY；files 模式 latest_event_time 写 NULL
        // （该语义是「抽样读到的最新事件时间」，库存模式不读文件就没有这个事实）
        signals.add(new ReadinessWriter.Signal(
                source, date, ready, reason, fileCount, latestEventTime, runId,
                ReadinessWriter.CHECK_KIND_INVENTORY, bytes, arrivedMs, arrivalBasis));
        return true;
    }

    /** 读不到的目录：一行 ready=false，库存列留空，不冒充「上游无数据」的数量。 */
    private static ReadinessWriter.Signal notReady(
            String source,
            LocalDate date,
            String runId,
            String reason) {
        return new ReadinessWriter.Signal(
                source, date, false, reason, 0L, null, runId,
                ReadinessWriter.CHECK_KIND_INVENTORY, null, null, null);
    }

    private static boolean successMarkerExists(
            FileSystem fileSystem,
            Path partition) {
        try {
            return fileSystem.exists(new Path(partition, SUCCESS_MARKER));
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    private static Long successMarkerMtime(
            FileSystem fileSystem,
            Path partition) {
        try {
            return fileSystem.getFileStatus(new Path(partition, SUCCESS_MARKER)).getModificationTime();
        } catch (IOException | RuntimeException e) {
            System.out.println("[readiness-scan] " + partition + " 读 _SUCCESS 元数据失败，降级为文件 mtime: "
                    + e.getMessage());
            return null;
        }
    }

    /** 从落地路径推导逻辑源名：取最后一段非 dt= 的目录名，如 orders。 */
    private static String deriveSource(String sourceUri) {
        String cleaned = sourceUri.replaceAll("/+$", "");
        int slash = cleaned.lastIndexOf('/');
        return slash >= 0 ? cleaned.substring(slash + 1) : cleaned;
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

    private static String hadoopUri(String sourceUri) {
        if (sourceUri.contains("://")) {
            return sourceUri;
        }
        return java.nio.file.Paths.get(sourceUri).toAbsolutePath().normalize().toUri().toString();
    }
}
