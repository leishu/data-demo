package com.demo.lake.batch;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.RetryableJobException;
import com.demo.lake.batch.job.AuditRetentionJob;
import com.demo.lake.batch.job.EvolveJob;
import com.demo.lake.batch.job.FixtureSourceJob;
import com.demo.lake.batch.job.IngestJob;
import com.demo.lake.batch.job.InitJob;
import com.demo.lake.batch.job.MaintainJob;
import com.demo.lake.batch.job.QualityJob;
import com.demo.lake.batch.job.ReadinessJob;
import com.demo.lake.batch.job.ReadinessScanJob;
import com.demo.lake.batch.job.RestoreVerifyJob;
import com.demo.lake.batch.job.RetentionJob;
import com.demo.lake.batch.job.ShowJob;
import com.demo.lake.batch.job.TransformJob;
import com.demo.lake.batch.job.VerifySqlJob;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.SparkSession;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 批处理统一入口。
 *
 * <pre>
 * mvn -pl spark-batch -am exec:java -Dexec.args="--job init"
 * mvn -pl spark-batch -am exec:java -Dexec.args="--job ingest --ingest-source data/fixtures/orders --ingest-mode fixture --allow-fixture"
 * mvn -pl spark-batch -am exec:java -Dexec.args="--job transform"
 * mvn -pl spark-batch -am exec:java -Dexec.args="--job maintain"
 * mvn -pl spark-batch -am exec:java -Dexec.args="--job show"
 * </pre>
 *
 * <p>每次运行结束都会往 {@code ops.batch_runs} 落一行终态记录（可用 {@code --no-record} 关掉）。
 * 记账失败不会改变退出码：作业结果以真实退出码为准，旁路失败只打提示。</p>
 */
public final class BatchApp {

    private static final Map<String, LakeJob> JOBS = new LinkedHashMap<>();

    static {
        register(new InitJob());
        register(new IngestJob());
        register(new FixtureSourceJob());
        register(new TransformJob());
        register(new EvolveJob());
        register(new MaintainJob());
        register(new ShowJob());
        register(new VerifySqlJob());
        register(new RestoreVerifyJob());
        register(new QualityJob());
        register(new RetentionJob());
        register(new ReadinessJob());
        register(new ReadinessScanJob());
        register(new AuditRetentionJob());
    }

    private static void register(LakeJob job) {
        JOBS.put(job.name(), job);
    }

    public static void main(String[] argv) {
        Args args = Args.parse(argv);
        applyRunContext(args);
        if (args.flag("help")) {
            printUsage();
            return;
        }

        // 命令行覆盖必须发生在配置加载之前
        if (args.has("warehouse")) {
            System.setProperty("platform.warehouse", args.get("warehouse"));
        }
        if (args.has("catalog-type")) {
            System.setProperty("platform.catalog.type", args.get("catalog-type"));
        }
        if (args.has("hive-uri")) {
            System.setProperty("platform.hive.uri", args.get("hive-uri"));
        }

        Path conf = args.has("conf") ? Paths.get(args.get("conf")) : null;
        PlatformConfig platformConfig = PlatformConfig.load(conf);

        List<String> plan = resolvePlan(args);
        String runId = args.flag("backfill") ? RunIds.resolveBackfill(args) : RunIds.resolve(args);
        // 回填：作业内部（如 ingest 往 bronze 写 run_id）读到的必须是同一个 ID
        args.put(RunIds.ARG, runId);
        Instant startedAt = Instant.now();
        System.out.println("======================================================");
        System.out.println(" lakehouse batch | run=" + runId + " job=" + plan);
        System.out.println(" " + platformConfig.describe());
        System.out.println("======================================================");

        SparkSession spark = SparkSessionFactory.create(platformConfig, "lakehouse-batch");
        BatchRunStatus status = BatchRunStatus.SUCCEEDED;
        int exitCode = 0;
        String message = "完成";
        try {
            for (String name : plan) {
                LakeJob job = JOBS.get(name);
                long start = System.currentTimeMillis();
                System.out.printf("%n>>> [%s] 开始%n", name);
                job.run(spark, platformConfig, args);
                LineageWriter.record(spark, platformConfig, runId, name);
                System.out.printf("<<< [%s] 完成，耗时 %.1fs%n", name, (System.currentTimeMillis() - start) / 1000.0);
            }
        } catch (Exception e) {
            status = BatchRunStatus.FAILED;
            // 退出码契约：BlockingJobException→4（阻断下游），RetryableJobException→3（可重试），其余→1
            if (e instanceof BlockingJobException) {
                exitCode = 4;
            } else if (e instanceof RetryableJobException) {
                exitCode = 3;
            } else {
                exitCode = 1;
            }
            message = "作业失败: " + e.getMessage();
            System.err.println("作业失败: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // 必须在 spark.stop() 之前写：记账要复用同一个 session
            RunRecordWriter.record(spark, platformConfig, args, runId, String.join(" ", argv),
                    status, exitCode, startedAt, message);
            if (!args.flag("keep-session")) {
                spark.stop();
            }
        }
        // 在 finally（记账 + spark.stop()）之后退出，让执行器拿到真实退出码
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    /**
     * 把 lake-service 注入的运行上下文补进参数。
     *
     * <p>服务端不能给所有作业统一追加 {@code --logical-date}：{@code IngestJob} 在
     * 日常模式会明确拒绝该参数。所以只对需要它的作业补参数，其余作业通过环境变量
     * 归档逻辑日（{@link RunRecordWriter} 直接读环境变量）。</p>
     */
    private static void applyRunContext(Args args) {
        String logicalDate = env("BATCH_LOGICAL_DATE");
        String runKind = env("BATCH_RUN_KIND");
        if (logicalDate == null) {
            return;
        }
        boolean backfill = "BACKFILL".equalsIgnoreCase(runKind);
        String job = args.job();
        if (backfill) {
            args.put("backfill", "true");
        }
        // readiness 必须显式知道逻辑日；backfill 的 ingest 也要求 --logical-date
        if ((backfill || LakeJobs.READINESS.equals(job)) && !args.has("logical-date")) {
            args.put("logical-date", logicalDate);
        }
        if (backfill && !args.has("backfill-key")) {
            String key = (job + "-" + logicalDate).replaceAll("[^A-Za-z0-9_-]", "-");
            args.put("backfill-key", key);
        }
    }

    private static String env(String key) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? null : value.trim();
    }

    /** 包可见是为了让单测能锁住 all 的作业顺序，避免新作业加进来后忘记串进链路 */
    static List<String> resolvePlan(Args args) {
        String job = args.job();
        if (LakeJobs.ALL.equals(job)) {
            List<String> plan = new ArrayList<>(Arrays.asList(LakeJobs.INIT, LakeJobs.INGEST, LakeJobs.TRANSFORM));
            if (args.flag("evolve")) {
                plan.add(LakeJobs.EVOLVE);
            }
            // 数据质量是链路验收：脏数据在这里阻断，不让它悄悄流到巡检结果里
            plan.addAll(Arrays.asList(LakeJobs.QUALITY, LakeJobs.MAINTAIN, LakeJobs.SHOW));
            return plan;
        }
        if (!JOBS.containsKey(job)) {
            throw new IllegalArgumentException("未知 job: " + job + "，可选: " + JOBS.keySet() + " / " + LakeJobs.ALL);
        }
        return List.of(job);
    }

    private static void printUsage() {
        System.out.println("用法: --job <" + String.join("|", JOBS.keySet()) + "|" + LakeJobs.ALL + "> [选项]");
        System.out.println();
        System.out.println("通用选项:");
        System.out.println("  --conf <file>         指定配置文件（默认 conf/platform.properties，存在才生效）");
        System.out.println("  --warehouse <uri>     覆盖仓库路径，如 s3a://lake/warehouse、/data/warehouse");
        System.out.println("  --catalog-type <t>    hadoop | hive");
        System.out.println("  --hive-uri <uri>      thrift://hms:9083");
        System.out.println("  --keep-session       结束后不调用 spark.stop()（调试用；job 之间本来就复用同一个 session）");
        System.out.println("  --run-id <id>         指定运行 ID（服务端拉起时由 BATCH_RUN_ID 环境变量注入）");
        System.out.println("  --no-record           不往 ops.batch_runs 写运行记录");
        System.out.println();
        System.out.println("ingest:");
        System.out.println("  --backfill            回填模式：只读 --logical-date，按 --backfill-key 幂等");
        System.out.println("  --logical-date <date> 回填逻辑日 YYYY-MM-DD（回填时必填）");
        System.out.println("  --backfill-key <key>  回填幂等键：run_id = backfill-<key>（回填时必填）");
        System.out.println("  --days <n>            显式读取最近 n 个 UTC 自然日（缺省按 bronze 的 max(source_dt) 水位线增量）");
        System.out.println("  --ingest-source <uri> 覆盖 platform.ingest.source.uri（必填）");
        System.out.println("  --ingest-mode <m>     external(默认) | fixture（需 --allow-fixture）");
        System.out.println("  --ingest-format <f>   落地格式，当前只支持 parquet");
        System.out.println();
        System.out.println("fixture-source（显式测试替身，不进服务白名单）:");
        System.out.println("  --ingest-mode fixture 必须显式声明 fixture 模式（配置文件里写 platform.ingest.mode=fixture 也可以）");
        System.out.println("  --allow-fixture       必须显式带上，且 source.uri 里要有 fixtures/ 路径段");
        System.out.println("  --days <n>            生成最近 n 天夹具，默认 7");
        System.out.println("  --orders-per-day <n>  夹具每天订单数，默认 2000");
        System.out.println();
        System.out.println("maintain:");
        System.out.println("  --compact             只做安全压缩：合并小文件 + 重写 manifest（默认行为，可每天跑）");
        System.out.println("  --cleanup             清理过期快照 + 孤儿文件；需要 --approval + 新鲜备份门（退出码 4 阻断）");
        System.out.println("  --approval <ticket>   破坏性操作的审批号（--cleanup 必填）");
        System.out.println("  --snapshot-retention-days <n> 快照时间窗口天数，默认 7（platform.maintain.snapshot-retention-days）");
        System.out.println("  --retain-last <n>     过期快照时至少保留最近 n 个，默认 10");
        System.out.println("  --orphan-retention-hours <n> 孤儿文件清理阈值，默认 240（必须 >= 窗口*24+24）");
        System.out.println("  --force --reason <r>  仅 break-glass：需 platform.backup.allow-force=true 且审计");
        System.out.println();
        System.out.println("verify-sql:");
        System.out.println("  --sql-file <path>     用 Spark 校验 ad-hoc SQL（跳过 @trino-only 语句）");
        System.out.println();
        System.out.println("restore-verify（只读，恢复后校验）:");
        System.out.println("  --manifest <path>     必填：备份 manifest.json（只支持同批次冷备份；跨批次退出码 4）");
        System.out.println("                        对比 snapshot_id / 行数 / 分区数 / schema_hash / metrics（至少 gmv）");
        System.out.println();
        System.out.println("quality:");
        System.out.println("  --inject-faults       演示用：先注入重复单 + 负金额，再跑检查（预期 FAILED）");
        System.out.println();
        System.out.println("readiness:");
        System.out.println("  --logical-date <date> 检查哪个逻辑日的落地区（必填）");
        System.out.println("  --ingest-source <uri> 覆盖 platform.ingest.source.uri");
        System.out.println();
        System.out.println("retention:");
        System.out.println("  --retention-days <n>  覆盖 GovernanceCatalog 的保留天数（演示/回归用）");
        System.out.println("  --execute             真正删除旧分区；默认 dry-run 只列出待删分区");
        System.out.println("  --approval <ticket>   --execute 必填：审批号（同时要求新鲜备份门通过）");
        System.out.println();
        System.out.println("audit-retention（审计清理，唯一合法删除审计事件的路径；不进 --job all）:");
        System.out.println("  --retention-days <n>  保留天数，默认 180（platform.audit.event-retention-days）");
        System.out.println("  --batch-size <n>      每批删除行数，默认 1000（每批先写 audit.purged 再删）");
        System.out.println("  --execute             真正删除；默认 dry-run 只统计待删/受保全行数");
        System.out.println("  --approval <ticket>   --execute 必填：审批号（缺了退出码 4）");
        System.out.println("  连接参数走 platform.audit-db.{url,user,password}（独立维护账号 lake_audit_maintenance）");
        System.out.println();
        System.out.println("示例:");
        System.out.println("  --job fixture-source --ingest-mode fixture --allow-fixture --ingest-source data/fixtures/orders --days 7 --orders-per-day 3000");
        System.out.println("  --job ingest --ingest-source s3a://lake/landing/orders");
        System.out.println("  --job all --ingest-mode fixture --ingest-source data/fixtures/orders --allow-fixture");
    }

    private BatchApp() {
    }
}
