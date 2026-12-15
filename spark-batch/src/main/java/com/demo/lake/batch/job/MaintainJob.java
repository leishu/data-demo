package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupFreshnessGuard;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * 表维护，拆成两组语义（G03_DESIGN §3.6.3）：
 *
 * <ul>
 *   <li><b>安全压缩</b>（{@code --compact}，默认）：合并小文件 + 重写 manifest；可以每天跑。</li>
 *   <li><b>破坏性清理</b>（{@code --cleanup}）：清过期快照 + 删孤儿文件；必须带 {@code --approval}
 *       并通过 {@link BackupFreshnessGuard} 的新鲜备份门，不通过抛 {@link BlockingJobException}（退出码 4）。</li>
 * </ul>
 *
 * <p>{@code --job all} 里的 maintain 不带 {@code --cleanup}，因此只跑安全压缩，避免全链路顺手清快照。</p>
 *
 * <p>对象存储的 bucket lifecycle 只能按前缀/时间删，不知道文件是否还被快照引用；
 * remove_orphan_files 才是「引用感知」的清理，和生命周期规则互补（见 docs/STORAGE.md）。</p>
 */
public class MaintainJob implements LakeJob {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int DEFAULT_SNAPSHOT_RETENTION_DAYS = 7;
    private static final int DEFAULT_RETAIN_LAST = 10;
    private static final int DEFAULT_ORPHAN_RETENTION_HOURS = 240;
    private static final String SNAPSHOT_RETENTION_DAYS_CONFIG = "platform.maintain.snapshot-retention-days";
    private static final String RETAIN_LAST_CONFIG = "platform.maintain.retain-last";
    private static final String ORPHAN_RETENTION_HOURS_CONFIG = "platform.maintain.orphan-retention-hours";

    // 表名必须写三段式 catalog.db.table：Iceberg 1.11 会先按第一段找 catalog，
    // 两段式 db.table 会触发 "Failed to load catalog: <db>" 的 WARN 再回退默认 catalog。
    private static final String REWRITE_DATA_FILES =
            "CALL %s.system.rewrite_data_files(table => '%s', "
            + "options => map('min-input-files', '2', 'target-file-size-bytes', '33554432'))";
    private static final String REWRITE_MANIFESTS = "CALL %s.system.rewrite_manifests(table => '%s')";
    private static final String EXPIRE_SNAPSHOTS =
            "CALL %s.system.expire_snapshots(table => '%s', "
            + "older_than => TIMESTAMP '%s', retain_last => %d)";
    private static final String REMOVE_ORPHAN_FILES =
            "CALL %s.system.remove_orphan_files(table => '%s', "
            + "older_than => TIMESTAMP '%s')";
    /** ? 绑定表名，%s 是元数据表全名 */
    private static final String FILE_STATS =
            "SELECT ? AS tbl, count(*) AS file_cnt, "
            + "sum(file_size_in_bytes) AS total_bytes, "
            + "cast(avg(file_size_in_bytes) AS bigint) AS avg_file_bytes "
            + "FROM %s";

    @Override
    public String name() {
        return LakeJobs.MAINTAIN;
    }

    /** 是否执行破坏性清理（只由 --cleanup 打开） */
    static boolean isCleanup(Args args) {
        return args.flag("cleanup");
    }

    /** 是否执行安全压缩（默认执行；只给 --cleanup 时不再顺带压缩） */
    static boolean isCompact(Args args) {
        return args.flag("compact") || !args.flag("cleanup");
    }

    /**
     * 保留参数 fail fast（G03_DESIGN §3.3.2 / docs/STORAGE.md）：
     * 孤儿文件保留时长必须不小于快照窗口 + 24h，否则会删掉时间旅行仍可能引用的文件。
     */
    static void validateRetention(
            int snapshotRetentionDays,
            int retainLast,
            int orphanRetentionHours) {
        if (snapshotRetentionDays < 1) {
            throw new BlockingJobException(
                    SNAPSHOT_RETENTION_DAYS_CONFIG + " 必须 >= 1: " + snapshotRetentionDays);
        }
        if (retainLast < 1) {
            throw new BlockingJobException(RETAIN_LAST_CONFIG + " 必须 >= 1: " + retainLast);
        }
        long minOrphanHours = snapshotRetentionDays * 24L + 24L;
        if (orphanRetentionHours < minOrphanHours) {
            throw new BlockingJobException(String.format(
                    "%s 必须 >= snapshot-retention-days * 24 + 24（当前 %d < %d；"
                            + "7 天窗口至少 192h，示例统一用 240）",
                    ORPHAN_RETENTION_HOURS_CONFIG, orphanRetentionHours, minOrphanHours));
        }
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        String catalog = platformConfig.catalogName();
        String db = platformConfig.database();
        boolean cleanup = isCleanup(args);
        boolean compact = isCompact(args);

        int snapshotRetentionDays = args.getInt("snapshot-retention-days",
                platformConfig.getInt(SNAPSHOT_RETENTION_DAYS_CONFIG, DEFAULT_SNAPSHOT_RETENTION_DAYS));
        int retainLast = args.getInt("retain-last",
                platformConfig.getInt(RETAIN_LAST_CONFIG, DEFAULT_RETAIN_LAST));
        int orphanRetentionHours = args.getInt("orphan-retention-hours",
                platformConfig.getInt(ORPHAN_RETENTION_HOURS_CONFIG, DEFAULT_ORPHAN_RETENTION_HOURS));
        validateRetention(snapshotRetentionDays, retainLast, orphanRetentionHours);

        String approval = null;
        if (cleanup) {
            approval = BackupFreshnessGuard.requireApproval(args, LakeJobs.MAINTAIN);
            BackupFreshnessGuard.verify(args, platformConfig, LakeJobs.MAINTAIN, gateTables(platformConfig));
        }

        String runId = RunIds.resolve(args);
        String snapshotOlderThan = LocalDateTime.now(ZoneOffset.UTC)
                .minusDays(snapshotRetentionDays).format(TS);
        String orphanOlderThan = LocalDateTime.now(ZoneOffset.UTC)
                .minusHours(orphanRetentionHours).format(TS);
        System.out.printf("[maintain] run_id=%s mode=%s%s%n", runId,
                compact ? "compact" : "",
                cleanup ? (compact ? "+cleanup" : "cleanup") : "");

        for (String table : new String[]{LakeTables.BRONZE_ORDERS, LakeTables.SILVER_ORDERS,
                LakeTables.GOLD_DAILY_REVENUE}) {
            String qualified = catalog + "." + db + "." + table;
            System.out.println("[maintain] ===== " + table + " =====");
            printFileStats(spark, TableRef.of(platformConfig, table));

            if (compact) {
                // 1) 合并小文件：min-input-files 调小，让本地小数据集也能看到效果
                //    注意：如果每个分区只有 1 个文件，没有"小文件问题"可治，返回 0 是正常的
                Dataset<Row> rewriteResult = spark.sql(String.format(REWRITE_DATA_FILES, catalog, qualified));
                rewriteResult.show(false);
                // 存储过程返回的计数列类型是 Integer，别直接 getLong
                Object rewrittenCount = rewriteResult.select("rewritten_data_files_count").head().get(0);
                long rewritten = rewrittenCount == null ? 0L : ((Number) rewrittenCount).longValue();
                if (rewritten == 0 && args.flag("verbose")) {
                    System.out.println("  — 没有可合并的文件组（每个分区文件数 < min-input-files=2）。"
                            + "连续多天 append 之后再跑一次就能看到合并效果。");
                }

                // 2) 重写 manifest，控制元数据规模
                spark.sql(String.format(REWRITE_MANIFESTS, catalog, qualified)).show(false);
            }

            if (cleanup) {
                System.out.printf("AUDIT event=maintain.cleanup.plan run_id=%s table=%s approval=%s "
                                + "snapshot_retention_days=%d retain_last=%d orphan_retention_hours=%d "
                                + "snapshot_older_than=%s orphan_older_than=%s%n",
                        runId, table, approval, snapshotRetentionDays, retainLast, orphanRetentionHours,
                        snapshotOlderThan, orphanOlderThan);

                // 3) 清理过期快照：时间窗口 + 最少保留个数双约束
                spark.sql(String.format(EXPIRE_SNAPSHOTS, catalog, qualified, snapshotOlderThan, retainLast))
                        .show(false);

                // 4) 清孤儿文件：只删「没有被任何有效快照引用」且早于阈值的文件
                spark.sql(String.format(REMOVE_ORPHAN_FILES, catalog, qualified, orphanOlderThan))
                        .show(false);

                System.out.printf("AUDIT event=maintain.cleanup.done run_id=%s table=%s approval=%s%n",
                        runId, table, approval);
            }

            printFileStats(spark, TableRef.of(platformConfig, table));
        }
    }

    private static List<String> gateTables(PlatformConfig platformConfig) {
        String database = platformConfig.database();
        return List.of(
                database + "." + LakeTables.BRONZE_ORDERS,
                database + "." + LakeTables.SILVER_ORDERS,
                database + "." + LakeTables.GOLD_DAILY_REVENUE);
    }

    private void printFileStats(SparkSession spark, TableRef table) {
        spark.sql(String.format(FILE_STATS, table.metadata("files")), new Object[]{table.table()}).show(false);
    }
}
