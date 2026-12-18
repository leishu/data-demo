package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupFreshnessGuard;
import com.demo.lake.batch.BackupManifest;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.governance.AssetDefinition;
import com.demo.lake.common.governance.GovernanceCatalog;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 按资产目录登记的保留期删除旧分区；默认 dry-run 只列出待删分区。
 *
 * <p>不碰业务表结构，只用普通 DELETE 按分区键过滤。执行前后都往 {@code ops.retention_audit}
 * 写审计事件，dry-run 也留痕，便于回答「谁在什么时候评估过哪些分区」。</p>
 *
 * <p>另有一条 ops 表清理：{@code ops.data_readiness} 是时间序列（每次扫描追加一个窗口），
 * 按 {@code checked_ms} 只保留最近 30 天，且只删 {@code check_kind='INVENTORY'} 的库存行——
 * 不能用 {@code logical_date} 删，一次扫描会写整个窗口，按业务日删会把最新一批仍需要的日期删掉；
 * 也不能连 GATE 行一起删，那是调度闸门的信号（量级小，不参与库存膨胀）。</p>
 */
public class RetentionJob implements LakeJob {

    /** 分区表达式：bronze/silver 用 event_time 的日期，gold 用 dt。都是普通 SQL，不依赖隐藏分区函数 */
    private static final Map<String, String> PARTITION = Map.of(
            LakeTables.BRONZE_ORDERS, "CAST(event_time AS DATE)",
            LakeTables.SILVER_ORDERS, "CAST(event_time AS DATE)",
            LakeTables.GOLD_DAILY_REVENUE, "dt");

    /** 库存表保留天数：默认 30，可用 platform.pipeline.readiness-retention-days 覆盖 */
    static final int READINESS_RETENTION_DAYS = 30;
    private static final String READINESS_RETENTION_CONFIG = "platform.pipeline.readiness-retention-days";
    private static final String READINESS_CHECK_KIND = "INVENTORY";
    private static final String EVENT_DONE = "retention.done";

    @Override
    public String name() {
        return LakeJobs.RETENTION;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        boolean dryRun = !args.flag("execute");
        if (args.has("retention-days")) {
            int overrideDays = args.getInt("retention-days", 0);
            if (overrideDays <= 0) {
                // 0/负数会让 cutoff 落到今天甚至未来，命中全部分区并真实删除；宁可让作业失败
                throw new IllegalArgumentException("--retention-days 必须为正整数: " + overrideDays);
            }
        }
        String approval = null;
        if (!dryRun) {
            approval = BackupFreshnessGuard.requireApproval(args, LakeJobs.RETENTION);
            BackupManifest manifest = BackupFreshnessGuard.verify(
                    args, platformConfig, LakeJobs.RETENTION, gateTables(platformConfig));
            if (manifest != null && manifest.isLegalHold()) {
                throw new BlockingJobException(
                        "备份 manifest 标记 retention.legal_hold=true，禁止 retention --execute（backup_id="
                                + manifest.backupId() + "）");
            }
        }
        String runId = RunIds.resolve(args);
        TableRef target = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.RETENTION_AUDIT);
        if (!spark.catalog().tableExists(target.fqn())) {
            throw new IllegalStateException("保留审计表不存在，先跑一次 init: " + target.fqn());
        }

        List<Row> audit = new ArrayList<>();
        for (AssetDefinition asset : GovernanceCatalog.ASSETS) {
            String table = asset.getTable();
            String partition = PARTITION.get(table);
            if (partition == null || !spark.catalog().tableExists(TableRef.of(platformConfig, table).fqn())) {
                continue;
            }
            int days = args.getInt("retention-days", asset.getRetentionDays());
            String fqn = TableRef.of(platformConfig, table).fqn();
            String predicate = partition + " < date_sub(current_date(), " + days + ")";

            audit.add(auditRow(runId, "retention.start", table, dryRun, 0, 0,
                    "retention=" + days + "d dry_run=" + dryRun + approvalSuffix(approval),
                    System.currentTimeMillis()));
            auditLine("retention.start", runId, table, dryRun, 0, 0, approval);

            List<Row> partitions = spark.sql("SELECT CAST(" + partition + " AS STRING) AS part, count(*) AS rows "
                    + "FROM " + fqn + " WHERE " + predicate + " GROUP BY " + partition + " ORDER BY " + partition)
                    .collectAsList();
            int count = partitions.size();
            long rows = 0;
            List<String> names = new ArrayList<>();
            for (Row row : partitions) {
                names.add(row.getString(0) + "(" + row.getLong(1) + ")");
                rows += row.getLong(1);
            }
            String detail = String.join(", ", names);
            System.out.printf("[retention] %s table=%s retention=%dd partitions=%d rows=%d => %s%n",
                    dryRun ? "DRY-RUN" : "EXECUTE", table, days, count, rows,
                    detail.isEmpty() ? "-" : detail);

            if (!dryRun && !partitions.isEmpty()) {
                spark.sql("DELETE FROM " + fqn + " WHERE " + predicate);
                System.out.printf("[retention] 已删除 %s 的 %d 个旧分区（%d 行）%n", table, count, rows);
            }
            audit.add(auditRow(runId, EVENT_DONE, table, dryRun, count, rows,
                    detail + approvalSuffix(approval), System.currentTimeMillis()));
            auditLine(EVENT_DONE, runId, table, dryRun, count, rows, approval);
        }
        retainReadiness(spark, platformConfig, runId, dryRun, approval, audit);

        writeAudit(spark, target, audit);
        int totalPartitions = 0;
        long totalRows = 0;
        for (Row row : audit) {
            if (EVENT_DONE.equals(row.getString(1))) {
                totalPartitions += row.getInt(4);
                totalRows += row.getLong(5);
            }
        }
        System.out.printf("[retention] %s 完成（run_id=%s，待删批次/分区 %d 个 / %d 行，审计事件 %d 条）%n",
                dryRun ? "DRY-RUN" : "EXECUTE", runId, totalPartitions, totalRows, audit.size());
    }

    /**
     * 库存表保留：按 {@code checked_ms} 只留最近 N 天，且只删 {@code check_kind='INVENTORY'} 行。
     *
     * <p>一次扫描会把整个窗口写成一批（共享一个 {@code checked_ms}），所以清理单位是「批次」而不是
     * 业务日：只要最新一批还在保留期内，窗口里每个日期仍有最新库存行可读。GATE 行是调度闸门信号，
     * 与库存混在同一张表，但这条清理不能误删它。</p>
     */
    private void retainReadiness(
            SparkSession spark,
            PlatformConfig platformConfig,
            String runId,
            boolean dryRun,
            String approval,
            List<Row> audit) {
        TableRef readiness = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        String table = LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS;
        if (!spark.catalog().tableExists(readiness.fqn())) {
            System.out.println("[retention] 跳过 " + table + "：表不存在");
            return;
        }
        int days = platformConfig.getInt(READINESS_RETENTION_CONFIG, READINESS_RETENTION_DAYS);
        if (days <= 0) {
            // 0/负数会把 cutoff 推到未来，等于清空整张库存表；宁可让作业失败
            throw new IllegalArgumentException(READINESS_RETENTION_CONFIG + " 必须为正整数: " + days);
        }
        long cutoffMs = System.currentTimeMillis() - Duration.ofDays(days).toMillis();
        String predicate = "check_kind = '" + READINESS_CHECK_KIND + "' AND checked_ms < " + cutoffMs;
        String detail = "retention=" + days + "d cutoff=" + Instant.ofEpochMilli(cutoffMs)
                + " kind=" + READINESS_CHECK_KIND;

        audit.add(auditRow(runId, "retention.start", table, dryRun, 0, 0,
                detail + " dry_run=" + dryRun + approvalSuffix(approval), System.currentTimeMillis()));
        auditLine("retention.start", runId, table, dryRun, 0, 0, approval);

        Row counts = spark.sql("SELECT count(*) AS row_cnt, count(DISTINCT checked_ms) AS batch_cnt FROM "
                + readiness.fqn() + " WHERE " + predicate).head();
        long rows = counts.getLong(0);
        int batches = (int) counts.getLong(1);
        System.out.printf("[retention] %s table=%s retention=%dd batches=%d rows=%d => cutoff=%s%n",
                dryRun ? "DRY-RUN" : "EXECUTE", table, days, batches, rows, Instant.ofEpochMilli(cutoffMs));

        if (!dryRun && rows > 0) {
            spark.sql("DELETE FROM " + readiness.fqn() + " WHERE " + predicate);
            System.out.printf("[retention] 已删除 %s 的 %d 个旧批次（%d 行）%n", table, batches, rows);
        }
        audit.add(auditRow(runId, EVENT_DONE, table, dryRun, batches, rows,
                detail + approvalSuffix(approval), System.currentTimeMillis()));
        auditLine(EVENT_DONE, runId, table, dryRun, batches, rows, approval);
    }

    private static String approvalSuffix(String approval) {
        return approval == null ? "" : " approval=" + approval;
    }

    /** 保留作业可能删除的目标表：三张业务资产 + ops.data_readiness（库存清理） */
    private static List<String> gateTables(PlatformConfig platformConfig) {
        List<String> tables = new ArrayList<>();
        for (AssetDefinition asset : GovernanceCatalog.ASSETS) {
            tables.add(platformConfig.database() + "." + asset.getTable());
        }
        tables.add(LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS);
        return tables;
    }

    private static Row auditRow(String runId, String event, String table, boolean dryRun,
                                int partitions, long rows, String detail, long recordedAt) {
        return RowFactory.create(runId, event, table, dryRun, partitions, rows, recordedAt, detail);
    }

    /** 结构化审计行：和 lake-service 的 AuditService 同款 key=value，便于被日志采集系统解析 */
    private static void auditLine(String event, String runId, String table, boolean dryRun,
                                  int partitions, long rows, String approval) {
        System.out.printf("AUDIT event=%s run_id=%s table=%s dry_run=%s approval=%s partitions=%d rows=%d%n",
                event, runId, table, dryRun, approval == null ? "-" : approval, partitions, rows);
    }

    private void writeAudit(
            SparkSession spark,
            TableRef target,
            List<Row> rows) {
        if (rows.isEmpty()) {
            return;
        }
        StructType schema = new StructType()
                .add("run_id", DataTypes.StringType, false)
                .add("event", DataTypes.StringType, false)
                .add("table_name", DataTypes.StringType, false)
                .add("dry_run", DataTypes.BooleanType, false)
                .add("partitions", DataTypes.IntegerType, false)
                .add("row_count", DataTypes.LongType, false)
                .add("audited_ms", DataTypes.LongType, false)
                .add("detail", DataTypes.StringType, true);
        try {
            spark.createDataFrame(rows, schema).writeTo(target.fqn()).append();
        } catch (Exception e) {
            // 审计是合规证据，写不进去就让作业失败；静默放过会让「dry-run 评估过」变成无凭无据
            throw new IllegalStateException("写入保留审计事件失败: " + target.fqn(), e);
        }
    }
}
