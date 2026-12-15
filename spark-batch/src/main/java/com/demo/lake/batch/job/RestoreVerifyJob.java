package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupManifest;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.batch.SparkSnapshots;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.semantic.MetricDefinition;
import com.demo.lake.common.semantic.SemanticCatalog;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 恢复后只读校验（G03_DESIGN §3.2.6 第 7 步 / §5.1 块 4）。
 *
 * <p>只读：不写任何表。读取冷备份 manifest，先做批次门（最小实现只支持同批次冷备份，
 * 跨批次直接 {@link BlockingJobException} 退出码 4），再逐表对比 live 表的
 * snapshot_id / 行数 / 分区数 / schema_hash，并按 {@code metrics} 段的 sql_id 重算口径。
 * 任何一项不一致都抛 {@link BlockingJobException}（退出码 4）。</p>
 *
 * <p>schema_hash 规范化必须与 {@code bin/backup-manifest.py} 保持一致：
 * 按列序拼接 {@code name:canonical_type} 后用 {@code \n} 连接（无尾换行），取 sha256 小写十六进制。</p>
 */
public class RestoreVerifyJob implements LakeJob {

    private static final String METRIC_SQL_PREFIX = "semantic:";
    private static final double FLOAT_EPSILON = 1.0e-9;

    @Override
    public String name() {
        return LakeJobs.RESTORE_VERIFY;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        String manifestLocation = args.get("manifest");
        if (manifestLocation == null || manifestLocation.isBlank()) {
            throw new IllegalArgumentException("restore-verify 需要 --manifest <manifest.json 路径>");
        }
        BackupManifest manifest = BackupManifest.load(manifestLocation, platformConfig);
        // 批次门：最小实现只接受同批次冷备份；跨批次直接退出码 4
        manifest.requireSameBatch();

        System.out.printf("[restore-verify] manifest=%s backup_id=%s tables=%d metrics=%d%n",
                manifest.location(), manifest.backupId(), manifest.tables().size(), manifest.metrics().size());

        List<String> failures = new ArrayList<>();
        for (BackupManifest.TableExpectation expectation : manifest.tables()) {
            verifyTable(spark, expectation, failures);
        }
        verifyMetrics(spark, manifest, failures);

        if (!failures.isEmpty()) {
            for (String failure : failures) {
                System.err.println("[restore-verify] FAIL " + failure);
            }
            throw new BlockingJobException("恢复校验失败（" + failures.size() + " 项）："
                    + String.join("; ", failures));
        }
        System.out.printf("[restore-verify] PASS backup_id=%s tables=%d metrics=%d（一致，退出码 0）%n",
                manifest.backupId(), manifest.tables().size(), manifest.metrics().size());
    }

    private void verifyTable(
            SparkSession spark,
            BackupManifest.TableExpectation expectation,
            List<String> failures) {
        String table = expectation.table();
        List<String> tableFailures = new ArrayList<>();
        try {
            if (!spark.catalog().tableExists(table)) {
                tableFailures.add("表不存在: " + table);
            } else {
                String actualSnapshot = SparkSnapshots.latestId(spark, table);
                // -1 = 备份时表还没有任何快照（空表）；此时 live 表也必须没有快照
                if (expectation.snapshotId() < 0) {
                    if (actualSnapshot != null) {
                        tableFailures.add("snapshot_id 不一致: table=" + table
                                + " expected=<none> actual=" + actualSnapshot);
                    }
                } else if (actualSnapshot == null
                        || !actualSnapshot.equals(String.valueOf(expectation.snapshotId()))) {
                    tableFailures.add("snapshot_id 不一致: table=" + table
                            + " expected=" + expectation.snapshotId() + " actual=" + actualSnapshot);
                }
                long actualRows = spark.table(table).count();
                if (actualRows != expectation.rowCount()) {
                    tableFailures.add("row_count 不一致: table=" + table
                            + " expected=" + expectation.rowCount() + " actual=" + actualRows);
                }
                long actualPartitions = spark.sql("SELECT count(*) FROM " + table + ".partitions")
                        .head().getLong(0);
                if (actualPartitions != expectation.partitionCount()) {
                    tableFailures.add("partition_count 不一致: table=" + table
                            + " expected=" + expectation.partitionCount() + " actual=" + actualPartitions);
                }
                String actualSchemaHash = schemaHash(spark.table(table).schema());
                if (!actualSchemaHash.equals(expectation.schemaHash())) {
                    tableFailures.add("schema_hash 不一致: table=" + table
                            + " expected=" + expectation.schemaHash() + " actual=" + actualSchemaHash);
                }
            }
        } catch (RuntimeException e) {
            tableFailures.add("读取表失败: " + table + "（" + e.getMessage() + "）");
        }

        if (tableFailures.isEmpty()) {
            System.out.printf(Locale.ROOT,
                    "[restore-verify] PASS table=%s snapshot=%s rows=%d partitions=%d schema_hash=%s%n",
                    table, expectation.snapshotId() < 0 ? "<none>" : String.valueOf(expectation.snapshotId()),
                    expectation.rowCount(), expectation.partitionCount(), expectation.schemaHash());
        } else {
            for (String failure : tableFailures) {
                System.out.println("[restore-verify] FAIL " + failure);
            }
            failures.addAll(tableFailures);
        }
    }

    private void verifyMetrics(
            SparkSession spark,
            BackupManifest manifest,
            List<String> failures) {
        for (BackupManifest.MetricExpectation expectation : manifest.metrics()) {
            String expectedSqlId = METRIC_SQL_PREFIX + expectation.name();
            if (!expectedSqlId.equals(expectation.sqlId())) {
                failures.add("metric sql_id 非法: name=" + expectation.name()
                        + " expected=" + expectedSqlId + " actual=" + expectation.sqlId());
                continue;
            }
            MetricDefinition metric = SemanticCatalog.get(expectation.name());
            if (metric == null) {
                failures.add("未知指标: name=" + expectation.name());
                continue;
            }
            String tableFqn = TableRef.of(manifest.catalogName(), manifest.databaseName(), metric.getSource()).fqn();
            try {
                String sql = "SELECT COALESCE(CAST((" + metric.getMeasure() + ") AS DOUBLE), 0.0) FROM " + tableFqn;
                Object value = spark.sql(sql).head().get(0);
                double actual = value == null ? 0.0 : ((Number) value).doubleValue();
                if (Math.abs(actual - expectation.expected()) > expectation.tolerance() + FLOAT_EPSILON) {
                    failures.add(String.format(Locale.ROOT,
                            "metric 超差: name=%s expected=%.6f actual=%.6f tolerance=%s",
                            expectation.name(), expectation.expected(), actual, expectation.tolerance()));
                } else {
                    System.out.printf(Locale.ROOT,
                            "[restore-verify] PASS metric=%s expected=%.6f actual=%.6f tolerance=%s%n",
                            expectation.name(), expectation.expected(), actual, expectation.tolerance());
                }
            } catch (RuntimeException e) {
                failures.add("metric 计算失败: name=" + expectation.name() + "（" + e.getMessage() + "）");
            }
        }
    }

    /** 列序拼接 {@code name:canonical_type}，用 \n 连接（无尾换行）后取 sha256 */
    static String schemaHash(StructType schema) {
        StringBuilder payload = new StringBuilder();
        StructField[] fields = schema.fields();
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                payload.append('\n');
            }
            StructField field = fields[i];
            DataType dataType = field.dataType();
            payload.append(field.name()).append(':').append(canonicalType(dataType.simpleString()));
        }
        return sha256Hex(payload.toString());
    }

    /**
     * 与 backup-manifest.py 的 canonical_type() 逐条对齐：
     * lowercase + 空白折叠；timestamp 家族归一为 timestamp / timestamp_ntz；
     * varchar/char/string -> string；integer/int -> int，real -> float，
     * varbinary/binary -> binary，double precision -> double；其余去掉 ( , ) 两侧空白。
     */
    static String canonicalType(String raw) {
        String text = raw.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
        if (text.startsWith("timestamp")) {
            if (text.contains("without time zone") || text.contains("ntz")) {
                return "timestamp_ntz";
            }
            return "timestamp";
        }
        if (text.startsWith("varchar") || text.startsWith("char") || "string".equals(text)) {
            return "string";
        }
        text = text.replaceAll("\\s*\\(\\s*", "(")
                .replaceAll("\\s*,\\s*", ",")
                .replaceAll("\\s*\\)", ")");
        Map<String, String> aliases = Map.of(
                "integer", "int",
                "int", "int",
                "real", "float",
                "varbinary", "binary",
                "binary", "binary",
                "double precision", "double");
        return aliases.getOrDefault(text, text);
    }

    private static String sha256Hex(String payload) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JVM 不支持 SHA-256", e);
        }
    }
}
