package com.demo.lake.batch;

import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.config.PlatformConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 备份 manifest 的只读模型与基线校验（G03_DESIGN §3.2.2 / §3.2.6）。
 *
 * <p>这里只做「manifest 自身是否完整、批次是否同源」的判断，不连接湖表也不写任何表。
 * 跨批次检测单独暴露为 {@link #isSameBatch()} / {@link #requireSameBatch()}：
 * 最小实现只支持同批次冷备份，跨批次（{@code metadata.metadata_id != backup_id}、
 * {@code metadata.batch != backup_id} 或 dump 指向别处）一律按「跨批次组合未授权」阻断。</p>
 */
public final class BackupManifest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern BACKUP_ID_PATTERN = Pattern.compile("\\d{8}T\\d{6}Z");
    private static final Pattern SCHEMA_HASH_PATTERN = Pattern.compile("[0-9a-f]{64}");
    private static final DateTimeFormatter BACKUP_ID_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final String LOCAL_DUMP = "postgres/metastore.dump";
    private static final String HADOOP_PREFIX = "spark.hadoop.";

    private final String location;
    private final String backupId;
    private final String env;
    private final long startedMs;
    private final long finishedMs;
    private final String catalogName;
    private final String databaseName;
    private final String metadataId;
    private final String metadataBatch;
    private final String metadataDump;
    private final String metadataSha256;
    private final String postgresDump;
    private final String postgresSha256;
    private final List<TableExpectation> tables;
    private final List<MetricExpectation> metrics;
    private final boolean legalHold;

    /** 一张表的期望恢复点：三段式表名 + snapshot / 行数 / 分区数 / schema hash */
    public record TableExpectation(
            String table,
            String metadataLocation,
            long snapshotId,
            long rowCount,
            long partitionCount,
            String schemaHash) {
    }

    /** 一个口径期望：按 {@code sql_id}（semantic:<name>）重算并与 expected 比对 */
    public record MetricExpectation(
            String name,
            String sqlId,
            double expected,
            double tolerance) {
    }

    private BackupManifest(
            String location,
            String backupId,
            String env,
            long startedMs,
            long finishedMs,
            String catalogName,
            String databaseName,
            String metadataId,
            String metadataBatch,
            String metadataDump,
            String metadataSha256,
            String postgresDump,
            String postgresSha256,
            List<TableExpectation> tables,
            List<MetricExpectation> metrics,
            boolean legalHold) {
        this.location = location;
        this.backupId = backupId;
        this.env = env;
        this.startedMs = startedMs;
        this.finishedMs = finishedMs;
        this.catalogName = catalogName;
        this.databaseName = databaseName;
        this.metadataId = metadataId;
        this.metadataBatch = metadataBatch;
        this.metadataDump = metadataDump;
        this.metadataSha256 = metadataSha256;
        this.postgresDump = postgresDump;
        this.postgresSha256 = postgresSha256;
        this.tables = List.copyOf(tables);
        this.metrics = List.copyOf(metrics);
        this.legalHold = legalHold;
    }

    /**
     * 读取并校验 manifest 的基线不变量。
     *
     * <p>支持本地路径、{@code file://} 与其他 Hadoop FileSystem URI（如 {@code s3a://}，
     * 复用 {@link PlatformConfig#sparkConf()} 里的 {@code spark.hadoop.*} 配置）。
     * 任一项不满足抛 {@link BlockingJobException}（批处理退出码 4）。</p>
     */
    public static BackupManifest load(String location, PlatformConfig platformConfig) {
        if (location == null || location.isBlank()) {
            throw new BlockingJobException("manifest 路径为空");
        }
        String normalizedLocation = location.trim();
        String text = readText(normalizedLocation, platformConfig);
        JsonNode root;
        try {
            root = MAPPER.readTree(text);
        } catch (IOException e) {
            throw new BlockingJobException("manifest 解析失败: " + normalizedLocation, e);
        }
        if (root == null || !root.isObject()) {
            throw new BlockingJobException("manifest 不是 JSON 对象: " + normalizedLocation);
        }

        String backupId = requiredText(root, "backup_id");
        if (!BACKUP_ID_PATTERN.matcher(backupId).matches()) {
            throw new BlockingJobException("backup_id 必须是 UTC 格式 YYYYMMDDTHHMMSSZ: " + backupId);
        }
        long startedMs = requiredLong(root, "started_ms");
        long finishedMs = requiredLong(root, "finished_ms");
        if (finishedMs < startedMs) {
            throw new BlockingJobException(
                    "manifest 时间非法：finished_ms=" + finishedMs + " 早于 started_ms=" + startedMs);
        }
        String derivedId = BACKUP_ID_FORMAT.format(Instant.ofEpochMilli(startedMs));
        if (!derivedId.equals(backupId)) {
            throw new BlockingJobException("backup_id 与 started_ms 不一致：backup_id=" + backupId
                    + " started_ms=" + startedMs + "（UTC 派生应为 " + derivedId + "）");
        }
        String env = optionalText(root, "env", "unknown");

        JsonNode catalogNode = requiredObject(root, "catalog", "catalog");
        String catalogName = requiredText(catalogNode, "catalog.name");
        String databaseName = requiredText(catalogNode, "catalog.database");
        requiredObject(root, "versions", "versions");

        JsonNode metadataNode = requiredObject(root, "metadata", "metadata");
        String metadataId = requiredText(metadataNode, "metadata.metadata_id");
        String metadataBatch = optionalText(metadataNode, "batch", null);
        String metadataDump = requiredText(metadataNode, "metadata.dump");
        validateRelativeDump(metadataDump, "metadata.dump");
        String metadataSha256 = requiredText(metadataNode, "metadata.sha256");
        requiredText(metadataNode, "hms_schema_version");

        JsonNode postgresNode = requiredObject(root, "postgres", "postgres");
        String postgresDump = requiredText(postgresNode, "postgres.dump");
        validateRelativeDump(postgresDump, "postgres.dump");
        String postgresSha256 = requiredText(postgresNode, "postgres.sha256");
        if (!metadataSha256.equals(postgresSha256)) {
            throw new BlockingJobException("manifest 的 postgres.sha256 与 metadata.sha256 不一致");
        }

        JsonNode tablesNode = root.get("tables");
        if (tablesNode == null || !tablesNode.isArray() || tablesNode.isEmpty()) {
            throw new BlockingJobException("manifest 缺少 tables（不完整，不允许用于恢复验收）");
        }
        List<TableExpectation> tables = new ArrayList<>();
        for (JsonNode tableNode : tablesNode) {
            tables.add(parseTable(tableNode));
        }

        JsonNode metricsNode = root.get("metrics");
        if (metricsNode == null || !metricsNode.isArray() || metricsNode.isEmpty()) {
            throw new BlockingJobException("manifest 缺少 metrics（不完整，不允许用于恢复验收）");
        }
        List<MetricExpectation> metrics = new ArrayList<>();
        for (JsonNode metricNode : metricsNode) {
            metrics.add(parseMetric(metricNode));
        }

        boolean legalHold = false;
        JsonNode retentionNode = root.get("retention");
        if (retentionNode != null && !retentionNode.isNull()) {
            if (!retentionNode.isObject()) {
                throw new BlockingJobException("manifest 的 retention 必须是对象");
            }
            JsonNode legalHoldNode = retentionNode.get("legal_hold");
            if (legalHoldNode != null && !legalHoldNode.isNull()) {
                if (!legalHoldNode.isBoolean()) {
                    throw new BlockingJobException("manifest 的 retention.legal_hold 必须是布尔值");
                }
                legalHold = legalHoldNode.booleanValue();
            }
        }

        return new BackupManifest(normalizedLocation, backupId, env, startedMs, finishedMs,
                catalogName, databaseName, metadataId, metadataBatch, metadataDump, metadataSha256,
                postgresDump, postgresSha256, tables, metrics, legalHold);
    }

    private static TableExpectation parseTable(JsonNode tableNode) {
        if (tableNode == null || !tableNode.isObject()) {
            throw new BlockingJobException("manifest 的 tables 条目必须是对象");
        }
        String table = requiredText(tableNode, "tables[].table");
        String[] parts = table.split("\\.", -1);
        if (parts.length != 3) {
            throw new BlockingJobException("manifest 表名必须是三段式 catalog.database.table: " + table);
        }
        for (String part : parts) {
            if (part.isBlank()) {
                throw new BlockingJobException("manifest 表名必须是三段式 catalog.database.table: " + table);
            }
        }
        String metadataLocation = requiredText(tableNode, "tables[].metadata_location");
        long snapshotId = requiredLong(tableNode, "tables[].snapshot_id");
        long rowCount = requiredLong(tableNode, "tables[].row_count");
        long partitionCount = requiredLong(tableNode, "tables[].partition_count");
        if (rowCount < 0 || partitionCount < 0) {
            throw new BlockingJobException("manifest 的 row_count / partition_count 不能为负: " + table);
        }
        String schemaHash = requiredText(tableNode, "tables[].schema_hash");
        if (!SCHEMA_HASH_PATTERN.matcher(schemaHash).matches()) {
            throw new BlockingJobException("manifest 的 schema_hash 必须是 64 位小写十六进制: " + table);
        }
        return new TableExpectation(table, metadataLocation, snapshotId, rowCount, partitionCount, schemaHash);
    }

    private static MetricExpectation parseMetric(JsonNode metricNode) {
        if (metricNode == null || !metricNode.isObject()) {
            throw new BlockingJobException("manifest 的 metrics 条目必须是对象");
        }
        String name = requiredText(metricNode, "metrics[].name");
        String sqlId = requiredText(metricNode, "metrics[].sql_id");
        double expected = requiredDouble(metricNode, "metrics[].expected");
        double tolerance = 0.0;
        JsonNode toleranceNode = metricNode.get("tolerance");
        if (toleranceNode != null && !toleranceNode.isNull()) {
            if (!toleranceNode.isNumber()) {
                throw new BlockingJobException("manifest 的 metrics[].tolerance 必须是数字: " + name);
            }
            tolerance = toleranceNode.doubleValue();
        }
        if (tolerance < 0.0) {
            throw new BlockingJobException("manifest 的 metrics[].tolerance 不能为负: " + name);
        }
        return new MetricExpectation(name, sqlId, expected, tolerance);
    }

    private static String requiredText(JsonNode parent, String label) {
        String fieldName = label.contains(".") ? label.substring(label.lastIndexOf('.') + 1) : label;
        JsonNode node = parent.get(fieldName);
        if (node == null || node.isNull() || !node.isTextual() || node.asText().isBlank()) {
            throw new BlockingJobException("manifest 缺少必填字段或为空: " + label);
        }
        return node.asText().trim();
    }

    private static String optionalText(
            JsonNode parent,
            String fieldName,
            String defaultValue) {
        JsonNode node = parent.get(fieldName);
        if (node == null || node.isNull() || !node.isTextual() || node.asText().isBlank()) {
            return defaultValue;
        }
        return node.asText().trim();
    }

    private static long requiredLong(JsonNode parent, String label) {
        String fieldName = label.contains(".") ? label.substring(label.lastIndexOf('.') + 1) : label;
        JsonNode node = parent.get(fieldName);
        if (node == null || node.isNull() || !node.isNumber()) {
            throw new BlockingJobException("manifest 缺少必填字段或不是数字: " + label);
        }
        return node.longValue();
    }

    private static double requiredDouble(JsonNode parent, String label) {
        String fieldName = label.contains(".") ? label.substring(label.lastIndexOf('.') + 1) : label;
        JsonNode node = parent.get(fieldName);
        if (node == null || node.isNull() || !node.isNumber()) {
            throw new BlockingJobException("manifest 缺少必填字段或不是数字: " + label);
        }
        return node.doubleValue();
    }

    private static JsonNode requiredObject(
            JsonNode parent,
            String fieldName,
            String label) {
        JsonNode node = parent.get(fieldName);
        if (node == null || node.isNull() || !node.isObject()) {
            throw new BlockingJobException("manifest 缺少必填段: " + label);
        }
        return node;
    }

    /**
     * dump 路径必须是备份目录内的相对路径：不能是绝对路径，也不能用 {@code ..} 逃出备份目录。
     * 冷备份的元数据点固定落在本目录的 {@code postgres/metastore.dump}。
     */
    private static void validateRelativeDump(String dumpPath, String label) {
        Path path = Paths.get(dumpPath);
        if (path.isAbsolute() || dumpPath.startsWith("/") || dumpPath.startsWith("\\")) {
            throw new BlockingJobException("manifest 的 " + label + " 必须是备份目录内的相对路径: " + dumpPath);
        }
        for (Path segment : path) {
            if ("..".equals(segment.toString())) {
                throw new BlockingJobException("manifest 的 " + label + " 不能包含 ..: " + dumpPath);
            }
        }
    }

    private static String readText(String location, PlatformConfig platformConfig) {
        if (location.startsWith("file://")) {
            return readLocal(Paths.get(URI.create(location)), location);
        }
        if (!location.contains("://")) {
            return readLocal(Paths.get(location), location);
        }
        org.apache.hadoop.conf.Configuration hadoopConfiguration = new org.apache.hadoop.conf.Configuration();
        platformConfig.sparkConf().forEach((key, value) -> {
            if (key.startsWith(HADOOP_PREFIX)) {
                hadoopConfiguration.set(key.substring(HADOOP_PREFIX.length()), value);
            }
        });
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(location);
        try (org.apache.hadoop.fs.FileSystem fileSystem = hadoopPath.getFileSystem(hadoopConfiguration);
             InputStream input = fileSystem.open(hadoopPath)) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new BlockingJobException("读取 manifest 失败: " + location + "（" + e.getMessage() + "）", e);
        }
    }

    private static String readLocal(Path path, String location) {
        if (!Files.isRegularFile(path)) {
            throw new BlockingJobException("manifest 不存在: " + location);
        }
        try {
            return Files.readString(path, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new BlockingJobException("读取 manifest 失败: " + location, e);
        }
    }

    /**
     * 是否同批次冷备份：{@code metadata.metadata_id == metadata.batch == backup_id}，
     * 且 {@code metadata.dump} / {@code postgres.dump} 都指向本目录的 {@code postgres/metastore.dump}。
     */
    public boolean isSameBatch() {
        return metadataId.equals(backupId)
                && backupId.equals(metadataBatch)
                && LOCAL_DUMP.equals(metadataDump)
                && LOCAL_DUMP.equals(postgresDump);
    }

    /** 最小实现只允许同批次冷备份；跨批次直接抛 {@link BlockingJobException}（退出码 4） */
    public void requireSameBatch() {
        if (!isSameBatch()) {
            throw new BlockingJobException("跨批次组合未授权：只支持同批次冷备份（backup_id=" + backupId
                    + ", metadata.metadata_id=" + metadataId
                    + ", metadata.batch=" + metadataBatch
                    + ", metadata.dump=" + metadataDump + "）");
        }
    }

    /** manifest 是否覆盖了全部指定表（目标表可写 schema.table，也可写 catalog.schema.table） */
    public List<String> missingTables(List<String> requiredTables) {
        List<String> missing = new ArrayList<>();
        for (String required : requiredTables) {
            boolean covered = false;
            for (TableExpectation table : tables) {
                if (table.table().equals(required) || table.table().endsWith("." + required)) {
                    covered = true;
                    break;
                }
            }
            if (!covered) {
                missing.add(required);
            }
        }
        return missing;
    }

    public String location() {
        return location;
    }

    public String backupId() {
        return backupId;
    }

    public String env() {
        return env;
    }

    public long startedMs() {
        return startedMs;
    }

    public long finishedMs() {
        return finishedMs;
    }

    public String catalogName() {
        return catalogName;
    }

    public String databaseName() {
        return databaseName;
    }

    public String metadataId() {
        return metadataId;
    }

    public String metadataBatch() {
        return metadataBatch;
    }

    public String metadataDump() {
        return metadataDump;
    }

    public String metadataSha256() {
        return metadataSha256;
    }

    public String postgresDump() {
        return postgresDump;
    }

    public String postgresSha256() {
        return postgresSha256;
    }

    public List<TableExpectation> tables() {
        return tables;
    }

    public List<MetricExpectation> metrics() {
        return metrics;
    }

    public boolean isLegalHold() {
        return legalHold;
    }
}
