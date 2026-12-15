package com.demo.lake.batch.job;

import com.demo.lake.batch.SparkSessionFactory;
import com.demo.lake.batch.SparkSnapshots;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * RestoreVerifyJob 回归（G03_DESIGN §5.1 块 4 / §2 测试覆盖）：
 * 同批次一致通过、跨批次退出码 4、snapshot/行数/分区数/schema hash 不一致阻断、
 * metrics 容差内放行/超差阻断；以及 schema hash 与 backup-manifest.py 的规范化对齐。
 */
class RestoreVerifyJobTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter BACKUP_ID_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final String CATALOG = "iceberg";
    private static final String DATABASE = "lake_restore_verify_test";

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.catalog.name", CATALOG);
        System.setProperty("platform.database", DATABASE);
        System.setProperty("platform.spark.shuffle.partitions", "2");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "restore-verify-test");

        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));
        String oldTime = "CAST(date_sub(current_date(), 2) AS TIMESTAMP)";
        String recentTime = "CAST(date_sub(current_date(), 1) AS TIMESTAMP)";
        spark.sql("INSERT INTO " + CATALOG + "." + DATABASE + "." + LakeTables.BRONZE_ORDERS
                + " (order_id, user_id, merchant_id, category, amount, currency, status, event_time,"
                + " ingest_time, source_file, source_dt, run_id) VALUES "
                + "('RV-1','U1','M1','3C',CAST(10 AS DECIMAL(12,2)),'CNY','PAID'," + oldTime
                + ",current_timestamp(),'f',date_sub(current_date(), 2),'run-rv'),"
                + "('RV-2','U2','M1','3C',CAST(20 AS DECIMAL(12,2)),'CNY','PAID'," + recentTime
                + ",current_timestamp(),'f',date_sub(current_date(), 1),'run-rv')");
        spark.sql("INSERT INTO " + CATALOG + "." + DATABASE + "." + LakeTables.SILVER_ORDERS
                + " (order_id, user_id, merchant_id, category, amount, currency, status, is_refund, dt,"
                + " event_time, updated_at) VALUES "
                + "('RV-1','U1','M1','3C',CAST(10 AS DECIMAL(12,2)),'CNY','PAID',false,"
                + "date_sub(current_date(), 2)," + oldTime + ",current_timestamp()),"
                + "('RV-2','U2','M1','3C',CAST(20 AS DECIMAL(12,2)),'CNY','PAID',false,"
                + "date_sub(current_date(), 1)," + recentTime + ",current_timestamp())");
        spark.sql("INSERT INTO " + CATALOG + "." + DATABASE + "." + LakeTables.GOLD_DAILY_REVENUE
                + " (dt, merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue,"
                + " updated_at) VALUES "
                + "(date_sub(current_date(), 2),'M1','3C',1,1,CAST(10 AS DECIMAL(18,2)),"
                + "CAST(0 AS DECIMAL(18,2)),CAST(10 AS DECIMAL(18,2)),current_timestamp()),"
                + "(date_sub(current_date(), 1),'M1','3C',1,1,CAST(20 AS DECIMAL(18,2)),"
                + "CAST(0 AS DECIMAL(18,2)),CAST(20 AS DECIMAL(18,2)),current_timestamp())");
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
        System.clearProperty("platform.warehouse");
        System.clearProperty("platform.catalog.type");
        System.clearProperty("platform.catalog.name");
        System.clearProperty("platform.database");
        System.clearProperty("platform.spark.shuffle.partitions");
    }

    @Test
    void 同批次一致时只读通过() throws IOException {
        Path manifestPath = writeBaseManifest("ok.json");
        String runsFqn = CATALOG + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.BATCH_RUNS;
        long beforeRuns = spark.table(runsFqn).count();

        assertDoesNotThrow(() -> verify(manifestPath));

        assertEquals(beforeRuns, spark.table(runsFqn).count(),
                "restore-verify 不写任何表");
    }

    @Test
    void 跨批次无授权直接阻断() throws IOException {
        Path base = writeBaseManifest("cross-base.json");
        ObjectNode node = readTree(base);
        ((ObjectNode) node.get("metadata")).put("batch", "20200101T000000Z");
        Path crossBatch = writeTree(node, "cross-batch.json");

        BlockingJobException error = assertThrows(BlockingJobException.class, () -> verify(crossBatch));

        assertTrue(error.getMessage().contains("跨批次组合未授权"), error.getMessage());
    }

    @Test
    void 快照行数分区数schema不一致均阻断() throws IOException {
        Path base = writeBaseManifest("mismatch-base.json");

        ObjectNode snapshotNode = readTree(base);
        ObjectNode snapshotTable = (ObjectNode) snapshotNode.withArray("tables").get(0);
        snapshotTable.put("snapshot_id", snapshotTable.get("snapshot_id").asLong() + 1);
        BlockingJobException snapshotError = assertThrows(BlockingJobException.class,
                () -> verify(writeTree(snapshotNode, "bad-snapshot.json")));
        assertTrue(snapshotError.getMessage().contains("snapshot_id 不一致"), snapshotError.getMessage());

        ObjectNode rowNode = readTree(base);
        ObjectNode rowTable = (ObjectNode) rowNode.withArray("tables").get(0);
        rowTable.put("row_count", rowTable.get("row_count").asLong() + 1);
        BlockingJobException rowError = assertThrows(BlockingJobException.class,
                () -> verify(writeTree(rowNode, "bad-row-count.json")));
        assertTrue(rowError.getMessage().contains("row_count 不一致"), rowError.getMessage());

        ObjectNode partitionNode = readTree(base);
        ObjectNode partitionTable = (ObjectNode) partitionNode.withArray("tables").get(0);
        partitionTable.put("partition_count", partitionTable.get("partition_count").asLong() + 1);
        BlockingJobException partitionError = assertThrows(BlockingJobException.class,
                () -> verify(writeTree(partitionNode, "bad-partition.json")));
        assertTrue(partitionError.getMessage().contains("partition_count 不一致"), partitionError.getMessage());

        ObjectNode schemaNode = readTree(base);
        ObjectNode schemaTable = (ObjectNode) schemaNode.withArray("tables").get(0);
        schemaTable.put("schema_hash", "f".repeat(64));
        BlockingJobException schemaError = assertThrows(BlockingJobException.class,
                () -> verify(writeTree(schemaNode, "bad-schema-hash.json")));
        assertTrue(schemaError.getMessage().contains("schema_hash 不一致"), schemaError.getMessage());
    }

    @Test
    void 指标在容差内放行超差阻断() throws IOException {
        Path base = writeBaseManifest("metric-base.json");

        ObjectNode overNode = readTree(base);
        ObjectNode overMetric = (ObjectNode) overNode.withArray("metrics").get(0);
        overMetric.put("expected", overMetric.get("expected").asDouble() + 0.5);
        overMetric.put("tolerance", 0.1);
        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> verify(writeTree(overNode, "metric-over.json")));
        assertTrue(error.getMessage().contains("metric 超差"), error.getMessage());

        ObjectNode withinNode = readTree(base);
        ObjectNode withinMetric = (ObjectNode) withinNode.withArray("metrics").get(0);
        withinMetric.put("expected", withinMetric.get("expected").asDouble() + 0.5);
        withinMetric.put("tolerance", 1.0);
        assertDoesNotThrow(() -> verify(writeTree(withinNode, "metric-within.json")));
    }

    @Test
    void schema_hash与Python规范化对齐() {
        assertEquals("string", RestoreVerifyJob.canonicalType("varchar"));
        assertEquals("string", RestoreVerifyJob.canonicalType("VARCHAR(32)"));
        assertEquals("timestamp", RestoreVerifyJob.canonicalType("timestamp(6) with time zone"));
        assertEquals("timestamp_ntz", RestoreVerifyJob.canonicalType("timestamp(3) without time zone"));
        assertEquals("decimal(12,2)", RestoreVerifyJob.canonicalType("DECIMAL( 12 , 2 )"));
        assertEquals("int", RestoreVerifyJob.canonicalType("integer"));
        assertEquals("float", RestoreVerifyJob.canonicalType("real"));
        assertEquals("binary", RestoreVerifyJob.canonicalType("varbinary"));
        assertEquals("double", RestoreVerifyJob.canonicalType("double precision"));

        StructType schema = new StructType()
                .add("name", DataTypes.StringType)
                .add("gmv", DataTypes.createDecimalType(18, 2))
                .add("ts", DataTypes.TimestampType);
        // 由 backup-manifest.py 的 schema_hash_from_describe 对
        // [["name","varchar"],["gmv","decimal(18,2)"],["ts","timestamp(6) with time zone"]]
        // 计算得到的期望值（payload = "name:string\ngmv:decimal(18,2)\nts:timestamp"）
        assertEquals("4b8bcdc8053e2c30306a14fac5a85a1e1d47477c29cb803a11862c08455249ec",
                RestoreVerifyJob.schemaHash(schema));
    }

    private static void verify(Path manifestPath) {
        new RestoreVerifyJob().run(spark, platformConfig,
                Args.parse(new String[]{"--job", "restore-verify", "--manifest", manifestPath.toString()}));
    }

    private static ObjectNode readTree(Path path) throws IOException {
        return (ObjectNode) MAPPER.readTree(Files.readString(path, StandardCharsets.UTF_8));
    }

    private static Path writeTree(ObjectNode node, String fileName) throws IOException {
        Path path = tempDir.resolve(fileName);
        MAPPER.writeValue(path.toFile(), node);
        return path;
    }

    private static Path writeBaseManifest(String fileName) throws IOException {
        long finishedMs = System.currentTimeMillis();
        long startedMs = (finishedMs / 1000L) * 1000L - 60_000L;
        String backupId = BACKUP_ID_FORMAT.format(Instant.ofEpochMilli(startedMs));

        ObjectNode root = MAPPER.createObjectNode();
        root.put("backup_id", backupId);
        root.put("env", "test");
        root.put("started_ms", startedMs);
        root.put("finished_ms", finishedMs);
        root.put("repo_commit", "test");
        ObjectNode versionsNode = root.putObject("versions");
        versionsNode.put("spark", "test");
        versionsNode.put("iceberg", "test");
        versionsNode.put("trino", "test");
        versionsNode.put("postgres", "16");
        versionsNode.put("lake_service", "test");

        ObjectNode catalogNode = root.putObject("catalog");
        catalogNode.put("type", "hadoop");
        catalogNode.put("name", CATALOG);
        catalogNode.put("database", DATABASE);
        catalogNode.put("uri", "");
        root.put("warehouse_uri", "file:///tmp/warehouse");

        ObjectNode postgresNode = root.putObject("postgres");
        postgresNode.put("dump", "postgres/metastore.dump");
        postgresNode.put("sha256", "abc123");
        postgresNode.put("server_version", "16");
        postgresNode.put("started_ms", startedMs);
        postgresNode.put("finished_ms", finishedMs);

        ObjectNode metadataNode = root.putObject("metadata");
        metadataNode.put("metadata_id", backupId);
        metadataNode.put("source", "cold");
        metadataNode.put("batch", backupId);
        metadataNode.put("dump", "postgres/metastore.dump");
        metadataNode.put("sha256", "abc123");
        metadataNode.put("hms_schema_version", "3.1.0");
        metadataNode.put("started_ms", startedMs);
        metadataNode.put("finished_ms", finishedMs);

        ArrayNode tablesNode = root.putArray("tables");
        for (String table : List.of(LakeTables.BRONZE_ORDERS, LakeTables.SILVER_ORDERS,
                LakeTables.GOLD_DAILY_REVENUE)) {
            String tableFqn = CATALOG + "." + DATABASE + "." + table;
            ObjectNode entry = tablesNode.addObject();
            entry.put("table", tableFqn);
            entry.put("metadata_location", "file:///tmp/" + backupId + "/warehouse/metadata.json");
            entry.put("snapshot_id", Long.parseLong(SparkSnapshots.latestId(spark, tableFqn)));
            entry.put("snapshot_ts_ms", startedMs);
            entry.put("row_count", spark.table(tableFqn).count());
            entry.put("partition_count",
                    spark.sql("SELECT count(*) FROM " + tableFqn + ".partitions").head().getLong(0));
            entry.put("schema_hash", RestoreVerifyJob.schemaHash(spark.table(tableFqn).schema()));
        }

        String goldFqn = CATALOG + "." + DATABASE + "." + LakeTables.GOLD_DAILY_REVENUE;
        double gmv = ((Number) spark.sql("SELECT COALESCE(SUM(gmv), 0) FROM " + goldFqn)
                .head().get(0)).doubleValue();
        ArrayNode metricsNode = root.putArray("metrics");
        ObjectNode metricNode = metricsNode.addObject();
        metricNode.put("name", "gmv");
        metricNode.put("sql_id", "semantic:gmv");
        metricNode.put("expected", gmv);
        metricNode.put("tolerance", 0.0);

        ObjectNode inventoryNode = root.putObject("object_inventory");
        inventoryNode.put("files", 0);
        inventoryNode.put("bytes", 0);
        inventoryNode.put("sha256", "");
        root.put("config_sha256", "");
        ObjectNode retentionNode = root.putObject("retention");
        retentionNode.put("until", "2099-01-01");
        retentionNode.put("legal_hold", false);

        Path path = tempDir.resolve(fileName);
        MAPPER.writerWithDefaultPrettyPrinter().writeValue(path.toFile(), root);
        return path;
    }
}
