package com.demo.lake.batch;

import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.config.PlatformConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 备份 manifest 模型与基线校验（G03_DESIGN §3.2.2 / §3.2.6）。
 *
 * <p>锁住：缺字段/缺段视为不完整、backup_id 与 started_ms 必须同源、表名必须三段式、
 * metadata.dump 必须在本目录、跨批次由 isSameBatch / requireSameBatch 判定。</p>
 */
class BackupManifestTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir
    Path tempDir;

    private BackupManifest load(Path path) {
        return BackupManifest.load(path.toString(), PlatformConfig.load());
    }

    private ObjectNode readTree(Path path) throws IOException {
        return (ObjectNode) MAPPER.readTree(Files.readString(path, StandardCharsets.UTF_8));
    }

    private Path writeTree(ObjectNode node, String fileName) throws IOException {
        Path path = tempDir.resolve(fileName);
        MAPPER.writeValue(path.toFile(), node);
        return path;
    }

    @Test
    void 解析合法manifest并识别同批次() throws IOException {
        Path manifestPath = BackupFixture.writeFreshManifest(
                tempDir.resolve("ok"), List.of("lake.bronze_orders", "lake.silver_orders"));

        BackupManifest manifest = load(manifestPath);

        assertTrue(manifest.backupId().matches("\\d{8}T\\d{6}Z"), "backup_id 应为 UTC basic 时间戳");
        assertEquals(2, manifest.tables().size());
        assertEquals(1, manifest.metrics().size());
        assertEquals("iceberg", manifest.catalogName());
        assertEquals("lake", manifest.databaseName());
        assertTrue(manifest.isSameBatch(), "冷备份自带的元数据点应视为同批次");
        assertTrue(manifest.missingTables(List.of("lake.bronze_orders")).isEmpty());
        assertEquals(List.of("lake.gold_daily_revenue"),
                manifest.missingTables(List.of("lake.gold_daily_revenue")), "未覆盖的目标表要能列出");
        assertFalse(manifest.isLegalHold());
    }

    @Test
    void backup_id与started_ms必须同源() throws IOException {
        Path valid = BackupFixture.writeFreshManifest(
                tempDir.resolve("mismatch"), List.of("lake.bronze_orders"));
        ObjectNode node = readTree(valid);
        node.put("started_ms", node.get("started_ms").asLong() - 86_400_000L);

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> load(writeTree(node, "mismatch.json")));

        assertTrue(error.getMessage().contains("backup_id 与 started_ms 不一致"), error.getMessage());
    }

    @Test
    void 缺必填字段或段视为不完整() throws IOException {
        Path valid = BackupFixture.writeFreshManifest(
                tempDir.resolve("incomplete"), List.of("lake.bronze_orders"));

        ObjectNode missingMetadata = readTree(valid);
        missingMetadata.remove("metadata");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(missingMetadata, "missing-metadata.json")))
                .getMessage().contains("metadata"));

        ObjectNode missingMetrics = readTree(valid);
        missingMetrics.remove("metrics");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(missingMetrics, "missing-metrics.json")))
                .getMessage().contains("metrics"));

        ObjectNode missingTables = readTree(valid);
        missingTables.remove("tables");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(missingTables, "missing-tables.json")))
                .getMessage().contains("tables"));

        ObjectNode missingFinished = readTree(valid);
        missingFinished.remove("finished_ms");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(missingFinished, "missing-finished.json")))
                .getMessage().contains("finished_ms"));
    }

    @Test
    void 表名必须三段式且schema_hash合法() throws IOException {
        Path valid = BackupFixture.writeFreshManifest(
                tempDir.resolve("table-rules"), List.of("lake.bronze_orders"));

        ObjectNode twoPart = readTree(valid);
        ((ObjectNode) twoPart.withArray("tables").get(0)).put("table", "lake.bronze_orders");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(twoPart, "two-part.json")))
                .getMessage().contains("三段式"));

        ObjectNode badHash = readTree(valid);
        ((ObjectNode) badHash.withArray("tables").get(0)).put("schema_hash", "not-a-sha256");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(badHash, "bad-hash.json")))
                .getMessage().contains("schema_hash"));
    }

    @Test
    void metadata的dump必须留在备份目录内且与postgres校验和一致() throws IOException {
        Path valid = BackupFixture.writeFreshManifest(
                tempDir.resolve("dump-rules"), List.of("lake.bronze_orders"));

        ObjectNode escapeDump = readTree(valid);
        ((ObjectNode) escapeDump.get("metadata")).put("dump", "../other/postgres/metastore.dump");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(escapeDump, "escape-dump.json")))
                .getMessage().contains(".."));

        ObjectNode absoluteDump = readTree(valid);
        ((ObjectNode) absoluteDump.get("metadata")).put("dump", "/tmp/postgres/metastore.dump");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(absoluteDump, "absolute-dump.json")))
                .getMessage().contains("相对路径"));

        ObjectNode mismatchedSha = readTree(valid);
        ((ObjectNode) mismatchedSha.get("metadata")).put("sha256", "different");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> load(writeTree(mismatchedSha, "mismatched-sha.json")))
                .getMessage().contains("postgres.sha256"));
    }

    @Test
    void metadata批次不同一律按跨批次未授权阻断() throws IOException {
        Path valid = BackupFixture.writeFreshManifest(
                tempDir.resolve("batch-rules"), List.of("lake.bronze_orders"));

        ObjectNode wrongBatch = readTree(valid);
        ((ObjectNode) wrongBatch.get("metadata")).put("batch", "20200101T000000Z");
        BackupManifest batchManifest = load(writeTree(wrongBatch, "wrong-batch.json"));
        assertFalse(batchManifest.isSameBatch());
        assertTrue(assertThrows(BlockingJobException.class, batchManifest::requireSameBatch)
                .getMessage().contains("跨批次组合未授权"));

        ObjectNode wrongMetadataId = readTree(valid);
        ((ObjectNode) wrongMetadataId.get("metadata")).put("metadata_id", "20200101T000000Z");
        BackupManifest metadataManifest = load(writeTree(wrongMetadataId, "wrong-metadata-id.json"));
        assertFalse(metadataManifest.isSameBatch());
        assertTrue(assertThrows(BlockingJobException.class, metadataManifest::requireSameBatch)
                .getMessage().contains("跨批次组合未授权"));

        ObjectNode otherDump = readTree(valid);
        ((ObjectNode) otherDump.get("metadata")).put("dump", "postgres/other.dump");
        BackupManifest dumpManifest = load(writeTree(otherDump, "other-dump.json"));
        assertFalse(dumpManifest.isSameBatch(), "dump 指向别处不能算同批次");
        assertTrue(assertThrows(BlockingJobException.class, dumpManifest::requireSameBatch)
                .getMessage().contains("跨批次组合未授权"));
    }
}
