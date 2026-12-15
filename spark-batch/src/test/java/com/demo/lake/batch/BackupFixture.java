package com.demo.lake.batch;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * 测试用备份 manifest 夹具（G03_DESIGN §3.2.2）。
 *
 * <p>生成结构与 {@code bin/backup-manifest.py} 一致的 manifest.json / latest.json，
 * 供备份新鲜度门、恢复校验与保留门禁的测试使用；不依赖 Trino / Postgres。</p>
 */
public final class BackupFixture {

    private static final DateTimeFormatter BACKUP_ID_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final String ZERO_HASH =
            "0000000000000000000000000000000000000000000000000000000000000000";

    private BackupFixture() {
    }

    /** 生成一份 finished_ms=now 的新鲜 manifest；tables 传 schema.table（自动补 iceberg. 前缀） */
    public static Path writeFreshManifest(
            Path directory,
            List<String> tables) throws IOException {
        return writeManifest(directory, System.currentTimeMillis(), tables, false);
    }

    /** 生成指定 finished_ms 的 manifest；可用 isLegalHold 标记 retention.legal_hold */
    public static Path writeManifest(
            Path directory,
            long finishedMs,
            List<String> tables,
            boolean isLegalHold) throws IOException {
        long startedMs = (finishedMs / 1000L) * 1000L - 600_000L;
        String backupId = BACKUP_ID_FORMAT.format(Instant.ofEpochMilli(startedMs));

        StringBuilder tablesJson = new StringBuilder();
        for (int i = 0; i < tables.size(); i++) {
            if (i > 0) {
                tablesJson.append(',');
            }
            String table = tables.get(i);
            String fullName = table.split("\\.", -1).length == 3 ? table : "iceberg." + table;
            tablesJson.append("{\"table\":\"").append(fullName)
                    .append("\",\"metadata_location\":\"file:///tmp/")
                    .append(backupId).append("/warehouse/metadata.json\"")
                    .append(",\"snapshot_id\":1,\"snapshot_ts_ms\":").append(startedMs)
                    .append(",\"row_count\":1,\"partition_count\":1")
                    .append(",\"schema_hash\":\"").append(ZERO_HASH).append("\"}");
        }

        String json = """
                {
                  "backup_id": "%s",
                  "env": "test",
                  "started_ms": %d,
                  "finished_ms": %d,
                  "repo_commit": "test",
                  "versions": {"spark": "test", "iceberg": "test", "trino": "test", "postgres": "16", "lake_service": "test"},
                  "catalog": {"type": "hadoop", "name": "iceberg", "database": "lake", "uri": ""},
                  "warehouse_uri": "file:///tmp/warehouse",
                  "postgres": {"dump": "postgres/metastore.dump", "sha256": "abc123", "server_version": "16", "started_ms": %d, "finished_ms": %d},
                  "metadata": {"metadata_id": "%s", "source": "cold", "batch": "%s", "dump": "postgres/metastore.dump", "sha256": "abc123", "hms_schema_version": "3.1.0", "started_ms": %d, "finished_ms": %d},
                  "tables": [%s],
                  "metrics": [{"name": "gmv", "sql_id": "semantic:gmv", "expected": 0.0, "tolerance": 0.0}],
                  "object_inventory": {"files": 0, "bytes": 0, "sha256": ""},
                  "config_sha256": "",
                  "retention": {"until": "2099-01-01", "legal_hold": %s}
                }
                """.formatted(backupId, startedMs, finishedMs, startedMs, finishedMs,
                backupId, backupId, startedMs, finishedMs, tablesJson, isLegalHold);
        Path path = directory.resolve("latest.json");
        Files.createDirectories(directory);
        Files.writeString(path, json, StandardCharsets.UTF_8);
        return path;
    }
}
