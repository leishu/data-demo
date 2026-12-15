package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupFixture;
import com.demo.lake.batch.SparkSessionFactory;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 库存表 retention 的真实建表回归（P1 第三条）：
 *
 * <ul>
 *   <li>按 {@code checked_ms} 只删 30 天前的 {@code check_kind='INVENTORY'} 行；</li>
 *   <li>保留期内的库存行不动；</li>
 *   <li>同一张表里的 {@code GATE} 行不参与这条清理（调度闸门信号不能被库存 retention 误删）；</li>
 *   <li>dry-run 只评估、execute 才真删，两者都写 {@code ops.retention_audit}。</li>
 * </ul>
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ReadinessRetentionTest {

    private static final long DAY_MS = 86_400_000L;
    private static final String AUDIT_TABLE = LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS;

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef readiness;
    private static TableRef audit;
    private static long oldCheckedMs;
    private static long recentCheckedMs;

    @BeforeAll
    static void setUp() throws IOException {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_readiness_retention_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        Path manifestPath = BackupFixture.writeFreshManifest(
                tempDir.resolve("backup"),
                List.of("lake_readiness_retention_test.bronze_orders",
                        "lake_readiness_retention_test.silver_orders",
                        "lake_readiness_retention_test.gold_daily_revenue",
                        "ops.data_readiness"));
        System.setProperty("platform.backup.manifest-uri", manifestPath.toString());
        System.setProperty("platform.backup.max-age-minutes", "60");
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "readiness-retention-test");
        readiness = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        audit = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.RETENTION_AUDIT);
        LakeTables.all(platformConfig).forEach(ddl -> spark.sql(ddl));

        long now = System.currentTimeMillis();
        oldCheckedMs = now - 31 * DAY_MS;
        recentCheckedMs = now - 1 * DAY_MS;
        String columns = " (source, logical_date, ready, reason, file_count, latest_event_time, checked_ms,"
                + " run_id, check_kind, bytes, arrived_ms, arrival_basis)";
        spark.sql("INSERT INTO " + readiness.fqn() + columns + " VALUES "
                + "('orders', DATE '2026-11-01', true, null, 3, null, " + oldCheckedMs
                + ", 'run-old', 'INVENTORY', 100, null, null),"
                + "('orders', DATE '2026-12-01', true, null, 4, null, " + recentCheckedMs
                + ", 'run-new', 'INVENTORY', 200, null, null),"
                + "('orders', DATE '2026-11-01', true, null, 3, null, " + oldCheckedMs
                + ", 'run-gate', 'GATE', 0, null, null)");
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    @Order(1)
    void dryRun列出过期库存但不删() {
        Args args = Args.parse(new String[]{"--job", LakeJobs.RETENTION, "--run-id", "ret-readiness-dry"});
        new RetentionJob().run(spark, platformConfig, args);

        assertEquals(3L, spark.table(readiness.fqn()).count(), "dry-run 不应删库存行");
        List<Row> events = readinessAudit("ret-readiness-dry");
        assertEquals(2, events.size(), "库存 retention 也写前后两条审计事件");
        for (Row row : events) {
            assertTrue(row.getBoolean(1), "dry-run 事件应标记 dry_run=true");
        }
        Row done = doneEvent(events);
        assertEquals(1, done.getInt(2), "过期的一批库存应被计数");
        assertEquals(1L, done.getLong(3), "只命中 30 天前的 INVENTORY 行");
    }

    @Test
    @Order(2)
    void execute只删过期库存并保留GATE行() {
        Args args = Args.parse(new String[]{"--job", LakeJobs.RETENTION, "--run-id", "ret-readiness-exec",
                "--execute", "--approval", "OPS-READINESS-EXEC"});
        new RetentionJob().run(spark, platformConfig, args);

        assertEquals(2L, spark.table(readiness.fqn()).count(), "只删过期的 INVENTORY 行");
        assertEquals(0L, countWhere("check_kind = 'INVENTORY' AND checked_ms = " + oldCheckedMs),
                "30 天前的库存行应被删掉");
        assertEquals(1L, countWhere("check_kind = 'INVENTORY' AND checked_ms = " + recentCheckedMs),
                "保留期内的库存行不能删");
        assertEquals(1L, countWhere("check_kind = 'GATE' AND checked_ms = " + oldCheckedMs),
                "GATE 行不参与库存 retention");

        Row done = doneEvent(readinessAudit("ret-readiness-exec"));
        assertFalse(done.getBoolean(1), "execute 事件应标记 dry_run=false");
        assertEquals(1L, done.getLong(3), "执行后仍应记录命中的行数");
    }

    private static List<Row> readinessAudit(String runId) {
        return spark.sql("SELECT event, dry_run, partitions, row_count FROM " + audit.fqn()
                + " WHERE run_id = '" + runId + "' AND table_name = '" + AUDIT_TABLE + "'").collectAsList();
    }

    private static Row doneEvent(List<Row> events) {
        return events.stream()
                .filter(row -> "retention.done".equals(row.getString(0)))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到 retention.done 审计事件"));
    }

    private static long countWhere(String predicate) {
        return spark.sql("SELECT count(*) FROM " + readiness.fqn() + " WHERE " + predicate).head().getLong(0);
    }
}
