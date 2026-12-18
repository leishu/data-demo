package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupFixture;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * retention --execute 的最小防护（G03_DESIGN §5.1 块 5）：
 * 没有 --approval、没有新鲜备份、manifest 标记 legal_hold 时都在碰 Spark 之前阻断（退出码 4）。
 */
class RetentionGateTest {

    @TempDir
    Path tempDir;

    @AfterEach
    void clearBackupProperties() {
        System.clearProperty("platform.backup.manifest-uri");
        System.clearProperty("platform.backup.max-age-minutes");
        System.clearProperty("platform.backup.require-for");
        System.clearProperty("platform.backup.allow-force");
        System.clearProperty("platform.database");
    }

    private PlatformConfig config(Path manifestPath) {
        System.setProperty("platform.database", "lake");
        System.setProperty("platform.backup.manifest-uri",
                manifestPath == null ? "" : manifestPath.toString());
        System.setProperty("platform.backup.max-age-minutes", "60");
        System.setProperty("platform.backup.require-for", "maintain,retention");
        System.setProperty("platform.backup.allow-force", "false");
        return PlatformConfig.load();
    }

    @Test
    void 保留天数必须为正整数() {
        for (String value : List.of("0", "-7")) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> new RetentionJob().run(null, config(null),
                            Args.parse(new String[]{"--job", "retention", "--retention-days", value})));
            assertTrue(error.getMessage().contains("--retention-days"), error.getMessage());
        }
    }

    @Test
    void execute没有审批被拒() {
        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new RetentionJob().run(null, config(null),
                        Args.parse(new String[]{"--job", "retention", "--execute"})));

        assertTrue(error.getMessage().contains("--approval"), error.getMessage());
    }

    @Test
    void execute没有新鲜备份被拒() {
        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new RetentionJob().run(null, config(null),
                        Args.parse(new String[]{"--job", "retention", "--execute", "--approval", "OPS-1"})));

        assertTrue(error.getMessage().contains("manifest-uri"), error.getMessage());
    }

    @Test
    void execute遇到legalHold被拒() throws IOException {
        Path manifestPath = BackupFixture.writeManifest(
                tempDir.resolve("legal-hold"),
                System.currentTimeMillis(),
                List.of("lake.bronze_orders", "lake.silver_orders", "lake.gold_daily_revenue",
                        LakeTables.OPS_SCHEMA + "." + LakeTables.DATA_READINESS),
                true);

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new RetentionJob().run(null, config(manifestPath),
                        Args.parse(new String[]{"--job", "retention", "--execute", "--approval", "OPS-1"})));

        assertTrue(error.getMessage().contains("legal_hold"), error.getMessage());
    }
}
