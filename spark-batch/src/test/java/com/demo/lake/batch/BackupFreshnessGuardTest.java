package com.demo.lake.batch;

import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 破坏性作业的审批与备份新鲜度门（G03_DESIGN §3.6.4）。
 *
 * <p>覆盖：缺 approval、无 manifest / 不存在、过期、不覆盖目标表、--force break-glass。</p>
 */
class BackupFreshnessGuardTest {

    private static final List<String> REQUIRED_TABLES = List.of(
            "lake.bronze_orders", "lake.silver_orders", "lake.gold_daily_revenue");

    @TempDir
    Path tempDir;

    @AfterEach
    void clearBackupProperties() {
        System.clearProperty("platform.backup.manifest-uri");
        System.clearProperty("platform.backup.max-age-minutes");
        System.clearProperty("platform.backup.require-for");
        System.clearProperty("platform.backup.allow-force");
    }

    private PlatformConfig config(
            Path manifestPath,
            String maxAgeMinutes,
            boolean allowForce,
            String requireFor) {
        System.setProperty("platform.backup.manifest-uri",
                manifestPath == null ? "" : manifestPath.toString());
        System.setProperty("platform.backup.max-age-minutes", maxAgeMinutes);
        System.setProperty("platform.backup.allow-force", String.valueOf(allowForce));
        System.setProperty("platform.backup.require-for", requireFor);
        return PlatformConfig.load();
    }

    private static Args args(String... tokens) {
        return Args.parse(tokens);
    }

    @Test
    void requireApproval缺失即阻断() {
        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.requireApproval(args(), "retention"));
        assertTrue(error.getMessage().contains("--approval"), error.getMessage());

        assertEquals("OPS-1234",
                BackupFreshnessGuard.requireApproval(args("--approval", "OPS-1234"), "retention"));
    }

    @Test
    void 新鲜且覆盖目标表时通过() throws IOException {
        Path manifestPath = BackupFixture.writeFreshManifest(tempDir.resolve("fresh"), REQUIRED_TABLES);
        PlatformConfig platformConfig = config(manifestPath, "60", false, "maintain,retention");

        BackupManifest manifest = BackupFreshnessGuard.verify(
                args("--approval", "OPS-1"), platformConfig, "retention", REQUIRED_TABLES);

        assertNotNull(manifest);
        assertTrue(manifest.backupId().matches("\\d{8}T\\d{6}Z"));
    }

    @Test
    void 未配置manifest或manifest不存在时被拒() throws IOException {
        PlatformConfig withoutManifest = config(null, "60", false, "maintain,retention");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(args(), withoutManifest, "maintain", REQUIRED_TABLES))
                .getMessage().contains("manifest-uri"));

        Path missing = tempDir.resolve("missing.json");
        PlatformConfig missingManifest = config(missing, "60", false, "maintain,retention");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(args(), missingManifest, "maintain", REQUIRED_TABLES))
                .getMessage().contains("manifest 不存在"));
    }

    @Test
    void 过期manifest被拒() throws IOException {
        Path oldManifest = BackupFixture.writeManifest(
                tempDir.resolve("old"), System.currentTimeMillis() - 2 * 3_600_000L, REQUIRED_TABLES, false);
        PlatformConfig platformConfig = config(oldManifest, "60", false, "maintain,retention");

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(args(), platformConfig, "maintain", REQUIRED_TABLES));

        assertTrue(error.getMessage().contains("不新鲜"), error.getMessage());
    }

    @Test
    void 未覆盖目标表被拒() throws IOException {
        Path partialManifest = BackupFixture.writeFreshManifest(
                tempDir.resolve("partial"), List.of("lake.bronze_orders"));
        PlatformConfig platformConfig = config(partialManifest, "60", false, "maintain,retention");

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(args(), platformConfig, "retention", REQUIRED_TABLES));

        assertTrue(error.getMessage().contains("未覆盖目标表"), error.getMessage());
        assertTrue(error.getMessage().contains("lake.gold_daily_revenue"), error.getMessage());
    }

    @Test
    void force默认不可用且必须带reason() throws IOException {
        Path oldManifest = BackupFixture.writeManifest(
                tempDir.resolve("force"), System.currentTimeMillis() - 2 * 3_600_000L, REQUIRED_TABLES, false);

        PlatformConfig forceDisabled = config(oldManifest, "60", false, "maintain,retention");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(
                        args("--force", "--reason", "breakglass"), forceDisabled, "maintain", REQUIRED_TABLES))
                .getMessage().contains("禁止 --force"));

        PlatformConfig forceEnabled = config(oldManifest, "60", true, "maintain,retention");
        assertTrue(assertThrows(BlockingJobException.class,
                () -> BackupFreshnessGuard.verify(
                        args("--force"), forceEnabled, "maintain", REQUIRED_TABLES))
                .getMessage().contains("--reason"));

        BackupManifest bypassed = BackupFreshnessGuard.verify(
                args("--force", "--reason", "breakglass"), forceEnabled, "maintain", REQUIRED_TABLES);
        assertNotNull(bypassed, "合法的 break-glass 应放行并返回 manifest");
    }

    @Test
    void 未对目标作业开启门时直接跳过() {
        PlatformConfig retentionOnly = config(null, "60", false, "retention");
        assertNull(BackupFreshnessGuard.verify(
                args(), retentionOnly, "maintain", REQUIRED_TABLES));
    }
}
