package com.demo.lake.batch.job;

import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * maintain 拆分（--compact / --cleanup）与保留参数 fail fast（G03_DESIGN §3.6.3）。
 */
class MaintainJobTest {

    @AfterEach
    void clearBackupProperties() {
        System.clearProperty("platform.backup.manifest-uri");
        System.clearProperty("platform.backup.max-age-minutes");
        System.clearProperty("platform.backup.require-for");
        System.clearProperty("platform.backup.allow-force");
        System.clearProperty("platform.maintain.snapshot-retention-days");
        System.clearProperty("platform.maintain.retain-last");
        System.clearProperty("platform.maintain.orphan-retention-hours");
    }

    @Test
    void 默认只做安全压缩cleanup需显式打开() {
        Args defaults = Args.parse(new String[]{"--job", "maintain"});
        assertTrue(MaintainJob.isCompact(defaults), "不传参数时默认只做安全压缩");
        assertFalse(MaintainJob.isCleanup(defaults));

        Args compactOnly = Args.parse(new String[]{"--job", "maintain", "--compact"});
        assertTrue(MaintainJob.isCompact(compactOnly));
        assertFalse(MaintainJob.isCleanup(compactOnly));

        Args cleanupOnly = Args.parse(new String[]{"--job", "maintain", "--cleanup"});
        assertFalse(MaintainJob.isCompact(cleanupOnly), "只给 --cleanup 时不再顺带压缩");
        assertTrue(MaintainJob.isCleanup(cleanupOnly));

        Args both = Args.parse(new String[]{"--job", "maintain", "--compact", "--cleanup"});
        assertTrue(MaintainJob.isCompact(both));
        assertTrue(MaintainJob.isCleanup(both));
    }

    @Test
    void 非法保留参数failFast且孤儿阈值必须大于窗口加24小时() {
        assertDoesNotThrow(() -> MaintainJob.validateRetention(7, 10, 240));
        assertDoesNotThrow(() -> MaintainJob.validateRetention(7, 10, 192), "192 是 7*24+24 的边界值");

        assertThrows(BlockingJobException.class, () -> MaintainJob.validateRetention(7, 10, 191));
        assertThrows(BlockingJobException.class, () -> MaintainJob.validateRetention(0, 10, 240));
        assertThrows(BlockingJobException.class, () -> MaintainJob.validateRetention(7, 0, 240));

        BlockingJobException legacyDefault = assertThrows(BlockingJobException.class,
                () -> MaintainJob.validateRetention(7, 10, 168));
        assertTrue(legacyDefault.getMessage().contains("orphan-retention-hours"),
                "教学值 168 必须被拒绝并提示阈值规则: " + legacyDefault.getMessage());
        assertTrue(legacyDefault.getMessage().contains("240"), legacyDefault.getMessage());
    }

    @Test
    void cleanup没有审批被拒() {
        PlatformConfig platformConfig = configWithoutManifest();

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new MaintainJob().run(null, platformConfig,
                        Args.parse(new String[]{"--job", "maintain", "--cleanup"})));

        assertTrue(error.getMessage().contains("--approval"), error.getMessage());
    }

    @Test
    void cleanup没有新鲜备份被拒() {
        PlatformConfig platformConfig = configWithoutManifest();

        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new MaintainJob().run(null, platformConfig,
                        Args.parse(new String[]{"--job", "maintain", "--cleanup", "--approval", "OPS-1"})));

        assertTrue(error.getMessage().contains("manifest-uri"), error.getMessage());
    }

    private static PlatformConfig configWithoutManifest() {
        System.setProperty("platform.backup.manifest-uri", "");
        System.setProperty("platform.backup.require-for", "maintain,retention");
        System.setProperty("platform.backup.allow-force", "false");
        return PlatformConfig.load();
    }
}
