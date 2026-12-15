package com.demo.lake.batch;

import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;

import java.util.List;
import java.util.Locale;

/**
 * 破坏性作业的审批与备份新鲜度门（G03_DESIGN §3.6.4）。
 *
 * <p>和 {@link IngestSourceGuard} 同层：只做拒绝非法输入，不执行清理。
 * 判定顺序：是否对当前作业开启门 → {@code --approval} 非空 → 读取 manifest →
 * 新鲜度（{@code finished_ms} 在 {@code max-age-minutes} 内）→ 覆盖目标表。
 * 不通过一律抛 {@link BlockingJobException}（批处理退出码 4，调度器不重试）。</p>
 *
 * <p>{@code --force --reason} 只用于 break-glass：必须同时打开
 * {@code platform.backup.allow-force=true}，并打印审计行；生产默认关闭。</p>
 */
public final class BackupFreshnessGuard {

    public static final String MANIFEST_URI = "platform.backup.manifest-uri";
    public static final String MAX_AGE_MINUTES = "platform.backup.max-age-minutes";
    public static final String REQUIRE_FOR = "platform.backup.require-for";
    public static final String ALLOW_FORCE = "platform.backup.allow-force";
    private static final int DEFAULT_MAX_AGE_MINUTES = 1440;
    private static final String DEFAULT_REQUIRE_FOR = "maintain,retention";

    private BackupFreshnessGuard() {
    }

    /** 校验并返回 {@code --approval <ticket>}；缺失直接阻断（退出码 4） */
    public static String requireApproval(Args args, String job) {
        String approval = args.get("approval");
        if (approval == null || approval.isBlank()) {
            throw new BlockingJobException(job + " 的破坏性操作需要 --approval <ticket>（如 --approval OPS-1234）");
        }
        return approval.trim();
    }

    /** 该作业是否需要过备份新鲜度门（platform.backup.require-for，逗号分隔） */
    public static boolean isRequired(PlatformConfig platformConfig, String job) {
        String configured = platformConfig.get(REQUIRE_FOR, DEFAULT_REQUIRE_FOR);
        for (String item : configured.split(",")) {
            if (item.trim().equalsIgnoreCase(job)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 备份新鲜度与覆盖范围校验。
     *
     * @return 通过时返回读取到的 manifest；门未开启或 {@code --force} 绕过且 manifest 不可读时返回 {@code null}
     * @throws BlockingJobException 缺失配置、manifest 不可解析、过期、不覆盖目标表或非法 force
     */
    public static BackupManifest verify(
            Args args,
            PlatformConfig platformConfig,
            String job,
            List<String> requiredTables) {
        if (!isRequired(platformConfig, job)) {
            return null;
        }
        boolean isForce = args.flag("force");
        if (isForce) {
            if (!platformConfig.getBoolean(ALLOW_FORCE, false)) {
                throw new BlockingJobException("备份新鲜度门不通过且 " + ALLOW_FORCE
                        + "=false，禁止 --force（job=" + job + "）");
            }
            String reason = args.get("reason");
            if (reason == null || reason.isBlank()) {
                throw new BlockingJobException("--force 必须带 --reason <break-glass reason>（job=" + job + "）");
            }
            System.out.printf("AUDIT event=backup.gate.force job=%s reason=%s%n", job, reason.trim());
            try {
                return BackupManifest.load(platformConfig.get(MANIFEST_URI, ""), platformConfig);
            } catch (BlockingJobException e) {
                return null;
            }
        }

        String location = platformConfig.get(MANIFEST_URI, "");
        if (location.isBlank()) {
            throw new BlockingJobException("备份新鲜度门不通过：未配置 " + MANIFEST_URI + "（job=" + job + "）");
        }
        BackupManifest manifest = BackupManifest.load(location, platformConfig);
        int maxAgeMinutes = platformConfig.getInt(MAX_AGE_MINUTES, DEFAULT_MAX_AGE_MINUTES);
        if (maxAgeMinutes <= 0) {
            throw new BlockingJobException(MAX_AGE_MINUTES + " 必须为正整数: " + maxAgeMinutes);
        }
        long ageMs = System.currentTimeMillis() - manifest.finishedMs();
        if (ageMs > maxAgeMinutes * 60_000L) {
            throw new BlockingJobException(String.format(Locale.ROOT,
                    "备份不新鲜（新鲜度门不通过）：backup_id=%s 的 finished_ms=%d 距今 %d 分钟，超过上限 %d 分钟",
                    manifest.backupId(), manifest.finishedMs(), ageMs / 60_000L, maxAgeMinutes));
        }
        List<String> missingTables = manifest.missingTables(requiredTables);
        if (!missingTables.isEmpty()) {
            throw new BlockingJobException("备份新鲜度门不通过：manifest 未覆盖目标表 "
                    + String.join(", ", missingTables) + "（backup_id=" + manifest.backupId() + "）");
        }
        System.out.printf("[backup-gate] 通过：job=%s backup_id=%s age_minutes=%d%n",
                job, manifest.backupId(), ageMs / 60_000L);
        return manifest;
    }
}
