package com.demo.lake.batch;

import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;

import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;

/**
 * 入湖来源配置的单一守卫：外部落地模式与显式 fixture 模式的参数都在这里校验。
 *
 * <p>fixture 是测试替身，不是生产数据：必须显式打开 allow-fixture、目录里必须有 fixtures 路径段，
 * 且只允许本地 catalog；这一层是「本地演示别误把夹具当上游」的保险。</p>
 *
 * <p>external 模式不做来源白名单——生产靠 {@code platform.ingest.source.uri} 指向真实落地区。
 * CI / stack 用 external 模式指向夹具目录，是为了验证真实接入路径本身（列文件、缺目录失败），
 * 而不是走 fixture 专用通道。</p>
 */
public final class IngestSourceGuard {

    private IngestSourceGuard() {
    }

    private static final String MODE_EXTERNAL = "external";
    private static final String MODE_FIXTURE = "fixture";
    private static final String FORMAT_PARQUET = "parquet";
    private static final String FIXTURES_SEGMENT = "fixtures";

    public static String mode(Args args, PlatformConfig platformConfig) {
        String mode = args.get("ingest-mode",
                platformConfig.get("platform.ingest.mode", MODE_EXTERNAL)).toLowerCase(Locale.ROOT);
        if (!MODE_EXTERNAL.equals(mode) && !MODE_FIXTURE.equals(mode)) {
            throw new IllegalArgumentException("未知的 platform.ingest.mode: " + mode + "（只支持 external|fixture）");
        }
        return mode;
    }

    public static String sourceUri(Args args, PlatformConfig platformConfig) {
        String fromArgs = args.get("ingest-source");
        if (fromArgs != null && !fromArgs.isBlank()) {
            return fromArgs.trim();
        }
        return platformConfig.getRequired("platform.ingest.source.uri");
    }

    public static String format(Args args, PlatformConfig platformConfig) {
        String format = args.get("ingest-format",
                platformConfig.get("platform.ingest.format", FORMAT_PARQUET)).toLowerCase(Locale.ROOT);
        if (!FORMAT_PARQUET.equals(format)) {
            throw new IllegalArgumentException("暂不支持的落地格式: " + format + "（当前只支持 parquet）");
        }
        return format;
    }

    public static boolean allowFixture(Args args, PlatformConfig platformConfig) {
        return args.flag("allow-fixture")
                || platformConfig.getBoolean("platform.ingest.allow-fixture", false);
    }

    public static void validateFixture(
            String mode,
            String sourceUri,
            boolean allowFixture,
            PlatformConfig platformConfig) {
        if (!MODE_FIXTURE.equals(mode)) {
            return;
        }
        if (platformConfig.isHiveCatalog() || platformConfig.isObjectStorage()) {
            throw new IllegalStateException("fixture 模式禁止用于 hive catalog / 对象存储配置");
        }
        if (!allowFixture) {
            throw new IllegalStateException("fixture 模式必须显式允许: platform.ingest.allow-fixture=true");
        }
        Path sourcePath = localPath(sourceUri);
        for (Path segment : sourcePath) {
            if (FIXTURES_SEGMENT.equals(segment.toString())) {
                return;
            }
        }
        throw new IllegalArgumentException("fixture 模式只允许读取 fixtures/ 下的目录: " + sourceUri);
    }

    /** 把本地路径与 file:// URI 统一成 Path；fixture 模式不接受 s3a:// 等远端落地目录 */
    public static Path localPath(String sourceUri) {
        if (sourceUri.contains("://")) {
            URI uri = URI.create(sourceUri);
            if (!"file".equalsIgnoreCase(uri.getScheme())) {
                throw new IllegalArgumentException("fixture 模式只支持本地文件或 file:// URI: " + sourceUri);
            }
            return Paths.get(uri).toAbsolutePath().normalize();
        }
        return Paths.get(sourceUri).toAbsolutePath().normalize();
    }
}
