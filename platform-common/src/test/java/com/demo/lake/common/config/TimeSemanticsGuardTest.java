package com.demo.lake.common.config;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 时间口径门禁：把 {@code docs/TIME_SEMANTICS.md} 里能机器判定的规则钉成测试。
 *
 * <p>这些规则的共同点是**违反之后不会报错，只会静默偏 8 小时**——在 UTC 的 CI 机器上看不出来，
 * 到了 +08:00 的开发机或反过来才出问题，而且症状（窗口少 8 小时、柱子错位、ID 时间对不上）看起来
 * 都像别处的 bug。所以靠 review 记不住，只能拦。</p>
 *
 * <p>扫的是四个模块的 {@code src/main/java} 与 {@code lake-ui/src}：单模块构建（{@code -pl}）时
 * 找得到的就扫，找不到的跳过，不因为「没 checkout 兄弟模块」而误报。根目录靠向上找 {@code AGENTS.md}。</p>
 */
class TimeSemanticsGuardTest {

    /** 被扫描的源码根：模块 → 相对仓库根的子目录 */
    private static final Map<String, String> SOURCE_ROOTS = new LinkedHashMap<>();

    static {
        SOURCE_ROOTS.put("platform-common", "platform-common/src/main/java");
        SOURCE_ROOTS.put("spark-batch", "spark-batch/src/main/java");
        SOURCE_ROOTS.put("lake-service", "lake-service/src/main/java");
        SOURCE_ROOTS.put("lake-adhoc", "lake-adhoc/src/main/java");
        SOURCE_ROOTS.put("lake-ui", "lake-ui/src");
    }

    /** 禁止出现的写法 → 为什么禁（TIME_SEMANTICS.md 的规则编号） */
    private static final Map<String, String> BANNED = new LinkedHashMap<>();

    static {
        BANNED.put("ZoneId.systemDefault(", "规则 6：JVM 默认时区不可作为口径，用 PlatformConfig.displayZone()");
        BANNED.put("ZoneOffset.systemDefault(", "规则 6：同上");
        BANNED.put("LocalDate.now()", "规则 1：无参 now() 取 JVM 默认时区，用 LocalDate.now(ZoneOffset.UTC) 或注入的 Clock");
        BANNED.put("LocalDateTime.now()", "规则 1：同上，用 LocalDateTime.now(ZoneOffset.UTC)");
        BANNED.put("LocalTime.now()", "规则 1：同上");
        BANNED.put("Instant.now().atZone", "规则 6：先给 Instant 指定时区，别让它落到 JVM 默认时区");
        BANNED.put("new SimpleDateFormat(", "规则 1：SimpleDateFormat 带 JVM 默认时区，用 DateTimeFormatter + 显式时区");
        BANNED.put("Calendar.getInstance(", "规则 1：Calendar 带 JVM 默认时区");
        BANNED.put("ZoneId.of(\"Asia/Shanghai\")", "规则 6：时区字面量只允许出现在 PlatformConfig（单一来源）");
        BANNED.put("DISPLAY_TZ_OFFSET_MS = ", "规则 6：前端偏移量只从 /api/config 的 display 段来");
    }

    /** 唯一允许改时区字面量的文件（相对仓库根）：单一来源的定义处 */
    private static final List<String> SINGLE_SOURCE_FILES = List.of(
            "platform-common/src/main/java/com/demo/lake/common/config/PlatformConfig.java",
            // 前端的兜底值就在 utils.js 的 displayZone 初始值里，改了配置也只在配置拉不到时生效
            "lake-ui/src/utils.js");

    @Test
    void 不依赖JVM默认时区且时区字面量只有一处() {
        Path root = repositoryRoot();
        List<String> violations = new ArrayList<>();
        int scanned = 0;

        for (Map.Entry<String, String> entry : SOURCE_ROOTS.entrySet()) {
            Path sourceRoot = root.resolve(entry.getValue());
            if (!Files.isDirectory(sourceRoot)) {
                continue;
            }
            for (Path file : sources(sourceRoot)) {
                scanned++;
                String relative = root.relativize(file).toString().replace('\\', '/');
                List<String> lines = read(file);
                for (int i = 0; i < lines.size(); i++) {
                    // 注释里提这些名字是在解释为什么禁，不算违规；只查真正会跑的代码行
                    if (isComment(lines.get(i))) {
                        continue;
                    }
                    for (Map.Entry<String, String> banned : BANNED.entrySet()) {
                        if (!lines.get(i).contains(banned.getKey())) {
                            continue;
                        }
                        if (SINGLE_SOURCE_FILES.contains(relative)) {
                            continue;
                        }
                        violations.add(String.format("%s:%d 出现 `%s` —— %s",
                                relative, i + 1, banned.getKey(), banned.getValue()));
                    }
                }
            }
        }

        assertTrue(scanned > 0, "没有扫到任何源码，检查 SOURCE_ROOTS 与仓库根: " + root);
        assertFalse(!violations.isEmpty(), "时间口径违规（见 docs/TIME_SEMANTICS.md）：\n"
                + String.join("\n", violations));
    }

    @Test
    void 展示时区在PlatformConfig里只有一处定义() {
        PlatformConfig platformConfig = PlatformConfig.load();
        assertTrue(platformConfig.displayZone().getId().contains("/"),
                "displayZone() 必须是带地区的 IANA 时区，不能是固定偏移: " + platformConfig.displayZone());
        // 默认北京：偏移 +480 分钟（UTC+8），且不随 JVM 默认时区变化
        assertTrue(PlatformConfig.DEFAULT_DISPLAY_ZONE.getId().equals("Asia/Shanghai"),
                "默认展示时区变了，前端兜底值与文档要一起改: " + PlatformConfig.DEFAULT_DISPLAY_ZONE);
    }

    private static boolean isComment(String line) {
        String trimmed = line.trim();
        return trimmed.startsWith("//") || trimmed.startsWith("*") || trimmed.startsWith("/*");
    }

    private static Path repositoryRoot() {
        Path current = Paths.get("").toAbsolutePath();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("AGENTS.md"))) {
                return current;
            }
            current = current.getParent();
        }
        return Paths.get("").toAbsolutePath();
    }

    private static List<Path> sources(Path sourceRoot) {
        try (Stream<Path> walk = Files.walk(sourceRoot)) {
            return walk.filter(Files::isRegularFile)
                    .filter(path -> path.toString().endsWith(".java") || path.toString().endsWith(".js"))
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<String> read(Path file) {
        try {
            return Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
