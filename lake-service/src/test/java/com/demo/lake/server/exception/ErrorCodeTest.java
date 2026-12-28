package com.demo.lake.server.exception;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 错误码表的守卫：状态必须是 4xx/5xx，对外文案不能混进内部细节，每个码都要真的被用到。
 *
 * <p>加新码时如果这里挂了，先确认它属于哪个域、状态是否正确，再补一条业务单测。</p>
 */
class ErrorCodeTest {

    @Test
    void 每个码都有合法的HTTP状态() {
        for (ErrorCode code : ErrorCode.values()) {
            int status = code.status().value();
            assertTrue(status >= 400 && status < 600,
                    code + " 的状态 " + status + " 不是 4xx/5xx");
        }
    }

    @Test
    void 码名是全大写下划线且带已知域前缀() {
        Set<String> names = Stream.of(ErrorCode.values())
                .map(ErrorCode::name)
                .collect(Collectors.toSet());
        assertEquals(ErrorCode.values().length, names.size(), "错误码名重复");

        for (ErrorCode code : ErrorCode.values()) {
            String name = code.name();
            assertTrue(name.matches("[A-Z][A-Z0-9_]*"), name + " 不是全大写下划线");
            assertFalse(allowedStatuses(name).isEmpty(), name + " 的域前缀未知");
            assertTrue(allowedStatuses(name).contains(code.status().value()),
                    name + " 不允许使用 HTTP " + code.status().value());
        }
    }

    @Test
    void 报表区间非法码是400() {
        assertEquals(400, ErrorCode.REPORT_RANGE_INVALID.status().value());
    }

    @Test
    void 对外提示不含内部命令与地址() {
        for (ErrorCode code : ErrorCode.values()) {
            String hint = code.hint();
            assertFalse(hint.contains("bin/"), code + " 的 hint 泄露了内部脚本路径：" + hint);
            assertFalse(hint.contains("jdbc:"), code + " 的 hint 泄露了连接串：" + hint);
            assertFalse(hint.contains("localhost"), code + " 的 hint 泄露了主机名：" + hint);
        }
    }

    @Test
    void 每个码都有非空的运维提示() {
        for (ErrorCode code : ErrorCode.values()) {
            assertFalse(code.operatorHint().isBlank(), code + " 缺少运维提示");
        }
    }

    @Test
    void 服务端错误的对外文案不含异常细节() {
        for (ErrorCode code : ErrorCode.values()) {
            if (!code.status().is5xxServerError()) {
                continue;
            }
            assertFalse(code.message().contains("Exception"),
                    code + " 的对外文案混进了异常类名：" + code.message());
            assertFalse(code.message().contains("at "),
                    code + " 的对外文案混进了堆栈：" + code.message());
        }
    }

    @Test
    void 每个码都在枚举之外被引用() throws IOException {
        Path sourceRoot = projectRoot().resolve("lake-service/src/main/java");
        String sources;
        try (Stream<Path> paths = Files.walk(sourceRoot)) {
            sources = paths
                    .filter(path -> path.toString().endsWith(".java"))
                    .filter(path -> !path.getFileName().toString().equals("ErrorCode.java"))
                    .map(path -> read(path))
                    .collect(Collectors.joining("\n"));
        }
        for (ErrorCode code : ErrorCode.values()) {
            assertTrue(sources.contains(code.name()),
                    code + " 只在枚举里声明，没有在业务代码里被引用");
        }
    }

    private static Set<Integer> allowedStatuses(String name) {
        if (name.startsWith("AUTH_")) {
            return Set.of(400, 401, 403, 429);
        }
        if (name.startsWith("QUOTA_")) {
            return Set.of(429);
        }
        if (name.startsWith("BATCH_")) {
            return Set.of(400, 403, 404, 409, 429, 503);
        }
        if (name.startsWith("GOV_") || name.startsWith("AUDIT_")) {
            return Set.of(400, 404);
        }
        if (name.startsWith("SEMANTIC_")) {
            return Set.of(400);
        }
        if (name.startsWith("REPORT_")) {
            return Set.of(400);
        }
        if (name.startsWith("QUERY_")) {
            return Set.of(400, 503);
        }
        if (name.startsWith("EXPORT_")) {
            return Set.of(400, 403, 409);
        }
        if (name.startsWith("CLIENT_")) {
            return Set.of(400, 404, 405, 415, 429);
        }
        if (name.startsWith("REQUEST_")) {
            return Set.of(409, 429);
        }
        return name.startsWith("SYS_") ? Set.of(500, 503) : Set.of();
    }

    private static String read(Path path) {
        try {
            return Files.readString(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** surefire 的 user.dir 是模块目录，向上找仓库根，兼容从根目录或模块目录跑测试。 */
    static Path projectRoot() {
        Path dir = Path.of("").toAbsolutePath();
        for (int i = 0; i < 5; i++) {
            if (Files.isDirectory(dir.resolve("lake-service")) && Files.isDirectory(dir.resolve("docs"))) {
                return dir;
            }
            Path parent = dir.getParent();
            if (parent == null) {
                break;
            }
            dir = parent;
        }
        throw new IllegalStateException("找不到项目根目录: " + dir);
    }
}
