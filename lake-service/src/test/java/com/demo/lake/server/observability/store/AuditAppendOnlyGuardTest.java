package com.demo.lake.server.observability.store;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 审计只追加的本地守卫（docs/G04_DESIGN.md §3.7.2 / §6 第 5 步）。
 *
 * <p>「应用账号改不了历史」在生产 Postgres profile 下靠 DB 角色授权（infra/postgres/audit_roles.sql）成立，
 * 本地 demo 的 {@code state.user=hive} 是超级用户，**不能**用来验证 UPDATE/DELETE 被拒。
 * 本地能机器验证的是另一半：**代码与状态库模板里根本没有对 {@code lake_audit.events} 的
 * UPDATE / DELETE / TRUNCATE / DDL 语句**——唯一允许删的地方是独立的维护作业
 * {@code AuditRetentionJob}（spark-batch，独立账号，不在本模块）。</p>
 *
 * <p>扫源码而不是扫运行期 SQL：应用账号写错一句 SQL 在本地超级用户下照样能跑通，
 * 只有静态扫描才拦得住。</p>
 */
class AuditAppendOnlyGuardTest {

    /** 这些目录下的代码只能对 lake_audit.events 做 INSERT / SELECT */
    private static final List<String> SCANNED_SOURCES = List.of(
            "lake-service/src/main/java/com/demo/lake/server/observability",
            "lake-service/src/main/java/com/demo/lake/server/controller/AuditController.java");

    /** 状态库 DDL 模板里也不允许出现改审计事件表的语句 */
    private static final String STATE_SQL_DIR = "lake-service/src/main/resources/sql/state";

    /** 去掉注释后，这些写法一律视为「改了历史」 */
    private static final List<Pattern> FORBIDDEN = List.of(
            Pattern.compile("(?is)\\bupdate\\s+lake_audit\\.events\\b"),
            Pattern.compile("(?is)\\bdelete\\s+from\\s+lake_audit\\.events\\b"),
            Pattern.compile("(?is)\\btruncate\\s+(table\\s+)?lake_audit\\.events\\b"),
            Pattern.compile("(?is)\\balter\\s+table\\s+lake_audit\\.events\\b"),
            Pattern.compile("(?is)\\bdrop\\s+table\\s+(if\\s+exists\\s+)?lake_audit\\.events\\b"));

    @Test
    void 应用代码里没有改审计事件表的SQL() {
        Path root = repositoryRoot();
        List<String> offenders = new ArrayList<>();
        int scannedFiles = 0;
        for (String relative : SCANNED_SOURCES) {
            Path target = root.resolve(relative);
            if (!Files.exists(target)) {
                continue;
            }
            for (Path file : javaFiles(target)) {
                scannedFiles++;
                String code = stripComments(read(file));
                for (Pattern pattern : FORBIDDEN) {
                    if (pattern.matcher(code).find()) {
                        offenders.add(root.relativize(file) + " 命中 " + pattern.pattern());
                    }
                }
            }
        }
        assertTrue(scannedFiles > 0, "没扫到任何源文件（工作目录不对？）: " + root);
        assertTrue(offenders.isEmpty(), "审计事件表只允许 INSERT / SELECT，发现改历史的语句: " + offenders);
    }

    @Test
    void 状态库DDL模板里没有改审计事件表的语句() {
        Path root = repositoryRoot();
        Path sqlDir = root.resolve(STATE_SQL_DIR);
        if (!Files.exists(sqlDir)) {
            return;
        }
        List<String> offenders = new ArrayList<>();
        try (Stream<Path> files = Files.list(sqlDir)) {
            for (Path file : files.filter(path -> path.toString().endsWith(".sql")).sorted().toList()) {
                String sql = stripComments(read(file));
                for (Pattern pattern : FORBIDDEN) {
                    if (pattern.matcher(sql).find()) {
                        offenders.add(root.relativize(file) + " 命中 " + pattern.pattern());
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        assertTrue(offenders.isEmpty(), "状态库模板不允许改 lake_audit.events: " + offenders);
    }

    @Test
    void 存储层确实有INSERT和SELECT而不是空壳() {
        Path root = repositoryRoot();
        Path store = root.resolve("lake-service/src/main/java/com/demo/lake/server/observability/store/AuditEventStore.java");
        String code = stripComments(read(store)).toUpperCase(Locale.ROOT);
        assertTrue(code.contains("INSERT INTO"), "AuditEventStore 里应有 INSERT");
        assertTrue(code.contains("SELECT "), "AuditEventStore 里应有 SELECT");
        // 取链头不用 SELECT ... FOR UPDATE：PostgreSQL 的 FOR UPDATE 需要 UPDATE 权限，会与 append-only 回收冲突
        assertFalse(code.contains("FOR UPDATE"), "取链头不能用 FOR UPDATE（需要 UPDATE 权限）");
    }

    private static List<Path> javaFiles(Path target) {
        if (Files.isRegularFile(target)) {
            return List.of(target);
        }
        try (Stream<Path> walk = Files.walk(target)) {
            return walk.filter(path -> path.toString().endsWith(".java")).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String read(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 去掉 // 行注释、块注释与 Javadoc：只扫真正会发给数据库的代码与 SQL 文本 */
    private static String stripComments(String source) {
        String withoutBlock = source.replaceAll("(?s)/\\*.*?\\*/", " ");
        return withoutBlock.replaceAll("(?m)//.*$", " ");
    }

    /**
     * 仓库根：靠「同时有 lake-service/src/main/java 与 platform-common」定位。
     * 不能只看 AGENTS.md——模块里也各有一份 AGENTS.md（单模块 -pl 构建时工作目录就在模块里）。
     */
    private static Path repositoryRoot() {
        Path current = Paths.get("").toAbsolutePath();
        while (current != null) {
            if (Files.isDirectory(current.resolve("lake-service/src/main/java"))
                    && Files.isDirectory(current.resolve("platform-common"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("找不到仓库根（需要同时看到 lake-service 与 platform-common）");
    }
}
