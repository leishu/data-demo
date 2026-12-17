package com.demo.lake.common.quality;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlResources;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 质量契约守卫：阈值只有 {@code QualityChecks} 一个事实源，模板、注册表与文件三处一一对应。
 *
 * <p>阈值曾经写死在每个 {@code sql/quality/*.sql} 的字面量里，改一次要全仓搜索，还会出现
 * 「页面看的阈值」和「作业判的阈值」不是同一个数。现在模板统一用 {@code ${threshold}}，
 * 这里挡住两种回退：模板里重新写字面量阈值、注册表与文件不对应。</p>
 */
class QualityContractGuardTest {

    private static final Path QUALITY_SQL_DIR = Paths.get("src/main/resources/sql/quality");
    /** 字面量阈值（数字直接当 threshold），允许出现的地方只有注释 */
    private static final Pattern LITERAL_THRESHOLD =
            Pattern.compile("(?m)^\\s*[0-9]+(\\.[0-9]+)?\\s+AS\\s+threshold");
    /** 渲染后真正落到 SQL 里的阈值列（取第一个捕获组做数值断言） */
    private static final Pattern RENDERED_THRESHOLD =
            Pattern.compile("(?m)^\\s*([0-9]+(?:\\.[0-9]+)?)\\s+AS\\s+threshold[,]?\\s*$");

    private static PlatformConfig config() {
        return PlatformConfig.load();
    }

    private static LogicalDateRange range() {
        return LogicalDateRange.parse("2026-12-01");
    }

    /**
     * 日常与带逻辑日范围两种渲染的 threshold 列都必须等于注册常量。
     *
     * <p>只比字符串包含不够：模板里多一个 threshold 列、或范围渲染时被谓词盖掉都不会被看到。</p>
     */
    @Test
    void 两种渲染的阈值列都等于注册常量() {
        PlatformConfig platformConfig = config();
        for (QualityCheck check : QualityChecks.ALL) {
            assertThresholdColumn(check, QualitySql.render(check, platformConfig), "日常");
            assertThresholdColumn(check, QualitySql.render(check, platformConfig, range()), "带范围");
        }
    }

    private static void assertThresholdColumn(
            QualityCheck check,
            String rendered,
            String mode) {
        Matcher matcher = RENDERED_THRESHOLD.matcher(rendered);
        int count = 0;
        double value = Double.NaN;
        while (matcher.find()) {
            count++;
            value = Double.parseDouble(matcher.group(1));
        }
        assertEquals(1, count,
                check.name() + " 的" + mode + "渲染应正好一个 `<数字> AS threshold` 列");
        assertEquals(check.threshold(), value, 0.0,
                check.name() + " 的" + mode + "渲染阈值应与注册常量一致");
    }

    @Test
    void 模板里禁止字面量阈值兜底() throws IOException {
        for (Path file : qualityFiles()) {
            String source = Files.readString(file, StandardCharsets.UTF_8);
            assertTrue(source.contains("${threshold} AS threshold"),
                    file.getFileName() + " 必须用 ${threshold} 而不是字面量阈值");
            assertFalse(LITERAL_THRESHOLD.matcher(source).find(),
                    file.getFileName() + " 出现字面量阈值，请改为 ${threshold}");
        }
    }

    @Test
    void 模板文件注册表与检查项三处一一对应() throws IOException {
        Set<String> filesOnDisk = new LinkedHashSet<>();
        for (Path file : qualityFiles()) {
            filesOnDisk.add("sql/quality/" + file.getFileName());
        }
        Set<String> registered = new LinkedHashSet<>();
        for (QualityCheck check : QualityChecks.ALL) {
            assertTrue(SqlResources.all().contains(check.resource()),
                    check.name() + " 的模板未登记到 SqlResources: " + check.resource());
            assertTrue(registered.add(check.resource()),
                    "同一个模板被多个检查项引用: " + check.resource());
            String fileName = Paths.get(check.resource()).getFileName().toString();
            assertTrue(fileName.endsWith("_" + check.name() + ".sql"),
                    check.name() + " 的资源文件名应为 <序号>_<检查名>.sql，实际: " + fileName);
        }
        assertEquals(filesOnDisk, registered,
                "sql/quality/ 下的文件与 QualityChecks 注册表必须一一对应");
    }

    @Test
    void 注册表字段自洽() {
        Set<String> names = new LinkedHashSet<>();
        for (QualityCheck check : QualityChecks.ALL) {
            assertTrue(names.add(check.name()), "检查名重复: " + check.name());
            assertNotNull(QualityChecks.get(check.name()), check.name() + " 应能按名字查到");
            assertTrue(Set.of("bronze", "silver", "gold").contains(check.source()),
                    check.name() + " 的 source 只能是层名: " + check.source());
            assertTrue(Set.of("bronze_orders", "silver_orders", "gold_daily_revenue").contains(check.table()),
                    check.name() + " 的 table 必须是精确湖表名（不能是层名）: " + check.table());
            assertTrue(check.lookbackDays() >= 1, check.name() + " 的 lookbackDays 必须 >= 1");
            assertTrue(check.threshold() >= 0, check.name() + " 的 threshold 不能为负");
        }
        assertTrue(QualityChecks.SILVER_BRONZE_RECONCILE.severity() == QualitySeverity.ERROR);
        assertTrue(QualityChecks.SILVER_GOLD_RECONCILE.severity() == QualitySeverity.ERROR);
        assertEquals(QualityScope.FULL_TABLE, QualityChecks.GOLD_ROW_COUNT.scope(),
                "相邻天比值无法按单日拆，必须是全表口径");
        assertEquals(2, QualityChecks.GOLD_SHARE_ANOMALY.lookbackDays(),
                "分布异常需要两日窗口");
    }

    /** sql/quality 下的全部模板（按文件名排序保证断言稳定） */
    private static List<Path> qualityFiles() throws IOException {
        try (Stream<Path> stream = Files.list(QUALITY_SQL_DIR)) {
            return stream.filter(path -> path.getFileName().toString().endsWith(".sql"))
                    .filter(path -> !path.getFileName().toString().startsWith("_"))
                    .sorted()
                    .toList();
        }
    }
}
