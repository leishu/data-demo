package com.demo.lake.batch;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 入湖守卫的纯逻辑单测：不启 Spark 会话，验证配置与 schema 的失败语义。 */
class IngestGuardsTest {

    /** bronze DDL 里的列定义行：两空格缩进 + 列名 + 类型 */
    private static final Pattern COLUMN_LINE = Pattern.compile("^ {2}([a-z][a-z0-9_]*)\\s+[A-Z]");
    private static final List<String> KEYS = List.of(
            "platform.ingest.mode", "platform.ingest.format", "platform.ingest.source.uri",
            "platform.ingest.allow-fixture", "platform.catalog.type", "platform.warehouse");
    private final Map<String, String> saved = new HashMap<>();

    @BeforeEach
    void clearIngestProperties() {
        KEYS.forEach(key -> {
            saved.put(key, System.getProperty(key));
            System.clearProperty(key);
        });
        // 本地仓库的 conf/platform.properties 可能是 hive/对象存储，守卫单测只验证逻辑，固定成本地 catalog
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.warehouse", "warehouse");
    }

    @AfterEach
    void restoreIngestProperties() {
        saved.forEach((key, value) -> {
            if (value == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, value);
            }
        });
    }

    @Test
    void 默认模式是external且格式是parquet() {
        Args args = Args.parse(new String[0]);
        PlatformConfig platformConfig = PlatformConfig.load();
        assertEquals("external", IngestSourceGuard.mode(args, platformConfig));
        assertEquals("parquet", IngestSourceGuard.format(args, platformConfig));
    }

    @Test
    void 外部落地目录缺失时抛必填配置异常() {
        Args args = Args.parse(new String[0]);
        PlatformConfig platformConfig = PlatformConfig.load();
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> IngestSourceGuard.sourceUri(args, platformConfig));
        assertTrue(error.getMessage().contains("缺少必填配置: platform.ingest.source.uri"), error.getMessage());
    }

    @Test
    void fixture模式拒绝非fixtures路径和未显式允许() {
        Args args = Args.parse(new String[]{"--ingest-mode", "fixture", "--ingest-source", "data/landing/orders"});
        PlatformConfig platformConfig = PlatformConfig.load();
        String sourceUri = IngestSourceGuard.sourceUri(args, platformConfig);
        assertThrows(IllegalStateException.class,
                () -> IngestSourceGuard.validateFixture("fixture", sourceUri, false, platformConfig));
        assertThrows(IllegalArgumentException.class,
                () -> IngestSourceGuard.validateFixture("fixture", sourceUri, true, platformConfig));
    }

    @Test
    void schema守卫允许加列但拒绝缺列和改类型() {
        StructType compatible = new StructType()
                .add("order_id", DataTypes.StringType)
                .add("user_id", DataTypes.StringType)
                .add("merchant_id", DataTypes.StringType)
                .add("category", DataTypes.StringType)
                .add("amount", new DecimalType(12, 2))
                .add("currency", DataTypes.StringType)
                .add("status", DataTypes.StringType)
                .add("event_time", DataTypes.TimestampType)
                .add("channel", DataTypes.StringType);
        assertTrue(IngestSchemaGuard.violations(compatible).isEmpty());
        assertEquals(List.of("channel"), IngestSchemaGuard.extraColumns(compatible));

        StructType missing = new StructType()
                .add("order_id", DataTypes.StringType)
                .add("user_id", DataTypes.StringType)
                .add("merchant_id", DataTypes.StringType)
                .add("category", DataTypes.StringType)
                .add("amount", new DecimalType(12, 2))
                .add("currency", DataTypes.StringType)
                .add("event_time", DataTypes.TimestampType)
                .add("channel", DataTypes.StringType);
        assertTrue(IngestSchemaGuard.violations(missing).stream()
                .anyMatch(problem -> problem.contains("缺少必填列 status")));

        StructType changed = new StructType()
                .add("order_id", DataTypes.StringType)
                .add("user_id", DataTypes.StringType)
                .add("merchant_id", DataTypes.StringType)
                .add("category", DataTypes.StringType)
                .add("amount", DataTypes.StringType)
                .add("currency", DataTypes.StringType)
                .add("status", DataTypes.StringType)
                .add("event_time", DataTypes.TimestampType)
                .add("channel", DataTypes.StringType);
        assertTrue(IngestSchemaGuard.violations(changed).stream()
                .anyMatch(problem -> problem.contains("列 amount 类型不兼容")));
    }

    @Test
    void schema守卫允许值放得下的decimal收窄和timestamp_ntz() {
        assertTrue(IngestSchemaGuard.violations(
                contractWith(Map.of("amount", new DecimalType(10, 2)))).isEmpty());
        assertTrue(IngestSchemaGuard.violations(
                contractWith(Map.of("event_time", DataTypes.TimestampNTZType))).isEmpty());

        assertTrue(IngestSchemaGuard.violations(
                        contractWith(Map.of("amount", new DecimalType(14, 2)))).stream()
                .anyMatch(problem -> problem.contains("列 amount 类型不兼容")));
        assertTrue(IngestSchemaGuard.violations(
                        contractWith(Map.of("amount", new DecimalType(12, 4)))).stream()
                .anyMatch(problem -> problem.contains("列 amount 类型不兼容")));
    }

    @Test
    void extraColumns不含入湖生成列() {
        StructType source = contractWith(Map.of())
                .add("channel", DataTypes.StringType)
                .add("run_id", DataTypes.StringType)
                .add("source_dt", DataTypes.DateType)
                .add("ingest_time", DataTypes.TimestampType);
        assertEquals(List.of("channel"), IngestSchemaGuard.extraColumns(source));
        assertTrue(IngestSchemaGuard.isGeneratedColumn("run_id"));
        assertTrue(IngestSchemaGuard.isGeneratedColumn("source_dt"), "上游自带 source_dt 也不能覆盖入湖生成值");
    }

    @Test
    void 已有额外列改类型被拒绝新加列放行() {
        StructType bronze = contractWith(Map.of()).add("channel", DataTypes.StringType);
        StructType newColumn = contractWith(Map.of())
                .add("channel", DataTypes.StringType)
                .add("coupon", DataTypes.StringType);
        assertTrue(IngestSchemaGuard.evolutionViolations(bronze, newColumn).isEmpty());

        StructType changedType = contractWith(Map.of()).add("channel", DataTypes.IntegerType);
        assertTrue(IngestSchemaGuard.evolutionViolations(bronze, changedType).stream()
                .anyMatch(problem -> problem.contains("列 channel 类型不兼容（bronze 已有）")));
        assertThrows(IllegalArgumentException.class,
                () -> IngestSchemaGuard.validateEvolution(bronze, changedType));
    }

    @Test
    void schema契约与bronze建表DDL不漂移() {
        String bronzeDdl = LakeTables.all(PlatformConfig.load()).stream()
                .filter(sql -> sql.contains("CREATE TABLE IF NOT EXISTS")
                        && sql.contains(LakeTables.BRONZE_ORDERS))
                .findFirst()
                .orElseThrow();
        List<String> ingestsGenerated = List.of("ingest_time", "source_file", "source_dt", "run_id");
        assertEquals(ingestsGenerated, IngestSchemaGuard.generatedColumns(),
                "新增入湖生成列必须同步这里的排除清单，否则下面的 DDL 漂移断言会漏检");
        List<String> ddlColumns = new ArrayList<>();
        for (String line : bronzeDdl.split("\\R")) {
            Matcher matcher = COLUMN_LINE.matcher(line);
            if (matcher.find() && !ingestsGenerated.contains(matcher.group(1))) {
                ddlColumns.add(matcher.group(1));
            }
        }
        assertEquals(IngestSchemaGuard.requiredColumnNames(), ddlColumns,
                "IngestSchemaGuard 的契约列必须与 sql/ddl/10_bronze_orders.sql 一致");
    }

    private static StructType contractWith(Map<String, DataType> overrides) {
        StructType schema = new StructType();
        for (Map.Entry<String, DataType> entry : IngestSchemaGuard.requiredColumns().entrySet()) {
            schema = schema.add(entry.getKey(), overrides.getOrDefault(entry.getKey(), entry.getValue()));
        }
        return schema;
    }
}
