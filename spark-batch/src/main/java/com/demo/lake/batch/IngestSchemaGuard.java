package com.demo.lake.batch;

import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 入湖前 schema 契约守卫：缺列/改类型直接拒绝，加列不阻断入湖。
 *
 * <p>契约是 bronze_orders 的落地列（不含 ingest_time / source_file / source_dt / run_id 这
 * 四个入湖时生成的列），与 {@code sql/ddl/10_bronze_orders.sql} 的一致性由
 * {@code IngestGuardsTest} 守卫。</p>
 *
 * <p>额外列（上游加列）由 {@code IngestJob} 走 V4 迁移 ADD COLUMNS 自动补进 bronze，
 * 当次 INSERT 就会带上；已存在的额外列若被上游改类型，由 {@link #evolutionViolations} 拒绝。</p>
 *
 * <p>这边只做纯逻辑判断，不写表；失败发生在 INSERT 之前，避免留下半截写入。</p>
 */
public final class IngestSchemaGuard {

    private IngestSchemaGuard() {
    }

    private static final Map<String, DataType> REQUIRED = contractDefinition();
    /** 入湖时由作业生成、不接受上游同名列的列（否则会污染溯源） */
    private static final List<String> GENERATED = List.of("ingest_time", "source_file", "source_dt", "run_id");

    /** 返回不兼容的原因；为空表示可以入湖 */
    public static List<String> violations(StructType schema) {
        List<String> problems = new ArrayList<>();
        if (schema == null) {
            problems.add("schema 为空");
            return problems;
        }
        for (Map.Entry<String, DataType> entry : REQUIRED.entrySet()) {
            String column = entry.getKey();
            StructField field = schema.fields() == null ? null : find(schema, column);
            if (field == null) {
                problems.add("缺少必填列 " + column);
                continue;
            }
            DataType expected = entry.getValue();
            if (!compatible(expected, field.dataType())) {
                problems.add("列 " + column + " 类型不兼容: 期望 " + expected.simpleString()
                        + " 实际 " + field.dataType().simpleString());
            }
        }
        return problems;
    }

    public static void validate(StructType schema) {
        List<String> problems = violations(schema);
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException("上游 schema 与入湖契约不兼容: " + String.join("; ", problems));
        }
    }

    /** 上游额外列（不含契约列与入湖生成列），由调用方 ADD COLUMNS 补进 bronze */
    public static List<String> extraColumns(StructType schema) {
        List<String> extras = new ArrayList<>();
        if (schema == null) {
            return extras;
        }
        for (StructField field : schema.fields()) {
            if (!REQUIRED.containsKey(field.name()) && !isGeneratedColumn(field.name())) {
                extras.add(field.name());
            }
        }
        return extras;
    }

    /**
     * 已存在的额外列不能被上游悄悄改类型：契约列由 {@link #violations} 管，
     * 这里只盯 bronze 里已经有的非契约列（ADD COLUMNS 加进去的那些）。
     */
    public static List<String> evolutionViolations(StructType bronzeSchema, StructType sourceSchema) {
        List<String> problems = new ArrayList<>();
        if (bronzeSchema == null || sourceSchema == null) {
            return problems;
        }
        for (StructField sourceField : sourceSchema.fields()) {
            if (REQUIRED.containsKey(sourceField.name()) || isGeneratedColumn(sourceField.name())) {
                continue;
            }
            StructField bronzeField = find(bronzeSchema, sourceField.name());
            if (bronzeField != null && !compatible(bronzeField.dataType(), sourceField.dataType())) {
                problems.add("列 " + sourceField.name() + " 类型不兼容（bronze 已有）: 期望 "
                        + bronzeField.dataType().simpleString()
                        + " 实际 " + sourceField.dataType().simpleString());
            }
        }
        return problems;
    }

    public static void validateEvolution(StructType bronzeSchema, StructType sourceSchema) {
        List<String> problems = evolutionViolations(bronzeSchema, sourceSchema);
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException("上游 schema 与 bronze 已有列不兼容: " + String.join("; ", problems));
        }
    }

    /** 入湖时生成的列：ingest_time / source_file / source_dt / run_id */
    public static List<String> generatedColumns() {
        return GENERATED;
    }

    public static boolean isGeneratedColumn(String column) {
        return GENERATED.contains(column);
    }

    /** 契约列名（顺序与 bronze DDL 一致），供 DDL 漂移守卫测试使用 */
    public static List<String> requiredColumnNames() {
        return new ArrayList<>(REQUIRED.keySet());
    }

    /** 契约列与类型（只读），供调用方构造基线 schema 或做显式校验 */
    public static Map<String, DataType> requiredColumns() {
        return Collections.unmodifiableMap(REQUIRED);
    }

    /**
     * 允许「值放得下」的收窄：同 scale、精度不超过契约的 decimal 可以安全写入；
     * TIMESTAMP_NTZ 与 TIMESTAMP（会话时区固定 UTC）在入湖语义上等价。
     */
    private static boolean compatible(DataType expected, DataType actual) {
        if (expected.equals(actual)) {
            return true;
        }
        if (expected instanceof DecimalType expectedDecimal && actual instanceof DecimalType actualDecimal) {
            return actualDecimal.scale() == expectedDecimal.scale()
                    && actualDecimal.precision() <= expectedDecimal.precision();
        }
        return DataTypes.TimestampType.equals(expected) && DataTypes.TimestampNTZType.equals(actual);
    }

    private static StructField find(StructType schema, String column) {
        for (StructField field : schema.fields()) {
            if (column.equals(field.name())) {
                return field;
            }
        }
        return null;
    }

    /** 契约定义：bronze_orders 的落地列与类型（顺序与 DDL 一致） */
    private static Map<String, DataType> contractDefinition() {
        Map<String, DataType> columns = new LinkedHashMap<>();
        columns.put("order_id", DataTypes.StringType);
        columns.put("user_id", DataTypes.StringType);
        columns.put("merchant_id", DataTypes.StringType);
        columns.put("category", DataTypes.StringType);
        columns.put("amount", new DecimalType(12, 2));
        columns.put("currency", DataTypes.StringType);
        columns.put("status", DataTypes.StringType);
        columns.put("event_time", DataTypes.TimestampType);
        return columns;
    }
}
