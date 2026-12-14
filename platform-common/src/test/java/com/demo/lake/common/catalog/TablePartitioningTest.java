package com.demo.lake.common.catalog;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** SHOW CREATE TABLE 的分区子句解析：分区演进靠它判断「字段是否已存在」，不能靠猜。 */
class TablePartitioningTest {

    /** Spark 4 + Iceberg 的真实输出形状：列定义之后是 USING / PARTITIONED BY / TBLPROPERTIES 三段。 */
    private static final String LEGACY_SILVER = """
            CREATE TABLE iceberg.lake.silver_orders (
              `order_id` STRING COMMENT '订单号(主键)',
              `dt` DATE COMMENT '业务日期(UTC)',
              `event_time` TIMESTAMP COMMENT '业务发生时间'
            )
            USING iceberg
            PARTITIONED BY (days(event_time))
            TBLPROPERTIES (
              'format-version' = '2',
              'write.delete.mode' = 'copy-on-write'
            )
            """;

    private static final String EVOLVED = LEGACY_SILVER.replace(
            "PARTITIONED BY (days(event_time))", "PARTITIONED BY (days(event_time), dt)");

    @Test
    void readsFieldsAfterCheckingBothPartitionStyles() {
        assertEquals(List.of("days(event_time)"), TablePartitioning.fields(LEGACY_SILVER));
        assertEquals(List.of("days(event_time)", "dt"), TablePartitioning.fields(EVOLVED));
    }

    @Test
    void dtPartitionIsDetectedOnlyAfterEvolution() {
        assertFalse(TablePartitioning.hasField(LEGACY_SILVER, "dt"));
        assertTrue(TablePartitioning.hasField(EVOLVED, "dt"));
        // dt 出现在列定义里不算分区字段：只看 PARTITIONED BY 子句
        assertTrue(LEGACY_SILVER.contains("`dt` DATE"));
        // 分区字段原文带反引号或大小写不同，都视为同一个字段
        assertTrue(TablePartitioning.hasField(EVOLVED, "`DT`"));
        assertTrue(TablePartitioning.hasField("CREATE TABLE t (a INT) USING iceberg PARTITIONED BY (`dt`)", "dt"));
    }

    @Test
    void functionTransformsAreNotConfusedWithColumnIdentity() {
        // days(event_time) 与 dt 取值一一对应，但这是两个不同的分区字段：
        // 用 dt 的谓词只能裁剪后者，混为一个是「看起来对、实则不裁剪」的来源
        assertFalse(TablePartitioning.hasField(EVOLVED, "event_time"));
        assertFalse(TablePartitioning.hasField(LEGACY_SILVER, "days"));
        assertEquals(List.of("days(event_time)", "source_dt"),
                TablePartitioning.fields("CREATE TABLE bronze (a INT) USING iceberg "
                        + "PARTITIONED BY (days(event_time), source_dt)"));
    }

    @Test
    void bucketTransformKeepsCommasInsideParentheses() {
        // 多参数 transform（bucket(8, user_id)）里的逗号不是字段分隔符
        assertEquals(List.of("bucket(8,user_id)", "dt"),
                TablePartitioning.fields("CREATE TABLE t (a INT) USING iceberg "
                        + "PARTITIONED BY (bucket(8, user_id), dt)"));
    }

    @Test
    void unpartitionedOrMissingMetadataYieldsNoFields() {
        assertEquals(List.of(), TablePartitioning.fields("CREATE TABLE t (a INT) USING iceberg"));
        assertEquals(List.of(), TablePartitioning.fields(null));
        assertEquals(List.of(), TablePartitioning.fields(""));
        assertFalse(TablePartitioning.hasField("", "dt"));
    }
}
