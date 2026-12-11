package com.demo.lake.batch;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 锁住 PR2 依赖的 Iceberg 行为（Spark 4.1 + Iceberg 1.11）：
 * <ol>
 *   <li>{@code INSERT OVERWRITE ... PARTITION (dt = ...)} 语法可用，且只替换指定分区；</li>
 *   <li>结果为 0 行时静态覆盖<b>不会</b>删除该分区——空日仍需独立的 DELETE 语句。</li>
 * </ol>
 */
class IcebergPartitionOverwriteSpikeTest {

    private static final String DAY = "2026-12-01";
    private static final String NEXT_DAY = "2026-12-02";

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static TableRef gold;

    @BeforeAll
    static void setUp() {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_spike");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        PlatformConfig config = PlatformConfig.load();
        spark = SparkSessionFactory.create(config, "iceberg-partition-overwrite-spike");
        LakeTables.all(config).forEach(ddl -> spark.sql(ddl));
        gold = TableRef.of(config, LakeTables.GOLD_DAILY_REVENUE);
        spark.sql("INSERT INTO " + gold.fqn() + " (dt, merchant_id, category, order_cnt, buyer_cnt, "
                + "gmv, refund_amount, net_revenue, updated_at) VALUES "
                + "(DATE '" + DAY + "', 'M1', '3C', 1, 1, CAST(10.00 AS DECIMAL(18,2)), "
                + " CAST(0.00 AS DECIMAL(18,2)), CAST(10.00 AS DECIMAL(18,2)), current_timestamp()), "
                + "(DATE '" + NEXT_DAY + "', 'M2', 'HOME', 2, 2, CAST(20.00 AS DECIMAL(18,2)), "
                + " CAST(0.00 AS DECIMAL(18,2)), CAST(20.00 AS DECIMAL(18,2)), current_timestamp())");
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    private String overwriteHead() {
        return "INSERT OVERWRITE " + gold.fqn() + " PARTITION (dt = DATE '" + DAY + "') "
                + "(merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue, updated_at) ";
    }

    @Test
    void staticOverwriteReplacesOnlyTargetPartition() {
        // 用与原来完全不同的 (商户, 品类) 组验证「整体替换」，而不是追加
        spark.sql(overwriteHead() + "SELECT 'M9', 'SENTINEL', CAST(9 AS BIGINT), CAST(9 AS BIGINT), "
                + "CAST(99.00 AS DECIMAL(18,2)), CAST(0.00 AS DECIMAL(18,2)), "
                + "CAST(99.00 AS DECIMAL(18,2)), current_timestamp()");

        Row day = spark.sql("SELECT category, order_cnt FROM " + gold.fqn()
                + " WHERE dt = DATE '" + DAY + "'").head();
        assertEquals("SENTINEL", day.getString(0));
        assertEquals(9L, day.getLong(1));

        Row nextDay = spark.sql("SELECT category, order_cnt FROM " + gold.fqn()
                + " WHERE dt = DATE '" + NEXT_DAY + "'").head();
        assertEquals("HOME", nextDay.getString(0), "静态覆盖不能动其他分区");
        assertEquals(2L, nextDay.getLong(1));
    }

    @Test
    void emptyStaticOverwriteKeepsPartitionSoDeleteIsStillNeeded() {
        spark.sql(overwriteHead() + "SELECT merchant_id, category, order_cnt, buyer_cnt, gmv, "
                + "refund_amount, net_revenue, current_timestamp() FROM " + gold.fqn()
                + " WHERE dt = DATE '" + DAY + "' AND 1 = 0");

        assertEquals(1L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + DAY + "'").head().getLong(0),
                "空结果静态覆盖不会删除分区；空日必须显式 DELETE");
        assertEquals(1L, spark.sql("SELECT count(*) FROM " + gold.fqn()
                + " WHERE dt = DATE '" + NEXT_DAY + "'").head().getLong(0));
    }
}
