package com.demo.lake.batch.job;

import com.demo.lake.batch.LakeJob;
import com.demo.lake.batch.LayerWriteRecordWriter;
import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.SparkSession;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;

/**
 * 批处理主链路：
 * bronze(ODS) --MERGE--> silver(DWD) --INSERT OVERWRITE--> gold(ADS)
 *
 * 用 MERGE 而不是全量覆盖，是为了把"迟到数据 / 重复数据"的修正代价限制在变化的行上。
 */
public class TransformJob implements LakeJob {

    private static final String GOLD_TOP_SQL =
            "SELECT dt, merchant_id, category, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue "
            + "FROM %s ORDER BY gmv DESC LIMIT 10";
    private static final String GOLD_DAILY_SQL =
            "SELECT dt, SUM(order_cnt) AS orders, SUM(buyer_cnt) AS buyer_cnt_sum, "
            + "CAST(SUM(gmv) AS DECIMAL(18,2)) AS gmv, CAST(SUM(net_revenue) AS DECIMAL(18,2)) AS net_revenue "
            + "FROM %s GROUP BY dt ORDER BY dt";

    @Override
    public String name() {
        return LakeJobs.TRANSFORM;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        int days = args.getInt("days", 7);
        if (days <= 0) {
            throw new IllegalArgumentException("--days 必须为正整数: " + days);
        }
        LogicalDateRange range = null;
        if (args.has("logical-date")) {
            if (args.has("days")) {
                throw new IllegalArgumentException("--logical-date 与显式 --days 互斥，不能同时指定");
            }
            range = LogicalDateRange.parse(args.get("logical-date"));
            System.out.printf("[transform] 逻辑日模式 D=%s，范围 [%s, %s)%n",
                    range.start(), range.start(), range.endExclusive());
        }

        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);

        // 写入账本的窗口：日常是「最近 days 个 UTC 自然日（含今天）」，回填就是那一个逻辑日。
        // 窗口必须与 TransformSql 的过滤条件逐日对齐，否则窗口边缘的日子真写了却不记账。
        // 回填也记账：它确实是一次写入，会带 run_id；目标日若在写入前已有数据则 first_done=false，
        // 不会把历史重算伪造成「今天首次完成」。
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate windowStart = range == null ? today.minusDays(days - 1L) : range.start();
        LocalDate windowTo = range == null ? today : range.start();
        String runId = args.get(RunIds.ARG);

        // 记账判据是「updated_at >= 本轮开始时刻」：必须在本轮写之前取，不能取 after。
        Instant silverSince = Instant.now();
        long silverBefore = spark.table(silver.fqn()).count();
        java.util.Set<LocalDate> existingSilverDays = existingDays(spark, silver, windowStart, windowTo);
        System.out.println("[transform] MERGE bronze -> silver（去重 + upsert）");
        String mergeSql = range == null
                ? TransformSql.mergeBronzeIntoSilver(platformConfig, days)
                : TransformSql.mergeBronzeIntoSilver(platformConfig, range);
        spark.sql(mergeSql);
        LayerWriteRecordWriter.record(spark, platformConfig, runId, LayerWriteRecordWriter.LAYER_DWD,
                silver, windowStart, windowTo, silverSince, existingSilverDays);

        long silverAfter = spark.table(silver.fqn()).count();
        if (range == null) {
            System.out.printf("[transform] silver: %d -> %d 行（新增 %d）%n",
                    silverBefore, silverAfter, silverAfter - silverBefore);
        } else {
            System.out.printf("[transform] silver 逻辑日=%s: %d -> %d 行%n",
                    range.start(), silverBefore, silverAfter);
        }

        System.out.println("[transform] INSERT OVERWRITE silver -> gold（按天/商户/品类聚合，"
                + (range == null ? "最近 " + days + " 天" : "逻辑日 " + range.start()) + "）");
        Instant goldSince = Instant.now();
        java.util.Set<LocalDate> existingGoldDays = existingDays(spark, gold, windowStart, windowTo);
        if (range == null) {
            spark.sql(TransformSql.rebuildGold(platformConfig, days));
        } else {
            // 与 TransformSql.rebuildGold(range) 的过滤条件逐字对齐：只有 CANCELLED 或 event_time
            // 越界时也必须走空日分支，否则静态覆盖产出 0 行、旧分区残留。
            String scopedFilter = range.eventTimeFilter("event_time") + " AND status <> 'CANCELLED'";
            long dayRows = spark.table(silver.fqn()).filter(scopedFilter).count();
            if (dayRows == 0) {
                spark.sql(TransformSql.deleteGoldDay(platformConfig, range));
                System.out.printf("[transform] gold 逻辑日=%s 无有效行，删除该分区%n", range.start());
            } else {
                spark.sql(TransformSql.rebuildGold(platformConfig, range));
            }
        }
        LayerWriteRecordWriter.record(spark, platformConfig, runId, LayerWriteRecordWriter.LAYER_ADS,
                gold, windowStart, windowTo, goldSince, existingGoldDays);

        System.out.println("[transform] gold 明细 Top 10（按 GMV）：");
        spark.sql(String.format(GOLD_TOP_SQL, gold.fqn())).show(false);

        System.out.println("[transform] gold 每日大盘：");
        spark.sql(String.format(GOLD_DAILY_SQL, gold.fqn())).show(false);
    }

    /** 本轮写入之前，目标层窗口内已经存在行（或分区）的业务日。 */
    private static java.util.Set<LocalDate> existingDays(
            SparkSession spark,
            TableRef table,
            LocalDate from,
            LocalDate to) {
        java.util.Set<LocalDate> days = new java.util.HashSet<>();
        String sql = String.format("SELECT DISTINCT dt FROM %s WHERE dt BETWEEN DATE '%s' AND DATE '%s'",
                table.fqn(), from, to);
        for (org.apache.spark.sql.Row row : spark.sql(sql).collectAsList()) {
            if (!row.isNullAt(0)) {
                days.add(row.getDate(0).toLocalDate());
            }
        }
        return days;
    }
}
