package com.demo.lake.batch.job;

import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.catalog.TransformSql;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.SparkSession;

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

        long silverBefore = spark.table(silver.fqn()).count();
        System.out.println("[transform] MERGE bronze -> silver（去重 + upsert）");
        String mergeSql = range == null
                ? TransformSql.mergeBronzeIntoSilver(platformConfig, days)
                : TransformSql.mergeBronzeIntoSilver(platformConfig, range);
        spark.sql(mergeSql);

        long silverAfter = spark.table(silver.fqn()).count();
        if (range == null) {
            System.out.printf("[transform] silver: %d -> %d 行（新增 %d）%n",
                    silverBefore, silverAfter, silverAfter - silverBefore);
        } else {
            System.out.printf("[transform] silver 逻辑日=%s: %d -> %d 行%n",
                    range.start(), silverBefore, silverAfter);
        }

        System.out.println("[transform] INSERT OVERWRITE silver -> gold（按天/商户/品类聚合）");
        if (range == null) {
            spark.sql(TransformSql.rebuildGold(platformConfig));
        } else {
            // 与 gold 的过滤条件逐字对齐：只有 CANCELLED 或 event_time 越界时也必须走空日分支，
            // 否则动态覆盖产出 0 行、旧分区残留。
            String scopedFilter = "dt = " + range.startDateLiteral() + " AND "
                    + range.eventTimeFilter("event_time") + " AND status <> 'CANCELLED'";
            long dayRows = spark.table(silver.fqn()).filter(scopedFilter).count();
            if (dayRows == 0) {
                spark.sql(TransformSql.deleteGoldDay(platformConfig, range));
                System.out.printf("[transform] gold 逻辑日=%s 无有效行，删除该分区%n", range.start());
            } else {
                spark.sql(TransformSql.rebuildGold(platformConfig, range));
            }
        }

        System.out.println("[transform] gold 明细 Top 10（按 GMV）：");
        spark.sql(String.format(GOLD_TOP_SQL, gold.fqn())).show(false);

        System.out.println("[transform] gold 每日大盘：");
        spark.sql(String.format(GOLD_DAILY_SQL, gold.fqn())).show(false);
    }
}
