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
import java.time.temporal.ChronoUnit;
import java.util.Arrays;

/**
 * 批处理主链路：
 * bronze(ODS) --MERGE--> silver(DWD) --INSERT OVERWRITE--> gold(ADS)
 *
 * 用 MERGE 而不是全量覆盖，是为了把"迟到数据 / 重复数据"的修正代价限制在变化的行上。
 */
public class TransformJob implements LakeJob {

    private static final String GOLD_TOP_SQL =
            "SELECT dt, merchant_id, category, channel, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue "
            + "FROM %s ORDER BY gmv DESC LIMIT 10";
    private static final String GOLD_DAILY_SQL =
            "SELECT dt, SUM(order_cnt) AS orders, SUM(buyer_cnt) AS buyer_cnt_sum, "
            + "CAST(SUM(gmv) AS DECIMAL(18,2)) AS gmv, CAST(SUM(net_revenue) AS DECIMAL(18,2)) AS net_revenue "
            + "FROM %s GROUP BY dt ORDER BY dt";

    @Override
    public String name() {
        return LakeJobs.TRANSFORM;
    }

    private static final int DEFAULT_WINDOW_DAYS = 7;

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        int days = args.getInt("days", DEFAULT_WINDOW_DAYS);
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
        requireGoldChannel(spark, gold);

        // 写入账本的窗口：日常是「最近 days 个 UTC 自然日（含今天）」，回填就是那一个逻辑日。
        // 窗口必须与 TransformSql 的过滤条件逐日对齐，否则窗口边缘的日子真写了却不记账。
        // 回填也记账：它确实是一次写入，会带 run_id；目标日若在写入前已有数据则 first_done=false，
        // 不会把历史重算伪造成「今天首次完成」。
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        if (range == null) {
            // 日常窗口必须能接到 ingest 水位线追平带进来的历史日：
            // 自上次成功日常 transform 之后入湖的 bronze 行，其 event_time 可能落在窗口之外，
            // 不把窗口左端拉过去，这些行会永久停在 bronze（静默丢数）。
            // 即使 --days 由 command-template 显式传入，也把它当作“最小窗口”自动外扩，避免修复失效。
            // 只探测早于当前默认窗口起点的日子：窗口内本轮本来就会处理。
            LocalDate defaultWindowStart = today.minusDays(days - 1L);
            LocalDate pendingStart = earliestUnprocessedBronzeDay(spark, platformConfig, silver, defaultWindowStart);
            if (pendingStart != null && pendingStart.isBefore(defaultWindowStart)) {
                days = Math.toIntExact(ChronoUnit.DAYS.between(pendingStart, today) + 1);
                System.out.printf("[transform] 检测到窗口外待处理 bronze 日 %s，窗口扩展到 %d 天%n",
                        pendingStart, days);
            }
        }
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

        System.out.println("[transform] INSERT OVERWRITE silver -> gold（按天/商户/品类/渠道聚合，"
                + (range == null ? "最近 " + days + " 天" : "逻辑日 " + range.start()) + "）");
        Instant goldSince = Instant.now();
        java.util.Set<LocalDate> existingGoldDays = existingDays(spark, gold, windowStart, windowTo);
        if (range == null) {
            spark.sql(TransformSql.rebuildGold(platformConfig, days));
            deleteStaleGoldDays(spark, platformConfig, silver, gold, days, existingGoldDays);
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

    /**
     * gold 表必须先有 channel 列（新环境由 DDL 带上，老环境由 --job init 的 V14 ADD COLUMNS 补上）。
     * transform 不自己补列，只在入口拦住并给出升级顺序提示，避免直接抛 MISSING_COLUMN 让人摸不着头脑。
     */
    private static void requireGoldChannel(
            SparkSession spark,
            TableRef gold) {
        if (!spark.catalog().tableExists(gold.fqn())) {
            throw new IllegalStateException("gold 表不存在: " + gold.fqn()
                    + "，请先执行 --job init");
        }
        if (!Arrays.asList(spark.table(gold.fqn()).columns()).contains("channel")) {
            throw new IllegalStateException("gold 表 " + gold.fqn()
                    + " 缺少 channel 列：存量仓库请先执行 --job init（V14 ADD COLUMNS）再运行 transform");
        }
    }

    /**
     * 日常窗口里变空（silver 无有效行或全 CANCELLED）的业务日，动态分区覆盖不会删旧分区，
     * 必须对写入前已存在的 gold 日显式 DELETE，否则旧汇总会残留。
     */
    private static void deleteStaleGoldDays(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef silver,
            TableRef gold,
            int days,
            java.util.Set<LocalDate> existingGoldDays) {
        if (existingGoldDays.isEmpty()) {
            return;
        }
        java.util.Set<LocalDate> validDays = validGoldDays(spark, silver, days);
        for (LocalDate day : existingGoldDays) {
            if (validDays.contains(day)) {
                continue;
            }
            spark.sql(TransformSql.deleteGoldDay(platformConfig, LogicalDateRange.ofDay(day)));
            System.out.printf("[transform] gold 逻辑日=%s 无有效行，删除该分区%n", day);
        }
    }

    /** 与 {@link TransformSql#rebuildGold(PlatformConfig, int)} 的过滤条件逐字对齐。 */
    private static java.util.Set<LocalDate> validGoldDays(
            SparkSession spark,
            TableRef silver,
            int days) {
        java.util.Set<LocalDate> daysWithRows = new java.util.HashSet<>();
        String sql = String.format(
                "SELECT DISTINCT dt FROM %s WHERE event_time >= CURRENT_DATE() - INTERVAL %d DAYS "
                        + "AND event_time < CURRENT_DATE() + INTERVAL 1 DAY AND status <> 'CANCELLED'",
                silver.fqn(), days - 1);
        for (org.apache.spark.sql.Row row : spark.sql(sql).collectAsList()) {
            if (!row.isNullAt(0)) {
                daysWithRows.add(row.getDate(0).toLocalDate());
            }
        }
        return daysWithRows;
    }

    /**
     * 窗口外（早于 {@code windowStart}）待处理的最早 bronze 业务日：
     * <ol>
     *   <li>自上次成功日常 transform 之后入湖（按 epoch 毫秒严格比较，不依赖会话时区）、
     *       且此后没有被成功回填 transform 覆盖过的 bronze 行；</li>
     *   <li>bronze 中有、silver 中缺失且确实存在「全局最新事件」落在该日的 bronze 日——
     *       用于补齐修复上线前已经积压、{@code ingest_time} 早于上次成功时刻的窗口外旧数据。</li>
     * </ol>
     * <p>只探测窗口之外的日子：窗口内本轮本来就会 MERGE/重算，不必为它们把窗口左端拉长。</p>
     * <p>读运行表失败时区分于「没有历史记录」：不再退化成全量 bronze 最早日，避免一次读失败引发全量重算；
     * 有历史记录却缺 {@code finished_ms} 的老库脏行同样跳过该信号，交给 silver 缺失探测兜底。</p>
     */
    private static LocalDate earliestUnprocessedBronzeDay(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef silver,
            LocalDate windowStart) {
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return null;
        }
        LocalDate byIngest = earliestBronzeDayIngestedAfterBaseline(spark, platformConfig, bronze, windowStart);
        LocalDate byMissingSilver = earliestBronzeDayMissingFromSilver(spark, bronze, silver, windowStart);
        if (byIngest == null) {
            return byMissingSilver;
        }
        if (byMissingSilver == null) {
            return byIngest;
        }
        return byMissingSilver.isBefore(byIngest) ? byMissingSilver : byIngest;
    }

    /**
     * 按入湖时间找窗口外待处理日；已被成功回填覆盖的日子要排除，否则「先 ingest --backfill、
     * 再 transform --backfill」之后的下一次日常 transform 会把窗口从那个旧日一路扩到今天，
     * 把历史 gold 的 {@code updated_at} 全部刷成同一时刻（既覆盖回填口径又放大扫描成本）。
     */
    private static LocalDate earliestBronzeDayIngestedAfterBaseline(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef bronze,
            LocalDate windowStart) {
        if (!Arrays.asList(spark.table(bronze.fqn()).columns()).containsAll(Arrays.asList("event_time", "ingest_time"))) {
            return null;
        }
        TransformBaseline baseline = lastDailyTransformBaseline(spark, platformConfig);
        if (!baseline.readable()) {
            return null;
        }
        if (baseline.hasHistory() && baseline.finishedMs() == null) {
            System.out.println("[transform] 上次成功日常 transform 缺少 finished_ms，跳过按入湖时间探测");
            return null;
        }
        TableRef runs = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        String baselineFilter = baseline.finishedMs() == null
                ? ""
                : " AND unix_millis(b.ingest_time) > " + baseline.finishedMs();
        String sql = "SELECT min(CAST(b.event_time AS DATE)) FROM " + bronze.fqn() + " b"
                + " WHERE b.event_time IS NOT NULL"
                + " AND b.event_time < TIMESTAMP '" + windowStart + " 00:00:00'"
                + " AND b.ingest_time IS NOT NULL" + baselineFilter
                + " AND NOT EXISTS (SELECT 1 FROM " + runs.fqn() + " r"
                + " WHERE r.job IN ('transform', 'all') AND r.status = 'SUCCEEDED'"
                + " AND r.finished_ms IS NOT NULL"
                + " AND unix_millis(b.ingest_time) <= r.finished_ms"
                + " AND r.logical_date = CAST(b.event_time AS DATE)"
                + " AND (r.run_kind = 'BACKFILL' OR r.command LIKE '%--logical-date%'))";
        try {
            org.apache.spark.sql.Row row = spark.sql(sql).head();
            return row.isNullAt(0) ? null : row.getDate(0).toLocalDate();
        } catch (RuntimeException e) {
            System.out.println("[transform] 按入湖时间探测窗口外 bronze 日失败，跳过该信号: " + e.getMessage());
            return null;
        }
    }

    /**
     * bronze 有数据但 silver 缺失、且该日确实应有 silver 行的最早业务日（只看窗口之外）。
     *
     * <p>只看「全局最新事件落在该日」（按 event_time 再 ingest_time 取最新）的行，
     * 避免把所有事件都被更晚事件覆盖的空输出日永久当成未处理日，导致窗口无限左扩。</p>
     */
    private static LocalDate earliestBronzeDayMissingFromSilver(
            SparkSession spark,
            TableRef bronze,
            TableRef silver,
            LocalDate windowStart) {
        if (!spark.catalog().tableExists(silver.fqn())) {
            return null;
        }
        try {
            String outerBronze = "(SELECT order_id, event_time, ingest_time,"
                    + " CAST(event_time AS DATE) AS dt FROM " + bronze.fqn()
                    + " WHERE event_time IS NOT NULL"
                    + " AND event_time < TIMESTAMP '" + windowStart + " 00:00:00')";
            String sql = "WITH outer_bronze AS " + outerBronze + ","
                    + " missing AS ("
                    + " SELECT DISTINCT b.dt FROM outer_bronze b"
                    + " WHERE NOT EXISTS (SELECT 1 FROM " + silver.fqn() + " s WHERE s.dt = b.dt)),"
                    + " missing_orders AS ("
                    + " SELECT DISTINCT b.order_id FROM outer_bronze b"
                    + " JOIN missing m ON m.dt = b.dt"
                    + " WHERE b.order_id IS NOT NULL),"
                    + " ranked AS ("
                    + " SELECT CAST(b.event_time AS DATE) AS dt,"
                    + " ROW_NUMBER() OVER (PARTITION BY b.order_id ORDER BY b.event_time DESC, b.ingest_time DESC) AS rn"
                    // 必须用全量 bronze 排行：窗口内若还有该订单更晚的事件，最新事件就不在缺失旧日，
                    // 否则只在窗口外行里排出 rn=1 会永远把窗口左端拉回旧日，造成每天全量重算
                    + " FROM " + bronze.fqn() + " b JOIN missing_orders mo ON mo.order_id = b.order_id"
                    + " WHERE b.event_time IS NOT NULL)"
                    + " SELECT min(dt) FROM ranked WHERE rn = 1 AND dt IN (SELECT dt FROM missing)";
            org.apache.spark.sql.Row row = spark.sql(sql).head();
            return row.isNullAt(0) ? null : row.getDate(0).toLocalDate();
        } catch (RuntimeException e) {
            System.out.println("[transform] 探测 silver 缺失的 bronze 日失败，跳过该信号: " + e.getMessage());
            return null;
        }
    }

    private record TransformBaseline(boolean readable, boolean hasHistory, Long finishedMs) {
    }

    /** 最近一次成功日常 transform 的完成时刻；区分「表/查询不可读」「无历史」与「有历史但缺完成时间」。 */
    private static TransformBaseline lastDailyTransformBaseline(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef runs = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        if (!spark.catalog().tableExists(runs.fqn())) {
            return new TransformBaseline(false, false, null);
        }
        try {
            org.apache.spark.sql.Row row = spark.sql("SELECT max(finished_ms), count(*) FROM " + runs.fqn()
                    + " WHERE job IN ('transform', 'all') AND status = 'SUCCEEDED'"
                    + " AND (run_kind IS NULL OR run_kind = 'DAILY')"
                    + " AND (command IS NULL OR command NOT LIKE '%--logical-date%')").head();
            boolean hasHistory = !row.isNullAt(1) && row.getLong(1) > 0L;
            return new TransformBaseline(true, hasHistory, row.isNullAt(0) ? null : row.getLong(0));
        } catch (RuntimeException e) {
            System.out.println("[transform] 读取上次成功 transform 时刻失败，跳过按入湖时间探测: " + e.getMessage());
            return new TransformBaseline(false, false, null);
        }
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
