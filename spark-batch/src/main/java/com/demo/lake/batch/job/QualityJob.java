package com.demo.lake.batch.job;

import com.demo.lake.batch.LakeJob;
import com.demo.lake.batch.SparkSnapshots;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.common.quality.QualitySeverity;
import com.demo.lake.common.quality.QualitySql;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Date;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * 数据质量检查：跑 common 登记的七个检查项，结果写 {@code ops.dq_results}。
 *
 * <p>每个检查 SQL 都返回 {@code observed / threshold / detail}，observed 越大越差，
 * {@code observed > threshold} 即失败。ERROR 项失败会让作业抛异常（BatchApp 落 FAILED 终态），
 * WARN 项只记录不阻断。</p>
 *
 * <p>两种模式：</p>
 * <ul>
 *   <li><b>日常</b>（不带 {@code --logical-date}）：给 {@code --days} 窗口内<b>每个有 silver 数据的日子</b>
 *       各写一组逐日检查（{@code logical_date=D}），历史日不再空白；没有数据的日子跳过，
 *       不写 observed=0 的假 PASS。{@code gold_row_count} 是相邻天比值，无法按单日拆，
 *       只跑一次全表口径（{@code logical_date=NULL}）。</li>
 *   <li><b>回填</b>（带 {@code --logical-date}）：只检查该逻辑日，七项检查都写 {@code logical_date=D}；
 *       {@code gold_row_count} 记一条跳过证据。</li>
 * </ul>
 *
 * <p>{@code --inject-faults} 是演示开关：往 silver 注入重复订单号与负金额，
 * 让检查能稳定产出失败证据（治理页按 run_id 就能查到）。</p>
 */
public class QualityJob implements LakeJob {

    /** 日常逐日覆盖的默认窗口天数，与 {@code --days} 语义一致（最近 N 个 UTC 自然日） */
    static final int DEFAULT_WINDOW_DAYS = 7;
    /** 结果行各列下标，与 {@link #write} 的 schema 顺序一致；用于落库后反算失败数 */
    private static final int COL_SEVERITY = 3;
    private static final int COL_OBSERVED = 4;
    private static final int COL_THRESHOLD = 5;

    @Override
    public String name() {
        return LakeJobs.QUALITY;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        TableRef results = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DQ_RESULTS);
        if (!spark.catalog().tableExists(results.fqn())) {
            throw new IllegalStateException("质量结果表不存在，先跑一次 init: " + results.fqn());
        }
        LogicalDateRange range = null;
        if (args.has("logical-date")) {
            range = LogicalDateRange.parse(args.get("logical-date"));
        }
        boolean allowEmptyDay = args.flag("allow-empty-day");
        String runId = RunIds.resolve(args);
        if (args.flag("inject-faults")) {
            injectFaults(spark, platformConfig);
        }
        if (range != null) {
            assertDayHasData(spark, platformConfig, range, allowEmptyDay);
        }

        List<Row> rows = new ArrayList<>();
        if (range != null) {
            runChecks(spark, platformConfig, runId, QualityChecks.ALL, range, rows);
        } else {
            runDailyChecks(spark, platformConfig, args, runId, rows);
        }

        write(spark, results, rows);
        int failedErrors = countFailures(rows, QualitySeverity.ERROR);
        int failedWarns = countFailures(rows, QualitySeverity.WARN);
        System.out.printf("[quality] 结果已写入 %s（run_id=%s，%d 行，ERROR 失败 %d 项，WARN 失败 %d 项）%n",
                results.fqn(), runId, rows.size(), failedErrors, failedWarns);
        if (failedErrors > 0) {
            throw new BlockingJobException("数据质量检查失败: " + failedErrors + " 项 ERROR，详见 "
                    + results.fqn() + " run_id=" + runId);
        }
    }

    /**
     * 日常模式：逐日覆盖窗口内有 silver 数据的日子，外加一次全表口径的行数波动。
     *
     * <p>只检查有数据的日子，是为了避免把「没数据」写成「检查通过」——那会让页面显示
     * 一个从未真正检查过的 PASS。全窗口都没数据时仍有 {@code gold_row_count} 一行，
     * 足以说明作业跑过，不额外阻断（数据到没到由 readiness 闸门负责）。</p>
     */
    private void runDailyChecks(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args,
            String runId,
            List<Row> rows) {
        int days = args.getInt("days", DEFAULT_WINDOW_DAYS);
        if (days <= 0) {
            throw new IllegalArgumentException("--days 必须为正整数: " + days);
        }
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate first = today.minusDays(days - 1L);
        // 相邻天比值是全表口径，只能跑一次，logical_date 写 NULL（页面不把它并入任何一天）
        runChecks(spark, platformConfig, runId, List.of(QualityChecks.GOLD_ROW_COUNT), null, rows);

        List<QualityCheck> dailyChecks = QualityChecks.ALL.stream()
                .filter(check -> !QualityChecks.GOLD_ROW_COUNT.equals(check))
                .toList();
        List<LocalDate> daysWithData = daysWithSilverData(spark, platformConfig, first, today);
        System.out.printf("[quality] 日常窗口 %s ~ %s（%d 天），有 silver 数据 %d 天%n",
                first, today, days, daysWithData.size());
        for (LocalDate day : daysWithData) {
            runChecks(spark, platformConfig, runId, dailyChecks, LogicalDateRange.ofDay(day), rows);
        }
    }

    /**
     * 按给定范围跑一组检查并追加结果行。{@code range=null} 表示全表口径（{@code logical_date=NULL}）。
     */
    private void runChecks(
            SparkSession spark,
            PlatformConfig platformConfig,
            String runId,
            List<QualityCheck> checks,
            LogicalDateRange range,
            List<Row> rows) {
        String scope = range == null ? "全表" : range.start().toString();
        for (QualityCheck check : checks) {
            // 相邻天比值在单日回填下没有意义；回填模式记一条 observed=0 的跳过证据，不改基线
            Row observed = range != null && QualityChecks.GOLD_ROW_COUNT.equals(check)
                    ? RowFactory.create(0.0, 2.0, "回填模式跳过：相邻天比值不适用")
                    : spark.sql(QualitySql.render(check, platformConfig, range)).head();
            // Spark 把 0.0 / 1.0 这类字面量解析成 DECIMAL，按 Number 读兼容 DOUBLE / DECIMAL
            double value = ((Number) observed.get(0)).doubleValue();
            double threshold = ((Number) observed.get(1)).doubleValue();
            String detail = observed.get(2) == null ? "" : String.valueOf(observed.get(2));
            boolean failed = value > threshold;
            rows.add(RowFactory.create(runId, snapshotId(spark, platformConfig, check), check.name(),
                    check.severity().name(), value, threshold, detail, System.currentTimeMillis(),
                    range == null ? null : Date.valueOf(range.start())));
            System.out.printf("[quality] %-10s %-20s %-6s observed=%.4f threshold=%.4f -> %s (%s)%n",
                    scope, check.name(), check.severity(), value, threshold,
                    failed ? "FAIL" : "PASS", detail.isEmpty() ? "-" : detail);
        }
    }

    /**
     * 窗口内哪些业务日有 silver 数据。按 {@code event_time} 取日期，与 silver 检查的范围键一致；
     * 不能用 {@code silver.dt}——手工注入/历史脏行可能 dt 与 event_time 不在同一天。
     */
    private static List<LocalDate> daysWithSilverData(
            SparkSession spark,
            PlatformConfig platformConfig,
            LocalDate first,
            LocalDate last) {
        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        String windowFilter = "event_time >= TIMESTAMP '" + first + " 00:00:00' AND event_time < TIMESTAMP '"
                + last.plusDays(1) + " 00:00:00'";
        return spark.table(silver.fqn())
                .filter(windowFilter)
                .select(functions.to_date(functions.col("event_time")).alias("day"))
                .distinct()
                .orderBy("day")
                .collectAsList()
                .stream()
                .map(row -> row.getDate(0).toLocalDate())
                .toList();
    }

    /** 落库行反算失败数：与页面判定口径一致（observed > threshold），避免维护两套计数 */
    private static int countFailures(
            List<Row> rows,
            QualitySeverity severity) {
        int failed = 0;
        for (Row row : rows) {
            double observed = row.getDouble(COL_OBSERVED);
            double threshold = row.getDouble(COL_THRESHOLD);
            if (observed > threshold && severity.name().equals(row.getString(COL_SEVERITY))) {
                failed++;
            }
        }
        return failed;
    }

    /**
     * 范围模式的空日守卫：全 0 行会让七项检查假绿。
     * silver 有有效行而 gold 分区为空则说明 transform 没跑或失败，同样阻断。
     */
    private void assertDayHasData(
            SparkSession spark,
            PlatformConfig platformConfig,
            LogicalDateRange range,
            boolean allowEmptyDay) {
        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        TableRef gold = TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE);
        // 与 silver 检查（QualitySql）用同一个范围：event_time 半开区间。
        // 不能用 dt=D——injectFaults 那种 dt=D-1 但 event_time 落在 D 的行会让守卫误报「无数据」。
        String scopedFilter = range.eventTimeFilter("event_time");
        long silverRows = spark.table(silver.fqn()).filter(scopedFilter).count();
        if (silverRows == 0) {
            if (allowEmptyDay) {
                System.out.printf("[quality] 逻辑日=%s 无数据，--allow-empty-day 已放行%n", range.start());
                return;
            }
            throw new BlockingJobException("逻辑日 " + range.start()
                    + " 无数据（silver 在 event_time 范围内 0 行）");
        }
        long effectiveRows = spark.table(silver.fqn())
                .filter(scopedFilter + " AND status <> 'CANCELLED'").count();
        long goldRows = spark.table(gold.fqn()).filter("dt = " + range.startDateLiteral()).count();
        if (effectiveRows > 0 && goldRows == 0) {
            throw new BlockingJobException("逻辑日 " + range.start()
                    + " 的 gold 分区为空：transform 未跑或失败");
        }
    }

    /** 快照 ID 取被检查来源表的最近一次提交，让结果能定位到具体数据版本 */
    private static String snapshotId(
            SparkSession spark,
            PlatformConfig platformConfig,
            QualityCheck check) {
        String sourceTable = switch (check.source()) {
            case "bronze" -> TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn();
            case "silver" -> TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn();
            case "gold" -> TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn();
            default -> throw new IllegalStateException("未知质量检查来源: " + check.source());
        };
        try {
            return SparkSnapshots.latestId(spark, sourceTable);
        } catch (RuntimeException e) {
            // 证据 informational：快照读不到不该让质量检查本身失败
            return null;
        }
    }

    private void write(
            SparkSession spark,
            TableRef results,
            List<Row> rows) {
        StructType schema = new StructType()
                .add("run_id", DataTypes.StringType, false)
                .add("snapshot_id", DataTypes.StringType, true)
                .add("check", DataTypes.StringType, false)
                .add("severity", DataTypes.StringType, false)
                .add("observed", DataTypes.DoubleType, false)
                .add("threshold", DataTypes.DoubleType, false)
                .add("detail", DataTypes.StringType, true)
                .add("checked_ms", DataTypes.LongType, false)
                .add("logical_date", DataTypes.DateType, true);
        try {
            spark.createDataFrame(rows, schema).writeTo(results.fqn()).append();
        } catch (Exception e) {
            // writeTo 声明了 checked 的 NoSuchTableException：结果写不进去就必须让作业失败，
            // 否则页面会拿不到任何证据，还以为检查全过了。
            throw new IllegalStateException("写入质量检查结果失败: " + results.fqn(), e);
        }
    }

    /**
     * 演示用的脏数据：两条同 order_id 的重复单 + 一条负金额单。
     * 显式列列表，gold/silver 之后加列也不会因为列数不匹配而挂。
     */
    private void injectFaults(SparkSession spark, PlatformConfig platformConfig) {
        String silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn();
        String columns = "(order_id, user_id, merchant_id, category, amount, currency, status, "
                + "is_refund, dt, event_time, updated_at)";
        String badRows = "('DQ-DUP','U1','M1','3C', CAST(10.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), current_timestamp(), current_timestamp()), "
                + "('DQ-DUP','U1','M1','3C', CAST(10.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), current_timestamp(), current_timestamp()), "
                + "('DQ-NEG','U2','M1','3C', CAST(-50.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), current_timestamp(), current_timestamp())";
        spark.sql("INSERT INTO " + silver + " " + columns + " VALUES " + badRows);
        System.out.println("[quality] 已注入演示脏数据：重复单 DQ-DUP ×2、负金额单 DQ-NEG");
    }
}
