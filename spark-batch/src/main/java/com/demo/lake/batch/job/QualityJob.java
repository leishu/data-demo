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
import com.demo.lake.common.quality.QualityScope;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 数据质量检查：跑 common 登记的检查项（见 {@link QualityChecks#ALL}），结果写 {@code ops.dq_results}。
 *
 * <p>每个检查 SQL 都返回 {@code observed / threshold / detail}，observed 越大越差，
 * {@code observed > threshold} 即失败。ERROR 项失败会让作业抛异常（BatchApp 落 FAILED 终态），
 * WARN 项只记录不阻断。</p>
 *
 * <p>两种模式：</p>
 * <ul>
 *   <li><b>日常</b>（不带 {@code --logical-date}）：给 {@code --days} 窗口内<b>有数据（bronze ∪ silver）的日子</b>
 *       各写一组逐日检查（{@code logical_date=D}），历史日不再空白；没有数据的日子跳过，
 *       不写 observed=0 的假 PASS。{@link QualityScope#FULL_TABLE} 项（相邻天比值）无法按单日拆，
 *       只跑一次全表口径（{@code logical_date=NULL}）。</li>
 *   <li><b>回填</b>（带 {@code --logical-date}）：只检查该逻辑日，逐日项都写 {@code logical_date=D}；
 *       {@code FULL_TABLE} 项记一条跳过证据。</li>
 * </ul>
 *
 * <p>演示开关：{@code --inject-faults} 往 silver 注入重复订单号与负金额；
 * {@code --inject-missing-rows <n>} 删掉 silver 最近一个逻辑日（UTC 昨天，按 {@code event_time} 选天）的 n 行，
 * 让跨层对账能稳定产出失败证据。两者都只作用于 UTC 昨天，与 {@code --logical-date} 不是昨天时直接拒绝；
 * 只在 CLI 显式开启时生效，治理页按 run_id 就能查到。</p>
 */
public class QualityJob implements LakeJob {

    /** 日常逐日覆盖的默认窗口天数，与 {@code --days} 语义一致（最近 N 个 UTC 自然日） */
    static final int DEFAULT_WINDOW_DAYS = 7;
    /** 结果行各列下标，与 {@link #write} 的 schema 顺序一致；用于落库后反算失败数 */
    private static final int COL_SEVERITY = 3;
    private static final int COL_OBSERVED = 4;
    private static final int COL_THRESHOLD = 5;
    /** 昨天的 23:30:00（UTC）：注入行的 event_time 必须和 dt 落在同一个逻辑日 */
    private static final String YESTERDAY_LATE =
            "to_timestamp(concat(CAST(date_sub(current_date(),1) AS STRING), ' 23:30:00'))";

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
        long startedMs = System.currentTimeMillis();
        boolean injectFaults = args.flag("inject-faults");
        int missingRows = args.getInt("inject-missing-rows", 0);
        if (missingRows < 0) {
            throw new IllegalArgumentException("--inject-missing-rows 不能为负: " + missingRows);
        }
        if (injectFaults || missingRows > 0) {
            // 注入开关固定作用于 UTC 昨天：否则回填模式下「注入了但检查的不是那天」
            LocalDate injectionDay = LocalDate.now(ZoneOffset.UTC).minusDays(1);
            if (range != null && !range.start().equals(injectionDay)) {
                throw new IllegalArgumentException("注入开关只作用于 UTC 昨天 " + injectionDay
                        + "，不能和 --logical-date " + range.start() + " 一起用");
            }
            System.out.printf("[quality] 注入开关生效：作用于逻辑日 %s（UTC 昨天）%n", injectionDay);
            if (injectFaults) {
                injectFaults(spark, platformConfig);
            }
            if (missingRows > 0) {
                injectMissingRows(spark, platformConfig, missingRows);
            }
        }
        if (range != null) {
            assertDayHasData(spark, platformConfig, range, allowEmptyDay);
        }

        List<QualityCheck> checks = applyThresholds(QualityChecks.ALL, parseThresholds(args.get("dq-thresholds")));
        List<Row> rows = new ArrayList<>();
        if (range != null) {
            runChecks(spark, platformConfig, runId, checks, range, rows);
        } else {
            runDailyChecks(spark, platformConfig, args, runId, checks, rows);
        }

        write(spark, results, rows);
        int failedErrors = countFailures(rows, QualitySeverity.ERROR);
        int failedWarns = countFailures(rows, QualitySeverity.WARN);
        System.out.printf("[quality] 结果已写入 %s（run_id=%s，%d 行，ERROR 失败 %d 项，WARN 失败 %d 项，耗时 %d ms）%n",
                results.fqn(), runId, rows.size(), failedErrors, failedWarns,
                System.currentTimeMillis() - startedMs);
        if (failedErrors > 0) {
            throw new BlockingJobException("数据质量检查失败: " + failedErrors + " 项 ERROR，详见 "
                    + results.fqn() + " run_id=" + runId);
        }
    }

    /**
     * 日常模式：逐日覆盖窗口内有数据（bronze ∪ silver）的日子，外加一次全表口径的行数波动。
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
            List<QualityCheck> checks,
            List<Row> rows) {
        int days = args.getInt("days", DEFAULT_WINDOW_DAYS);
        if (days <= 0) {
            throw new IllegalArgumentException("--days 必须为正整数: " + days);
        }
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate first = today.minusDays(days - 1L);
        // 全表口径项（FULL_TABLE）只能跑一次，logical_date 写 NULL（页面不把它并入任何一天）
        List<QualityCheck> fullTableChecks = checks.stream()
                .filter(check -> check.scope() == QualityScope.FULL_TABLE)
                .toList();
        runChecks(spark, platformConfig, runId, fullTableChecks, null, rows);

        List<QualityCheck> dailyChecks = checks.stream()
                .filter(check -> check.scope() == QualityScope.DAY)
                .toList();
        List<LocalDate> daysWithData = daysWithOrdersData(spark, platformConfig, first, today);
        System.out.printf("[quality] 日常窗口 %s ~ %s（%d 天），有数据（bronze ∪ silver） %d 天%n",
                first, today, days, daysWithData.size());
        for (LocalDate day : daysWithData) {
            runChecks(spark, platformConfig, runId, dailyChecks, LogicalDateRange.ofDay(day), rows);
        }
    }

    /**
     * 解析服务端下发的阈值覆盖参数：{@code --dq-thresholds check=value,check2=value2}。
     * 空值返回空表；未知检查项 / 非法数值直接拒绝（宁可不跑，不能默默用错阈值）。
     */
    static Map<String, Double> parseThresholds(String raw) {
        Map<String, Double> overrides = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return overrides;
        }
        for (String part : raw.split(",")) {
            String item = part.trim();
            if (item.isEmpty()) {
                continue;
            }
            int split = item.indexOf('=');
            if (split <= 0 || split == item.length() - 1) {
                throw new IllegalArgumentException("非法阈值参数项（应为 check=value）: " + item);
            }
            String name = item.substring(0, split).trim();
            if (QualityChecks.get(name) == null) {
                throw new IllegalArgumentException("未知质量检查项: " + name);
            }
            double threshold;
            try {
                threshold = Double.parseDouble(item.substring(split + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("阈值不是数字: " + item, e);
            }
            if (Double.isNaN(threshold) || Double.isInfinite(threshold) || threshold < 0) {
                throw new IllegalArgumentException("阈值必须是非负有限数: " + item);
            }
            overrides.put(name, threshold);
        }
        return overrides;
    }

    /** 把覆盖阈值套回注册表检查项（生成新的 record，不改注册表常量）。 */
    static List<QualityCheck> applyThresholds(
            List<QualityCheck> checks,
            Map<String, Double> overrides) {
        if (overrides == null || overrides.isEmpty()) {
            return checks;
        }
        List<QualityCheck> effective = new ArrayList<>(checks.size());
        for (QualityCheck check : checks) {
            Double override = overrides.get(check.name());
            effective.add(override == null ? check : new QualityCheck(
                    check.name(), check.label(), check.severity(), check.scope(), check.source(),
                    check.resource(), check.table(), override, check.lookbackDays()));
        }
        return effective;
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
            // 全表口径在单日回填下没有意义；回填模式记一条 observed=0 的跳过证据，不改基线
            Row observed = range != null && check.scope() == QualityScope.FULL_TABLE
                    ? RowFactory.create(0.0, check.threshold(), "回填模式跳过：全表口径在单日回填下不适用")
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
     * 窗口内哪些业务日有数据：{@code bronze ∪ silver} 按 {@code event_time} 取日期的并集。
     *
     * <p>不能用 {@code silver.dt}——手工注入/历史脏行可能 dt 与 event_time 不在同一天。
     * <b>也不能只看 silver</b>：某天 transform 完全没产出时该日不在循环里，
     * 「bronze 有、silver 整天为空」在逐日模式里永远不会被 {@code silver_bronze_reconcile} 检查到
     * （空侧哨兵只有在检查真的跑了才会报 ERROR）。</p>
     */
    private static List<LocalDate> daysWithOrdersData(
            SparkSession spark,
            PlatformConfig platformConfig,
            LocalDate first,
            LocalDate last) {
        TableRef silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS);
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        String windowFilter = "event_time >= TIMESTAMP '" + first + " 00:00:00' AND event_time < TIMESTAMP '"
                + last.plusDays(1) + " 00:00:00'";
        return spark.table(silver.fqn())
                .filter(windowFilter)
                .select(functions.to_date(functions.col("event_time")).alias("day"))
                .union(spark.table(bronze.fqn())
                        .filter(windowFilter)
                        .select(functions.to_date(functions.col("event_time")).alias("day")))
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
     * 范围模式的空日守卫：全 0 行会让 12 项检查假绿。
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
     * {@code dt} 与 {@code event_time} 都落在昨天：否则跨层对账（按 dt / event_time 选日）
     * 会因为两侧口径不一致平白产生差额，掩盖真正要演示的检查项。
     */
    private void injectFaults(SparkSession spark, PlatformConfig platformConfig) {
        String silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn();
        String columns = "(order_id, user_id, merchant_id, category, amount, currency, status, "
                + "is_refund, dt, event_time, updated_at)";
        String badRows = "('DQ-DUP','U1','M1','3C', CAST(10.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), " + YESTERDAY_LATE + ", current_timestamp()), "
                + "('DQ-DUP','U1','M1','3C', CAST(10.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), " + YESTERDAY_LATE + ", current_timestamp()), "
                + "('DQ-NEG','U2','M1','3C', CAST(-50.00 AS DECIMAL(12,2)), 'CNY','PAID',false, "
                + "date_sub(current_date(),1), " + YESTERDAY_LATE + ", current_timestamp())";
        spark.sql("INSERT INTO " + silver + " " + columns + " VALUES " + badRows);
        System.out.println("[quality] 已注入演示脏数据：重复单 DQ-DUP ×2、负金额单 DQ-NEG");
    }

    /**
     * 演示用的「少数据」：删掉 silver 最近一个逻辑日（按 {@code event_time} 选天，不按 {@code dt}）的 n 行。
     *
     * <p>按 {@code dt} 删可能删到不在日常检查窗口里的那一天（注入行的 dt 与 event_time 本来就可能不同天），
     * 验收时会「注入了但没变红」。先查主键再按字面量删，避免 Iceberg 不支持自引用子查询的 DELETE。</p>
     */
    private void injectMissingRows(
            SparkSession spark,
            PlatformConfig platformConfig,
            int missingRows) {
        LocalDate day = LocalDate.now(ZoneOffset.UTC).minusDays(1);
        String filter = LogicalDateRange.ofDay(day).eventTimeFilter("event_time");
        String silver = TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn();
        // DISTINCT：silver 存在重复 order_id（例如先跑过 --inject-faults）时，同一个键不能占多个名额
        List<String> orderIds = spark.sql("SELECT DISTINCT order_id FROM " + silver
                        + " WHERE " + filter + " ORDER BY order_id LIMIT " + missingRows)
                .collectAsList().stream()
                .map(row -> "'" + String.valueOf(row.getString(0)).replace("'", "''") + "'")
                .toList();
        if (orderIds.isEmpty()) {
            System.out.printf("[quality] 没有可删除的 silver 行（按 event_time 选日: %s）%n", day);
            return;
        }
        // 删除同时带时间范围：只删这个逻辑日的行，不能把其他日子的同订单行一起删掉
        spark.sql("DELETE FROM " + silver + " WHERE " + filter
                + " AND order_id IN (" + String.join(", ", orderIds) + ")");
        System.out.printf("[quality] 已注入缺失行：删除 silver 中 %s 的 %d 行%n", day, orderIds.size());
    }

}
