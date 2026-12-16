package com.demo.lake.batch.job;

import com.demo.lake.batch.IngestSourceGuard;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;

/**
 * 显式契约夹具生成器（测试替身，不是生产数据）。
 *
 * <p>造数只留在这里：只有显式 {@code --job fixture-source --allow-fixture} 才会运行，
 * 且只写 fixtures/ 下的目录；不进 LakeJobs 的生产白名单，服务层不能触发。
 * IngestJob 永远只读外部落地目录，不再自己造数。</p>
 *
 * <p>沿用原 demo 的确定性规则：order_id 带业务日期、随机种子按日期取；约 3% 重复单 + 10% 迟到。
 * 同一天重跑得到同一份数据，方便验收「同一批重投两次 silver 行数一致」。</p>
 *
 * <p>生成按天幂等：已有 {@code _SUCCESS} 且 {@code _fixture_meta} 里记录的
 * {@code orders-per-day} 与本次一致的分区直接跳过，不再重算；参数变了（或传了
 * {@code --force}）才覆盖重建。完整性口径与 readiness/ingest 一致用 {@code _SUCCESS}，
 * {@code _fixture_meta} 以下划线开头，Spark 读分区时会忽略它。</p>
 */
public class FixtureSourceJob implements LakeJob {

    private static final String BUILD_DAY_SQL =
            "SELECT concat('ORD-', ?, '-', lpad(cast(id AS string), 7, '0')) AS order_id,"
            + " concat('U', lpad(cast(cast(r_user * 5000 AS int) AS string), 5, '0')) AS user_id,"
            + " concat('M', lpad(cast(cast(r_merchant * 20 AS int) AS string), 3, '0')) AS merchant_id,"
            + " element_at(array('3C','FASHION','GROCERY','HOME','BEAUTY'), "
            + "cast(r_category * 5 AS int) + 1) AS category,"
            + " cast(round(10 + r_amount * 990, 2) AS decimal(12,2)) AS amount,"
            + " 'CNY' AS currency,"
            + " CASE WHEN r_status < 0.06 THEN 'REFUNDED' "
            + "WHEN r_status < 0.10 THEN 'CANCELLED' ELSE 'PAID' END AS status,"
            + " to_timestamp(concat(cast(date_sub(CAST(? AS DATE), "
            + "CASE WHEN r_late < 0.10 THEN 1 ELSE 0 END) AS string), ' ', "
            + "lpad(cast(cast(r_hour * 24 AS int) AS string), 2, '0'), ':00:00')) AS event_time,"
            + " r_dup"
            + " FROM %s";

    @Override
    public String name() {
        return LakeJobs.FIXTURE_SOURCE;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) throws Exception {
        String mode = IngestSourceGuard.mode(args, platformConfig);
        String sourceUri = IngestSourceGuard.sourceUri(args, platformConfig);
        boolean allowFixture = IngestSourceGuard.allowFixture(args, platformConfig);
        IngestSourceGuard.validateFixture(mode, sourceUri, allowFixture, platformConfig);
        if (!"fixture".equals(mode)) {
            throw new IllegalStateException("fixture-source 只能在 platform.ingest.mode=fixture 下运行");
        }

        int days = args.getInt("days", 7);
        int perDay = args.getInt("orders-per-day", 2000);
        boolean force = args.flag("force");
        if (days < 1 || perDay < 1) {
            throw new IllegalArgumentException("--days 与 --orders-per-day 都必须大于 0");
        }
        Path root = IngestSourceGuard.localPath(sourceUri);
        Files.createDirectories(root);
        System.out.println("[fixture-source] 显式契约夹具（测试替身，非生产数据）: " + root);
        System.out.println("[fixture-source] 生成 " + days + " 天 x " + perDay + " 单；含 3% 重复单 + 10% 迟到");

        String expectedMeta = "orders-per-day=" + perDay;
        for (int offset = days - 1; offset >= 0; offset--) {
            // 会话时区固定 UTC（platform.spark.timezone），业务日期也必须用 UTC，避免跨零点错位
            LocalDate dt = LocalDate.now(ZoneOffset.UTC).minusDays(offset);
            Path directory = root.resolve("dt=" + dt);
            // 跳过判定放在 run()：buildDay 是纯变换，是否重建属于 I/O 决策。
            // 完整性与 readiness/ingest 同口径用 _SUCCESS；参数一致才跳过，--orders-per-day 变了要重建。
            if (!force && isComplete(directory)) {
                String actualMeta = readMeta(directory);
                if (expectedMeta.equals(actualMeta)) {
                    System.out.printf("  dt=%s 已存在（%s），跳过%n", dt, expectedMeta);
                    continue;
                }
                System.out.printf("  dt=%s 生成参数已变（%s -> %s），重新生成%n", dt, actualMeta, expectedMeta);
            }
            Dataset<Row> df = buildDay(spark, dt, perDay);
            df.write().mode("overwrite").option("compression", "snappy").parquet(directory.toString());
            // 必须在 write 之后写：overwrite 会清空目录。下划线前缀保证 Spark 读分区时忽略它
            Files.writeString(directory.resolve(META_MARKER), expectedMeta + "\n");
            System.out.printf("  dt=%s 行数=%d -> %s%n", dt, df.count(), directory);
        }
    }

    private static final String SUCCESS_MARKER = "_SUCCESS";
    private static final String META_MARKER = "_fixture_meta";

    /** 分区是否完整：目录存在且有 _SUCCESS（readiness/ingest 的同一约定） */
    private static boolean isComplete(Path directory) {
        return Files.isRegularFile(directory.resolve(SUCCESS_MARKER));
    }

    private static String readMeta(Path directory) {
        try {
            Path meta = directory.resolve(META_MARKER);
            return Files.isRegularFile(meta) ? Files.readString(meta).trim() : "";
        } catch (Exception e) {
            return "";
        }
    }

    /** 生成单天夹具数据（含重复与迟到记录）；同一天重跑必须得到同一份数据 */
    private Dataset<Row> buildDay(
            SparkSession spark,
            LocalDate dt,
            int rows) {
        int seed = 100 + (int) (Math.floorMod(dt.toEpochDay(), 100_000L) * 10);
        Dataset<Row> base = spark.range(rows).selectExpr(
                "id",
                "rand(" + seed + ") AS r_user",
                "rand(" + (seed + 1) + ") AS r_merchant",
                "rand(" + (seed + 2) + ") AS r_category",
                "rand(" + (seed + 3) + ") AS r_amount",
                "rand(" + (seed + 4) + ") AS r_status",
                "rand(" + (seed + 5) + ") AS r_late",
                "rand(" + (seed + 6) + ") AS r_hour",
                "rand(" + (seed + 7) + ") AS r_dup");

        // 值走 ? 绑定：selectExpr 没有带参重载，先把 base 挂成按日期命名的临时视图
        String view = "fixture_base_" + dt.toString().replace("-", "");
        base.createOrReplaceTempView(view);
        Dataset<Row> clean = spark.sql(String.format(BUILD_DAY_SQL, view),
                new Object[]{dt.toString(), dt.toString()});

        // 约 3% 的 PAID 单再造一条 2 小时后的 REFUNDED 记录，制造重复
        Dataset<Row> refunded = clean
                .where("r_dup < 0.03 AND status = 'PAID'")
                .drop("r_dup")
                .withColumn("status", functions.lit("REFUNDED"))
                .withColumn("event_time", functions.expr("event_time + INTERVAL 2 HOURS"));

        return clean.drop("r_dup").unionByName(refunded);
    }
}
