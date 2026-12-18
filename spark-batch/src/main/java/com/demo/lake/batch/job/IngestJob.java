package com.demo.lake.batch.job;

import com.demo.lake.batch.IngestSchemaGuard;
import com.demo.lake.batch.IngestSourceGuard;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.cli.Args;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.catalog.IngestSql;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.Migrations;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlTemplate;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * ODS 入湖：只读外部落地目录，不造数、不创建落地区。
 *
 * <p>外部落地区由上游（或显式标记的 fixture）负责写入，本作业只按 dt 窗口列出文件并追加进 bronze。
 * 日常窗口从 bronze 的 {@code max(source_dt)} 水位线之后开始（只读尚未入湖的落地日），
 * 显式 {@code --days} 时仍按最近 N 天读取；无水位线（空表 / 老表）回退到默认 7 天。
 * 落地区不存在、窗口内没有 parquet 文件、schema 与契约不兼容时都明确失败，绝不生成空数据假装成功。
 * 分区仍由 Iceberg 按 days(event_time) 路由，与上游文件目录解耦。</p>
 *
 * <p>bronze 是 INSERT INTO 纯追加；同一批日期重投会在 bronze 里叠出重复行，去重交给 DWD 的 MERGE。
 * 每行带 run_id（与 {@code ops.batch_runs.run_id} 同一个值）与 source_dt（上游 dt= 目录名）：
 * 前者回答「哪一批写的」，后者回答「哪天的投递里进来的」。收尾按 source_dt 打印入湖账，
 * 批次号数 &gt; 1 即视为重投，行数不能直接当业务量读。</p>
 *
 * <p>老仓库首次跑本作业会 ADD COLUMNS 补 run_id / source_dt，并从 source_file 回填历史行的
 * source_dt；无法归属批次（run_id 为空）的旧行直接删除。</p>
 *
 * <p>上游加列走兼容路径：schema 守卫确认契约列没缺没改类型后，额外列先 ADD COLUMNS（纯元数据），
 * 当次 INSERT 就按「源 ∩ bronze」的显式列清单写入；已存在的额外列被改类型则直接拒绝。</p>
 */
public class IngestJob implements LakeJob {

    private static final String DELETE_LEGACY = "DELETE FROM %s WHERE run_id IS NULL";
    private static final String DELETE_BACKFILL = "DELETE FROM %s WHERE run_id = '%s'";
    private static final String DT_PREFIX = "dt=";
    private static final String PARQUET_SUFFIX = ".parquet";
    /** 无水位线（空表 / 老表还没补 source_dt）时的默认读取天数，保持旧的「最近 7 天」回退语义 */
    static final int DEFAULT_WINDOW_DAYS = 7;
    /** 并发加列的重试次数：多实例同时首次遇到同一新列时，后提交的 ALTER 会失败，重读一次即可 */
    private static final int ADD_COLUMNS_ATTEMPTS = 2;

    @Override
    public String name() {
        return LakeJobs.INGEST;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) throws Exception {
        String mode = IngestSourceGuard.mode(args, platformConfig);
        String sourceUri = IngestSourceGuard.sourceUri(args, platformConfig);
        String format = IngestSourceGuard.format(args, platformConfig);
        IngestSourceGuard.validateFixture(mode, sourceUri,
                IngestSourceGuard.allowFixture(args, platformConfig), platformConfig);

        boolean backfill = args.flag("backfill");
        LocalDate logicalDate = null;
        if (backfill) {
            String value = args.get("logical-date");
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("回填必须提供 --logical-date YYYY-MM-DD");
            }
            try {
                logicalDate = LocalDate.parse(value.trim());
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("--logical-date 必须是 YYYY-MM-DD: " + value, e);
            }
        } else if (args.has("logical-date")) {
            throw new IllegalArgumentException("--logical-date 只在回填模式（--backfill）下使用");
        }

        // 日常窗口不再猜「最近 7 天」：从 bronze 的 source_dt 水位线之后开始，只读尚未入湖的落地日。
        // --days 仍可显式覆盖（首次回放/运维手工扩大窗口）；无水位线（空表 / 老表还没 source_dt）回退默认窗口。
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        Integer explicitDays = args.has("days") ? args.getInt("days", DEFAULT_WINDOW_DAYS) : null;
        LocalDate watermark = backfill ? null : readWatermark(spark, platformConfig);
        List<LocalDate> window = backfill
                ? List.of(logicalDate)
                : dailyWindow(watermark, today, explicitDays);
        // 水位线只保证「新增日期」不会漏，管不到「旧日期被重投」：上游重新落了 dt=2026-12-14 的文件
        // （mtime 晚于该日上次入湖时刻）时，max(source_dt) 已经到 15，窗口里根本不会出现 14。
        // 显式 --days 本来就会覆盖到最近 N 天，不需要再探测；回填走独立幂等路径，也不参与。
        List<LocalDate> redelivered = List.of();
        if (!backfill && explicitDays == null && watermark != null) {
            redelivered = redeliveredDays(spark, platformConfig, sourceUri, watermark, today);
            if (!redelivered.isEmpty()) {
                window = withDays(window, redelivered);
            }
        }

        String runId = RunIds.resolve(args);
        System.out.println("[ingest] 模式=" + mode + " 格式=" + format + " 外部落地目录=" + sourceUri);
        System.out.println("[ingest] run_id=" + runId);
        if (backfill) {
            System.out.println("[ingest] 回填逻辑日=" + logicalDate + "（独立 run_id 命名空间，重复执行幂等）");
        } else if (explicitDays != null) {
            System.out.println("[ingest] 读取窗口: 最近 " + explicitDays + " 个 UTC 自然日（--days 显式指定，优先于水位线）");
        } else if (window.isEmpty()) {
            System.out.println("[ingest] 读取窗口: bronze 水位线 source_dt=" + watermark
                    + " 已覆盖今天(UTC) " + today + "，且没有重投落地日；按成功跳过（不是没数据）");
        } else {
            if (!redelivered.isEmpty()) {
                System.out.println("[ingest] 检测到重投落地日（有新落地文件或文件时间晚于该日上次入湖）: "
                        + redelivered + "，随本次增量窗口一起重读");
            }
            System.out.println("[ingest] 读取窗口: " + window.get(0) + " ~ " + window.get(window.size() - 1)
                    + "（" + window.size() + " 天，bronze 水位线 source_dt=" + watermark
                    + " 之后 + 重投日）");
        }
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        if (!backfill && window.isEmpty()) {
            // 老表迁移与脏行清理不能等到有数据才跑：水位线已追平的“无新数据日”也要能补列/清旧行
            prepareBronze(spark, platformConfig, bronze);
            return; // 已追平水位线：没有新落地日可读，重复调度不应报错（勾选「重跑全链路」时尤其重要）
        }

        List<String> files = listParquetFiles(spark, sourceUri, window);
        Dataset<Row> raw = spark.read().option("mergeSchema", "true")
                .parquet(files.toArray(new String[0]));
        IngestSchemaGuard.validate(raw.schema());

        System.out.println("[ingest] 窗口内文件 " + files.size() + " 个，写入 Iceberg bronze（按 event_time 重新分区）");
        // 先做非破坏性的加列，再清理旧行；任何 schema 不兼容都在写数据之前失败
        evolveBronzeSchema(spark, platformConfig, bronze, raw.schema());
        prepareBronze(spark, platformConfig, bronze);
        if (backfill) {
            assertBackfillKeyMatchesDate(spark, bronze, runId, logicalDate);
            long oldRows = spark.table(bronze.fqn()).filter("run_id = '" + runId + "'").count();
            if (oldRows > 0) {
                System.out.println("[ingest] 清理同一回填键的历史行 " + oldRows + " 行，避免重复叠数");
                spark.sql(String.format(DELETE_BACKFILL, bronze.fqn(), runId.replace("'", "''")));
            }
        }
        raw.withColumn("run_id", functions.lit(runId)).createOrReplaceTempView("raw_orders");

        // 纯追加：重跑会把同一批日期再叠一份，幂等去重交给 DWD 的 MERGE
        spark.sql(insertBronzeSql(spark, platformConfig, bronze, raw.schema()));

        System.out.println("[ingest] bronze 总行数 = " + spark.table(bronze.fqn()).count());
        // 入湖账按上游落地日算，不按 event_time 分组：后者会把「重投」显示成「业务量增长」
        System.out.println("[ingest] 入湖账（按上游落地日；batch_cnt > 1 = 同一天重投过，行数不能直接当业务量）：");
        spark.sql(IngestSql.bronzeSourceDtAccounting(platformConfig)).show(false);
    }

    /**
     * 上游加列：bronze 已有的额外列只校验类型不变，新列走 V4 迁移 ADD COLUMNS（纯元数据变更）。
     * 当次 INSERT 会按新的 bronze schema 重新拼列清单，不需要重跑一次。
     *
     * <p>多个实例同时首次遇到同一新列时，后提交的 ALTER 会失败；这里重读 schema，
     * 只要另一个实例已经把列补齐（且类型兼容）就继续，不重复加列。</p>
     */
    private void evolveBronzeSchema(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef bronze,
            StructType sourceSchema) {
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return; // 表还没建：init 会按最新 DDL 建好，这里不越权
        }
        StructType bronzeSchema = spark.table(bronze.fqn()).schema();
        IngestSchemaGuard.validateEvolution(bronzeSchema, sourceSchema);
        List<String> additions = missingColumnDefinitions(bronzeSchema, sourceSchema);
        if (additions.isEmpty()) {
            return;
        }
        System.out.println("[ingest] 上游新增列，ADD COLUMNS 补进 bronze（纯元数据变更）: "
                + String.join(", ", additions));
        retryAddColumns(
                additions,
                definitions -> spark.sql(Migrations.addBronzeColumns(platformConfig, String.join(", ", definitions))),
                () -> {
                    spark.catalog().refreshTable(bronze.fqn());
                    StructType latestSchema = spark.table(bronze.fqn()).schema();
                    IngestSchemaGuard.validateEvolution(latestSchema, sourceSchema);
                    return missingColumnDefinitions(latestSchema, sourceSchema);
                });
        spark.catalog().refreshTable(bronze.fqn());
    }

    /** 源里有、bronze 里没有的额外列，转成 ADD COLUMNS 需要的 {@code `col` TYPE} 片段。 */
    private List<String> missingColumnDefinitions(
            StructType bronzeSchema,
            StructType sourceSchema) {
        List<String> bronzeColumns = Arrays.asList(bronzeSchema.fieldNames());
        Map<String, DataType> sourceTypes = new LinkedHashMap<>();
        for (StructField field : sourceSchema.fields()) {
            sourceTypes.put(field.name(), field.dataType());
        }
        List<String> definitions = new ArrayList<>();
        for (String column : IngestSchemaGuard.extraColumns(sourceSchema)) {
            if (!bronzeColumns.contains(column)) {
                definitions.add(SqlTemplate.quoteIdentifier(column) + " " + sourceTypes.get(column).catalogString());
            }
        }
        return definitions;
    }

    /**
     * 并发加列的乐观重试：ADD COLUMNS 失败后重读 schema，目标列已齐全就视为成功。
     *
     * @param initialDefinitions 首次缺失的列定义（{@code `col` TYPE}）
     * @param alterAction        执行 ADD COLUMNS，入参为本次要加的列定义
     * @param missingDefinitions 重读 schema 后仍缺失的列定义（每次调用都刷新表元数据）
     */
    static void retryAddColumns(
            List<String> initialDefinitions,
            Consumer<List<String>> alterAction,
            Supplier<List<String>> missingDefinitions) {
        List<String> definitions = initialDefinitions;
        if (definitions.isEmpty()) {
            return;
        }
        RuntimeException lastError = null;
        for (int attempt = 1; attempt <= ADD_COLUMNS_ATTEMPTS; attempt++) {
            try {
                alterAction.accept(definitions);
                return;
            } catch (RuntimeException alterError) {
                lastError = alterError;
                definitions = missingDefinitions.get();
                if (definitions.isEmpty()) {
                    System.out.println("[ingest] 另一实例已完成 ADD COLUMNS，跳过本次加列");
                    return;
                }
                System.out.println("[ingest] ADD COLUMNS 失败，重读 schema 后仍缺 " + definitions.size()
                        + " 列，准备重试: " + alterError.getMessage());
            }
        }
        throw new IllegalStateException("ADD COLUMNS 重试后仍失败: " + definitions, lastError);
    }

    /**
     * 按「源 schema ∩ bronze schema」拼显式列清单：上游新列加进 bronze 后当次就写入；
     * 上游不再提供的 bronze 列不出现在 INSERT 里，Iceberg 读成 NULL。
     */
    private String insertBronzeSql(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef bronze,
            StructType sourceSchema) {
        StructType targetSchema = spark.catalog().tableExists(bronze.fqn())
                ? spark.table(bronze.fqn()).schema() : null;
        List<String> existingColumns = targetSchema == null
                ? List.of() : Arrays.asList(targetSchema.fieldNames());
        List<String> targetColumns = new ArrayList<>();
        List<String> sourceExpressions = new ArrayList<>();
        for (StructField field : sourceSchema.fields()) {
            if (IngestSchemaGuard.isGeneratedColumn(field.name())) {
                continue; // 入湖时生成，忽略上游同名列，避免污染溯源
            }
            if (!existingColumns.isEmpty() && !existingColumns.contains(field.name())) {
                continue;
            }
            targetColumns.add(SqlTemplate.quoteIdentifier(field.name()));
            sourceExpressions.add(SqlTemplate.quoteIdentifier(field.name()));
        }
        for (String generated : IngestSchemaGuard.generatedColumns()) {
            targetColumns.add(SqlTemplate.quoteIdentifier(generated));
            sourceExpressions.add(generatedExpression(generated));
        }
        return IngestSql.insertBronze(platformConfig, targetColumns, sourceExpressions);
    }

    /** 入湖生成列的取值来源；新增生成列必须在这里补齐，否则直接失败而不是悄悄写错。 */
    private String generatedExpression(String column) {
        return switch (column) {
            case "ingest_time" -> "CURRENT_TIMESTAMP()";
            case "source_file" -> "INPUT_FILE_NAME()";
            // 落地区路径形如 .../orders/dt=2026-11-12/part-xxx.parquet；TRY_CAST 让解析不出 dt= 的文件
            // 落成 NULL（入湖账会单独列出），而不是抛错或臆造一个日期
            case "source_dt" ->
                    "TRY_CAST(regexp_extract(INPUT_FILE_NAME(), '/dt=([0-9]{4}-[0-9]{2}-[0-9]{2})/', 1) AS DATE)";
            case "run_id" -> "run_id";
            default -> throw new IllegalStateException("未定义的入湖生成列: " + column);
        };
    }

    /**
     * 老仓库升级：run_id / source_dt 是后加的列，旧表先 ADD COLUMNS 补上（纯元数据变更）。
     *
     * <p>run_id 补列前的历史行无法归属批次，直接删除；source_dt 补列前的历史行可以从
     * source_file 里的 /dt= 段回填，所以不删——否则「上游某天入湖了没有」会凭空少几天。</p>
     */
    private void prepareBronze(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef bronze) {
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return; // 表还没建：init 会按最新 DDL 建好，这里不越权
        }
        if (!hasColumn(spark, bronze, "run_id")) {
            System.out.println("[ingest] 旧表结构缺少 run_id，ADD COLUMNS 补列（仅元数据变更）");
            retryAddColumns(
                    List.of("run_id STRING"),
                    definitions -> spark.sql(Migrations.addBronzeRunId(platformConfig)),
                    () -> hasColumn(spark, bronze, "run_id") ? List.of() : List.of("run_id STRING"));
            spark.catalog().refreshTable(bronze.fqn());
        }
        if (!hasColumn(spark, bronze, "source_dt")) {
            System.out.println("[ingest] 旧表结构缺少 source_dt，ADD COLUMNS 补列（仅元数据变更）");
            retryAddColumns(
                    List.of("source_dt DATE"),
                    definitions -> spark.sql(Migrations.addBronzeSourceDt(platformConfig)),
                    () -> hasColumn(spark, bronze, "source_dt") ? List.of() : List.of("source_dt DATE"));
            spark.catalog().refreshTable(bronze.fqn());
        }
        backfillSourceDt(spark, platformConfig, bronze);
        long legacy = spark.table(bronze.fqn()).filter("run_id IS NULL").count();
        if (legacy > 0) {
            System.out.println("[ingest] 删除无法归属批次的旧数据 " + legacy + " 行（run_id IS NULL）");
            spark.sql(String.format(DELETE_LEGACY, bronze.fqn()));
        }
    }

    /**
     * 从 source_file 回填 source_dt：只更新仍为 NULL 的行，可重复执行。
     *
     * <p>解析不出 dt= 段的旧行（早期自造数时代写下的行）保持 NULL 并显式报数，
     * 让它们进不了任何一天的账，而不是被悄悄归到某天。</p>
     */
    private void backfillSourceDt(
            SparkSession spark,
            PlatformConfig platformConfig,
            TableRef bronze) {
        long unknown = spark.table(bronze.fqn()).filter("source_dt IS NULL").count();
        if (unknown == 0) {
            return;
        }
        System.out.println("[ingest] 回填历史行的 source_dt " + unknown + " 行（从 source_file 的 /dt= 段解析）");
        spark.sql(Migrations.backfillBronzeSourceDt(platformConfig));
        long remaining = spark.table(bronze.fqn()).filter("source_dt IS NULL").count();
        if (remaining > 0) {
            System.out.println("[ingest] 仍有 " + remaining + " 行无法归属落地区日（source_file 里没有 dt= 段），"
                    + "入湖账里单独成一行");
        }
    }

    /**
     * 回填键与逻辑日绑定：同一把 key 只能对应一个 dt。
     *
     * <p>回填行带生成列 {@code source_file}，里面是本次读取的落地文件路径（含 {@code dt=YYYY-MM-DD} 段）。
     * 删除同键行之前先核对它：若历史同键行来自别的逻辑日，直接拒绝，避免「换日期复用 key」
     * 把上一次回填的数据静默删掉。没有历史行（首次回填，或上次失败在写入前）则无从冲突。</p>
     */
    private void assertBackfillKeyMatchesDate(
            SparkSession spark,
            TableRef bronze,
            String runId,
            LocalDate logicalDate) {
        List<String> sourceFiles = new ArrayList<>();
        for (Row row : spark.table(bronze.fqn())
                .filter(functions.col("run_id").equalTo(runId))
                .select("source_file")
                .distinct()
                .collectAsList()) {
            String sourceFile = row.getString(0);
            if (sourceFile != null && !sourceFile.isBlank()) {
                sourceFiles.add(sourceFile);
            }
        }
        String expectedSegment = "/" + DT_PREFIX + logicalDate + "/";
        for (String sourceFile : sourceFiles) {
            if (!sourceFile.contains(expectedSegment)) {
                throw new IllegalStateException("回填键 " + runId + " 已绑定其他逻辑日（来源文件: "
                        + sourceFile + "），与本次 --logical-date=" + logicalDate
                        + " 不一致；换日期请换 --backfill-key，避免删掉上一次回填的数据");
            }
        }
    }

    /** 重读表元数据后判断某列是否已存在（并发实例可能刚补上）。 */
    private boolean hasColumn(
            SparkSession spark,
            TableRef bronze,
            String column) {
        spark.catalog().refreshTable(bronze.fqn());
        return Arrays.asList(spark.table(bronze.fqn()).columns()).contains(column);
    }

    /**
     * 读 bronze 的入湖水位线：{@code max(source_dt)}，即「已经入湖到哪一天」。
     *
     * <p>只读、且必须在写数据之前调用（否则本次写入会把自己的水位线抬高）。表不存在、
     * 老表还没 {@code source_dt} 列、或列全为 NULL 时返回 null，由 {@link #dailyWindow}
     * 回退到默认窗口；老表的列/回填由后面的 {@code prepareBronze} 完成，下一轮才用得上水位线。</p>
     *
     * <p>水位线是「读窗口的起点」，不是「某逻辑日已到齐」的判定；后者仍由 readiness 闸门负责，
     * 不要把这个值拿去当迟到/到齐阈值（G01.4）。</p>
     *
     * <p>单源假设：bronze 只对应配置里的一个上游。切到另一个 {@code --ingest-source} 时，
     * 旧源的水位线会抑制新源读取；多源需要按源名分别记水位线，当前设计不做（§11 非目标）。</p>
     */
    private LocalDate readWatermark(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return null;
        }
        if (!Arrays.asList(spark.table(bronze.fqn()).columns()).contains("source_dt")) {
            return null;
        }
        Row row = spark.sql("SELECT max(source_dt) AS watermark FROM " + bronze.fqn()).head();
        return row.isNullAt(0) ? null : row.getDate(0).toLocalDate();
    }

    /**
     * 从水位线推导日常入湖的落地日窗口。
     *
     * <p>显式 {@code --days N}：仍按「最近 N 个 UTC 自然日」读取（首次回放 / 运维手工扩大窗口）。
     * 否则从水位线之后开始，只读尚未入湖的落地日——窗口由数据定义，不再靠「最近 7 天」猜。
     * 水位线已覆盖今天时返回空列表，由调用方按「无新增」成功返回，而不是报「没文件」。</p>
     */
    static List<LocalDate> dailyWindow(
            LocalDate watermark,
            LocalDate today,
            Integer explicitDays) {
        if (explicitDays != null) {
            if (explicitDays < 1) {
                throw new IllegalArgumentException("--days 必须大于 0，当前值: " + explicitDays);
            }
            return daysEndingAt(today, explicitDays);
        }
        if (watermark == null) {
            return daysEndingAt(today, DEFAULT_WINDOW_DAYS);
        }
        List<LocalDate> window = new ArrayList<>();
        for (LocalDate day = watermark.plusDays(1); !day.isAfter(today); day = day.plusDays(1)) {
            window.add(day);
        }
        return window;
    }

    /** 生成以 {@code today} 结尾、长度为 {@code count} 的连续自然日窗口。 */
    private static List<LocalDate> daysEndingAt(LocalDate today, int count) {
        List<LocalDate> days = new ArrayList<>();
        for (int offset = count - 1; offset >= 0; offset--) {
            days.add(today.minusDays(offset));
        }
        return days;
    }

    /** 合并两个日期列表并去重排序（基础窗口 + 重投日）。 */
    static List<LocalDate> withDays(List<LocalDate> window, List<LocalDate> extra) {
        java.util.TreeSet<LocalDate> merged = new java.util.TreeSet<>(window);
        merged.addAll(extra);
        return new ArrayList<>(merged);
    }

    /**
     * 重投落地日 = 落地目录出现尚未入过湖的 parquet 文件，或到达时刻仍晚于该日最近一次入湖时刻的日期。
     *
     * <p>只返回不晚于水位线/今天的日期：水位线之后的新日期本来就在日常窗口里。</p>
     *
     * <p>不能只看 {@code _SUCCESS} 的 mtime：同日后续追加文件而不更新 marker 会漏检；
     * 也不能只靠 mtime 比较：上游/Spark 时钟偏斜会每天误判为重投。所以先按文件名集合找出
     * 「 bronze 里没记录过的文件」（纯内容差异，不受时钟影响），再把不晚于当前时刻的到达时间
     * 作为同文件名覆盖重写的补充信号（超前 mtime 视为时钟不可信、丢弃该信号）。</p>
     * <p>调用方只传入探针判定为可疑的落地日，未变化的旧日不展开明细。</p>
     */
    static List<LocalDate> redeliveredDays(
            Map<LocalDate, Long> landingArrivedMs,
            Map<LocalDate, Long> lastIngestMs,
            Map<LocalDate, Set<String>> landingFiles,
            Map<LocalDate, Set<String>> ingestedFiles,
            LocalDate watermark,
            LocalDate today) {
        java.util.TreeSet<LocalDate> candidates = new java.util.TreeSet<>(landingArrivedMs.keySet());
        candidates.addAll(landingFiles.keySet());
        List<LocalDate> result = new ArrayList<>();
        for (LocalDate day : candidates) {
            if (day.isAfter(today) || day.isAfter(watermark)) {
                continue;
            }
            Long arrived = landingArrivedMs.get(day);
            Long lastIngest = lastIngestMs.get(day);
            boolean hasNewFile = hasNewLandingFile(landingFiles.get(day), ingestedFiles.get(day));
            boolean arrivedLater = arrived != null && (lastIngest == null || arrived > lastIngest);
            if (hasNewFile || arrivedLater) {
                result.add(day);
            }
        }
        Collections.sort(result);
        return result;
    }

    private static boolean hasNewLandingFile(
            Set<String> landingFiles,
            Set<String> ingestedFiles) {
        if (landingFiles == null || landingFiles.isEmpty()) {
            return false;
        }
        if (ingestedFiles == null || ingestedFiles.isEmpty()) {
            return true;
        }
        for (String fileName : landingFiles) {
            if (!ingestedFiles.contains(fileName)) {
                return true;
            }
        }
        return false;
    }

    /** 读每个 source_dt 最近一次入湖时刻（epoch ms），用于识别重投的旧落地日。 */
    private Map<LocalDate, Long> readLastIngestMs(
            SparkSession spark,
            PlatformConfig platformConfig) {
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        Map<LocalDate, Long> lastIngest = new LinkedHashMap<>();
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return lastIngest;
        }
        List<String> columns = Arrays.asList(spark.table(bronze.fqn()).columns());
        if (!columns.contains("source_dt") || !columns.contains("ingest_time")) {
            return lastIngest;
        }
        String sql = "SELECT source_dt, max(ingest_time) AS last_ingest FROM " + bronze.fqn()
                + " WHERE source_dt IS NOT NULL GROUP BY source_dt";
        for (Row row : spark.sql(sql).collectAsList()) {
            if (row.isNullAt(0)) {
                continue;
            }
            long lastMs = row.isNullAt(1) ? 0L : row.getTimestamp(1).getTime();
            lastIngest.put(row.getDate(0).toLocalDate(), lastMs);
        }
        return lastIngest;
    }

    /**
     * 轻量探针：只读根目录列表（目录 mtime）与各 dt 目录 {@code _SUCCESS} 的元数据，不递归列 parquet。
     * 只有到达信号缺失/读失败/超前（时钟不可信）、从未入湖、或到达信号不早于上次入湖时刻的
     * 「可疑日」才展开完整文件清单与 bronze 文件名集合比对，避免每天对全历史做递归枚举与全表扫描。
     */
    record LandingProbe(Long newestMs, boolean uncertain) {
    }

    private Map<LocalDate, LandingProbe> probeLandingDirs(
            SparkSession spark,
            String sourceUri,
            LocalDate watermark,
            LocalDate today) throws IOException {
        Path root = new Path(hadoopUri(sourceUri));
        FileSystem fileSystem = root.getFileSystem(spark.sparkContext().hadoopConfiguration());
        Map<LocalDate, LandingProbe> probes = new LinkedHashMap<>();
        if (!fileSystem.exists(root) || !fileSystem.getFileStatus(root).isDirectory()) {
            return probes;
        }
        for (FileStatus status : fileSystem.listStatus(root)) {
            if (!status.isDirectory()) {
                continue;
            }
            LocalDate day = parseDtDirectory(status.getPath().getName());
            if (day == null || day.isAfter(today) || day.isAfter(watermark)) {
                continue;
            }
            long newest = -1L;
            boolean markerPresent = false;
            boolean uncertain = false;
            try {
                FileStatus marker = fileSystem.getFileStatus(new Path(status.getPath(), "_SUCCESS"));
                if (marker.isFile()) {
                    markerPresent = true;
                    newest = Math.max(newest, marker.getModificationTime());
                }
            } catch (FileNotFoundException ignored) {
                // 上游未写 _SUCCESS：只能靠目录/文件 mtime
            } catch (IOException e) {
                // 读 marker 元数据失败：当作未知信号，进入明细比对
                uncertain = true;
            }
            long dirMtime = status.getModificationTime();
            if (dirMtime > 0L) {
                newest = Math.max(newest, dirMtime);
            }
            if ((!markerPresent && dirMtime <= 0L) || newest < 0L) {
                uncertain = true;
            }
            probes.put(day, new LandingProbe(newest < 0L ? null : newest, uncertain));
        }
        return probes;
    }

    /**
     * 该落地日是否需要展开完整文件清单：到达信号缺失/不可信、从未入湖、或到达信号不早于上次入湖
     * （可能追加了文件、覆盖了同名文件或刷新了 marker）。
     */
    static boolean needsLandingDetail(
            LandingProbe probe,
            Long lastIngestMs,
            long nowMs) {
        if (probe.uncertain() || probe.newestMs() == null) {
            return true;
        }
        if (probe.newestMs() > nowMs) {
            return true; // 未来时间：到达信号会被丢弃，但仍需按文件名集合兜底
        }
        if (lastIngestMs == null) {
            return true;
        }
        return probe.newestMs() >= lastIngestMs;
    }

    private List<LocalDate> redeliveredDays(
            SparkSession spark,
            PlatformConfig platformConfig,
            String sourceUri,
            LocalDate watermark,
            LocalDate today) throws IOException {
        Map<LocalDate, Long> lastIngest = readLastIngestMs(spark, platformConfig);
        Map<LocalDate, LandingProbe> probes = probeLandingDirs(spark, sourceUri, watermark, today);
        long nowMs = System.currentTimeMillis();
        List<LocalDate> suspicious = new ArrayList<>();
        for (Map.Entry<LocalDate, LandingProbe> entry : probes.entrySet()) {
            if (needsLandingDetail(entry.getValue(), lastIngest.get(entry.getKey()), nowMs)) {
                suspicious.add(entry.getKey());
            }
        }
        if (suspicious.isEmpty()) {
            return List.of();
        }
        Collections.sort(suspicious);
        Path root = new Path(hadoopUri(sourceUri));
        FileSystem fileSystem = root.getFileSystem(spark.sparkContext().hadoopConfiguration());
        Map<LocalDate, Long> arrivals = new LinkedHashMap<>();
        Map<LocalDate, Set<String>> landingFiles = new LinkedHashMap<>();
        for (LocalDate day : suspicious) {
            LandingSnapshot snapshot = landingSnapshot(fileSystem, new Path(root, DT_PREFIX + day), nowMs);
            if (snapshot.arrivedMs() != null) {
                arrivals.put(day, snapshot.arrivedMs());
            }
            landingFiles.put(day, snapshot.fileNames());
        }
        Map<LocalDate, Set<String>> ingestedFiles =
                readIngestedFileNames(spark, platformConfig, Set.copyOf(suspicious));
        return redeliveredDays(arrivals, lastIngest, landingFiles, ingestedFiles, watermark, today);
    }

    /** bronze 里候选 source_dt 已入湖的源文件名（去掉目录，只比文件名）；按分区裁剪，避免全表拉回 driver。 */
    private Map<LocalDate, Set<String>> readIngestedFileNames(
            SparkSession spark,
            PlatformConfig platformConfig,
            Set<LocalDate> candidateDays) {
        TableRef bronze = TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS);
        Map<LocalDate, Set<String>> ingestedFiles = new LinkedHashMap<>();
        if (!spark.catalog().tableExists(bronze.fqn())) {
            return ingestedFiles;
        }
        List<String> columns = Arrays.asList(spark.table(bronze.fqn()).columns());
        if (!columns.contains("source_dt") || !columns.contains("source_file")) {
            return ingestedFiles;
        }
        if (candidateDays == null || candidateDays.isEmpty()) {
            return ingestedFiles;
        }
        String dayList = candidateDays.stream().sorted()
                .map(day -> "DATE '" + day + "'")
                .collect(java.util.stream.Collectors.joining(", "));
        String sql = "SELECT DISTINCT source_dt, source_file FROM " + bronze.fqn()
                + " WHERE source_dt IN (" + dayList + ") AND source_file IS NOT NULL";
        for (Row row : spark.sql(sql).collectAsList()) {
            if (row.isNullAt(0) || row.isNullAt(1)) {
                continue;
            }
            String fileName = baseName(row.getString(1));
            if (fileName.isEmpty()) {
                continue;
            }
            ingestedFiles.computeIfAbsent(row.getDate(0).toLocalDate(), key -> new LinkedHashSet<>())
                    .add(fileName);
        }
        return ingestedFiles;
    }

    private static String baseName(String path) {
        if (path == null) {
            return "";
        }
        int slash = path.lastIndexOf('/');
        return slash < 0 ? path : path.substring(slash + 1);
    }

    private static LocalDate parseDtDirectory(String name) {
        if (!name.startsWith(DT_PREFIX)) {
            return null;
        }
        try {
            return LocalDate.parse(name.substring(DT_PREFIX.length()));
        } catch (java.time.format.DateTimeParseException e) {
            return null;
        }
    }

    /**
     * 目录快照：parquet 文件名集合 + 到达时刻。
     * 到达时刻取 {@code _SUCCESS} 与最新 parquet mtime 的较大值（避免 marker 未更新时漏检）；
     * 超前当前时刻的 mtime 视为时钟不可信，丢弃到达时刻信号，避免把未来时间当成每天都重投。
     */
    private static LandingSnapshot landingSnapshot(
            FileSystem fileSystem,
            Path directory,
            long nowMs) throws IOException {
        Set<String> fileNames = new LinkedHashSet<>();
        long newest = -1L;
        Path marker = new Path(directory, "_SUCCESS");
        try {
            if (fileSystem.exists(marker)) {
                newest = Math.max(newest, fileSystem.getFileStatus(marker).getModificationTime());
            }
        } catch (IOException ignored) {
            // 读 _SUCCESS 元数据失败时退回 parquet mtime，与 readiness-scan 的降级一致
        }
        RemoteIterator<LocatedFileStatus> iterator = fileSystem.listFiles(directory, true);
        while (iterator.hasNext()) {
            FileStatus status = iterator.next();
            String fileName = status.getPath().getName();
            if (status.isFile() && fileName.endsWith(PARQUET_SUFFIX) && !fileName.startsWith("_")) {
                fileNames.add(fileName);
                newest = Math.max(newest, status.getModificationTime());
            }
        }
        Long arrivedMs = trustedArrivalMs(newest < 0L ? null : newest, nowMs);
        return new LandingSnapshot(arrivedMs, Set.copyOf(fileNames));
    }

    /**
     * 时钟可信度校验：上游 mtime 晚于当前时刻时，说明时钟偏斜或未来时间不可信，
     * 直接丢弃到达时间信号（返回 null），只保留文件名集合差异来判断重投；
     * 不能把未来时间截成 now，也不能给几秒~几分钟的「容差」放行：否则在本地时钟追上之前
     * 每次扫描都得到更新的“到达时刻”而反复重读同一批文件（每次补跑都会追加重复 bronze 行）。
     */
    static Long trustedArrivalMs(Long newestMs, long nowMs) {
        if (newestMs == null || newestMs > nowMs) {
            return null;
        }
        return newestMs;
    }

    private record LandingSnapshot(Long arrivedMs, Set<String> fileNames) {
    }

    /**
     * 列出窗口内每个 dt 目录下的 parquet 文件；根目录缺失或窗口内无文件都直接失败。
     * 用 Hadoop FileSystem 而不是 java.nio，才能同时支持 file:// 与 s3a:// 落地区。
     */
    private List<String> listParquetFiles(
            SparkSession spark,
            String sourceUri,
            List<LocalDate> window) throws IOException {
        Path root = new Path(hadoopUri(sourceUri));
        FileSystem fileSystem = root.getFileSystem(spark.sparkContext().hadoopConfiguration());
        if (!fileSystem.exists(root) || !fileSystem.getFileStatus(root).isDirectory()) {
            throw new IllegalStateException("外部落地目录不存在或不是目录: " + sourceUri);
        }

        List<String> files = new ArrayList<>();
        for (LocalDate day : window) {
            Path directory = new Path(root, DT_PREFIX + day);
            if (!fileSystem.exists(directory)) {
                System.out.println("[ingest] 窗口内缺少落地分区 " + DT_PREFIX + day + "（跳过，不生成空数据）");
                continue;
            }
            if (!fileSystem.getFileStatus(directory).isDirectory()) {
                throw new IllegalStateException("落地分区不是目录: " + directory);
            }
            RemoteIterator<LocatedFileStatus> iterator = fileSystem.listFiles(directory, true);
            while (iterator.hasNext()) {
                FileStatus status = iterator.next();
                String fileName = status.getPath().getName();
                if (status.isFile() && fileName.endsWith(PARQUET_SUFFIX) && !fileName.startsWith("_")) {
                    files.add(status.getPath().toString());
                }
            }
        }
        if (files.isEmpty()) {
            throw new IllegalStateException("外部落地目录在本次窗口内没有 parquet 文件: " + sourceUri);
        }
        Collections.sort(files);
        return files;
    }

    /** 相对本地路径按当前工作目录解析成绝对 file:// URI；s3a:// 等原样交给 Hadoop */
    private String hadoopUri(String sourceUri) {
        if (sourceUri.contains("://")) {
            return sourceUri;
        }
        return java.nio.file.Paths.get(sourceUri).toAbsolutePath().normalize().toUri().toString();
    }
}
