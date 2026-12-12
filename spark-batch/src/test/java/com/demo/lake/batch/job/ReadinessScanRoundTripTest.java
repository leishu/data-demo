package com.demo.lake.batch.job;

import com.demo.lake.batch.SparkSessionFactory;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * readiness-scan（INVENTORY 库存扫描）的端到端回归：
 *
 * <ul>
 *   <li>新仓库 init 后直跑扫描不炸（基表 DDL 已带四列，覆盖"第一次部署"路径）；</li>
 *   <li>窗口内写入 {@code --days} 行，缺目录的那几天也写 {@code ready=false}；</li>
 *   <li>有数据的目录 {@code bytes > 0}、{@code arrived_ms} 非空、{@code arrival_basis} 与
 *       {@code _SUCCESS} 的有无一致；</li>
 *   <li>GATE 行不携带库存字段，且库存行再新也改变不了闸门结论（check_kind 分轨）。</li>
 * </ul>
 */
class ReadinessScanRoundTripTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;
    private static PlatformConfig platformConfig;
    private static TableRef readiness;
    private static LocalDate today;

    @BeforeAll
    static void setUp() throws Exception {
        System.setProperty("platform.warehouse", tempDir.resolve("warehouse").toString());
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_scan_test");
        System.setProperty("platform.spark.shuffle.partitions", "2");
        System.setProperty("platform.ingest.mode", "fixture");
        System.setProperty("platform.ingest.allow-fixture", "true");
        System.setProperty("platform.ingest.source.uri",
                tempDir.resolve("fixtures/orders").toString());
        platformConfig = PlatformConfig.load();
        spark = SparkSessionFactory.create(platformConfig, "readiness-scan-test");
        readiness = TableRef.of(platformConfig.catalogName(), LakeTables.OPS_SCHEMA, LakeTables.DATA_READINESS);
        today = LocalDate.now(ZoneOffset.UTC);

        // 新仓库：只跑 init（基表 DDL + prepareReadiness 兜底），不跑 V10 —— 覆盖"全新部署直跑扫描"
        new InitJob().run(spark, platformConfig, Args.parse(new String[]{"--job", LakeJobs.INIT}));
        // 造两天落地区夹具（昨天 + 今天）
        new FixtureSourceJob().run(spark, platformConfig, Args.parse(new String[]{"--days", "2"}));
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    /** 读取一张表的最新一行；多次扫描时按 checked_ms 取最新，与读侧语义一致 */
    private Row latest(
            String source,
            LocalDate date,
            String checkKind) {
        return spark.sql("SELECT * FROM " + readiness.fqn()
                        + " WHERE source = '" + source + "' AND logical_date = date'" + date + "'"
                        + " AND check_kind = '" + checkKind + "'"
                        + " ORDER BY checked_ms DESC LIMIT 1")
                .head();
    }

    @Test
    void 新仓库直跑扫描写入窗口行() throws Exception {
        Args scan = Args.parse(new String[]{
                "--job", LakeJobs.READINESS_SCAN, "--days", "5", "--run-id", "scan-round-1"});
        new ReadinessScanJob().run(spark, platformConfig, scan);

        // 行数 = --days（不是目录数）：缺目录的哪天也要有行，否则 NO_DATA 与 UNKNOWN 分不开
        for (int i = 0; i < 5; i++) {
            LocalDate day = today.minusDays(i);
            Row row = latest("orders", day, ReadinessWriter.CHECK_KIND_INVENTORY);
            assertNotNull(row, "窗口内每一天都应有 INVENTORY 行，缺的是 " + day);
            assertEquals("scan-round-1", row.getAs("run_id"), "同一批扫描应带同一个 run_id");
            boolean hasFixture = day.equals(today) || day.equals(today.minusDays(1));
            if (hasFixture) {
                assertTrue((Boolean) row.getAs("ready"), day + " 有夹具应就绪");
                assertTrue(((Number) row.getAs("file_count")).longValue() > 0,
                        day + " 有夹具就有文件数");
                assertTrue(((Number) row.getAs("bytes")).longValue() > 0, day + " bytes 应为正数");
                assertNotNull(row.getAs("arrived_ms"), day + " 有文件就有到达时刻");
                // fixture 生成器按入湖契约写 _SUCCESS（多在最后）：到达时刻取它的 mtime
                assertEquals("SUCCESS_MARKER", row.getAs("arrival_basis"),
                        day + " fixture 带 _SUCCESS，应为 SUCCESS_MARKER");
            } else {
                assertFalse((Boolean) row.getAs("ready"), day + " 无夹具应不就绪");
                assertEquals(0L, ((Number) row.getAs("file_count")).longValue(),
                        day + " 缺目录 file_count 应为 0");
                assertTrue(((String) row.getAs("reason")).startsWith("落地分区不存在"),
                        day + " 缺目录 reason 应为落地分区不存在");
            }
        }
        // 一批库存一次 append 落地：同一次扫描的行必须共享同一个 checked_ms（逐行写会 92 次提交，
        // 中断还会留下半批库存；读侧「每天最新」也失去了「这批是哪次扫的」这个判据）
        assertEquals(1L, scalar("SELECT count(DISTINCT checked_ms) FROM " + readiness.fqn()
                        + " WHERE run_id = 'scan-round-1'"),
                "一次扫描的全部行应共享一个 checked_ms");
    }

    private long scalar(String sql) {
        return ((Number) spark.sql(sql).head().get(0)).longValue();
    }

    @Test
    void 到达时刻取SUCCESS标记mtime而非最新parquet() throws Exception {
        // 固定两个候选：_SUCCESS 的 mtime 较早，最新 parquet 的 mtime 更晚。
        // 按设计契约，到达时刻必须取 _SUCCESS（入湖完成信号），而不是最新数据文件。
        Path dayDir = java.nio.file.Paths.get(
                System.getProperty("platform.ingest.source.uri"), "dt=" + today);
        long successMs = 1_600_000_000_000L;
        long parquetMs = 1_700_000_000_000L;
        java.util.function.Consumer<String> setMtime = name -> {
            try (var files = java.nio.file.Files.list(dayDir)) {
                for (Path filePath : files.toList()) {
                    String fileName = filePath.getFileName().toString();
                    boolean target = "_SUCCESS".equals(name) ? "_SUCCESS".equals(fileName)
                            : fileName.endsWith(".parquet");
                    if (!target) {
                        continue;
                    }
                    // 用 java.io.File.setLastModified（utimes）而不是 Files.setLastModifiedTime
                    // （utimensat）：后者在受限沙箱/只读挂载下会被拦成 EPERM，而本用例只想改时间戳，
                    // 不需要走带符号链接策略的那条路径。
                    long targetMs = "_SUCCESS".equals(name) ? successMs : parquetMs;
                    if (!filePath.toFile().setLastModified(targetMs)) {
                        throw new IllegalStateException("改 mtime 失败: " + filePath);
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };
        setMtime.accept("_SUCCESS");
        setMtime.accept("parquet");
        assertTrue(java.nio.file.Files.list(dayDir).anyMatch(file ->
                file.getFileName().toString().equals("_SUCCESS")), "fixture 应带 _SUCCESS");

        Args scan = Args.parse(new String[]{
                "--job", LakeJobs.READINESS_SCAN, "--days", "1", "--run-id", "scan-mtime"});
        new ReadinessScanJob().run(spark, platformConfig, scan);

        Row row = latest("orders", today, ReadinessWriter.CHECK_KIND_INVENTORY);
        assertEquals(successMs, ((Number) row.getAs("arrived_ms")).longValue(),
                "到达时刻必须取 _SUCCESS 的 mtime，而不是更新的 parquet");
        assertEquals("SUCCESS_MARKER", row.getAs("arrival_basis"));
    }

    @Test
    void 闸门行不携带库存字段且库存行不被闸门误读() throws Exception {
        // 先发一个 GATE 行（某一天），再跑一次库存扫描让 INVENTORY 行更新更晚
        Args gate = Args.parse(new String[]{
                "--job", LakeJobs.READINESS, "--logical-date", today.toString(), "--run-id", "gate-a"});
        new ReadinessJob().run(spark, platformConfig, gate);

        Args scan = Args.parse(new String[]{
                "--job", LakeJobs.READINESS_SCAN, "--days", "3", "--run-id", "scan-b"});
        new ReadinessScanJob().run(spark, platformConfig, scan);

        // GATE 行显式 check_kind='GATE'，三个库存列必须为 NULL
        Row gateRow = latest("orders", today, ReadinessWriter.CHECK_KIND_GATE);
        assertNotNull(gateRow, "GATE 行应存在");
        assertEquals(ReadinessWriter.CHECK_KIND_GATE, gateRow.getAs("check_kind"));
        assertTrue(gateRow.isNullAt(gateRow.fieldIndex("bytes")), "闸门行不应携带 bytes");
        assertTrue(gateRow.isNullAt(gateRow.fieldIndex("arrived_ms")), "闸门行不应携带 arrived_ms");
        assertTrue(gateRow.isNullAt(gateRow.fieldIndex("arrival_basis")), "闸门行不应携带 arrival_basis");

        // 库存行与闸门行分轨：都存在，互不覆盖
        Row invRow = latest("orders", today, ReadinessWriter.CHECK_KIND_INVENTORY);
        assertNotNull(invRow, "库存行应存在");
        assertEquals(ReadinessWriter.CHECK_KIND_INVENTORY, invRow.getAs("check_kind"));
    }
}
