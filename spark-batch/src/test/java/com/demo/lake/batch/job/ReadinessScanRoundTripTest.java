package com.demo.lake.batch.job;

import com.demo.lake.batch.SparkSessionFactory;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RetryableJobException;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.catalog.TableRef;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * readiness-scan（INVENTORY 库存扫描）的端到端回归：
 *
 * <ul>
 *   <li>新仓库 init 后直跑扫描不炸（基表 DDL 已带四列，覆盖"第一次部署"路径）；</li>
 *   <li>窗口内写入 {@code --days} 行，缺目录的那几天也写 {@code ready=false}；</li>
 *   <li>有数据的目录 {@code bytes > 0}、{@code arrived_ms} 非空、{@code arrival_basis} 与
 *       {@code _SUCCESS} 的有无一致；</li>
 *   <li>GATE 行不携带库存字段，且库存行再新也改变不了闸门结论（check_kind 分轨）；</li>
 *   <li><b>失败路径（§5.6）</b>：单目录读失败只影响该天（其余天照常、窗口行数不变）；根目录不存在 /
 *       整窗都列不出来 → {@code RetryableJobException}，且不留半批库存；</li>
 *   <li>列文件是<b>递归</b>的，与 {@code ingest} 的读取口径一致（§5.2）。</li>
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

    @Test
    void 嵌套子目录里的parquet与ingest同口径计入() throws Exception {
        // §5.2：`files` 不是"只列 dt=/ 这一层"，而是递归——ingest 就是 listFiles(dir, true)。
        // 落地区一旦多一层子目录（上游重分区、手工补投都可能），非递归会让页面报 file_count=0 /
        // 未就绪，而管道照常入湖；这条用例把这个口径钉住。
        Path dayDir = fixtureRoot().resolve("dt=" + today);
        Path nested = dayDir.resolve("nested");
        Files.createDirectories(nested);
        Path copy = Files.copy(firstParquet(dayDir), nested.resolve("part-nested.parquet"));
        try {
            new ReadinessScanJob().run(spark, platformConfig, Args.parse(new String[]{
                    "--job", LakeJobs.READINESS_SCAN, "--days", "1", "--run-id", "scan-nested"}));

            Row row = latest("orders", today, ReadinessWriter.CHECK_KIND_INVENTORY);
            long counted = ((Number) row.getAs("file_count")).longValue();
            assertEquals(countParquet(dayDir), counted,
                    "库存的 file_count 必须等于 ingest 会读到的 parquet 数（递归到底）");
            assertTrue(counted >= 2, "至少原文件 + 嵌套副本");
            assertTrue((Boolean) row.getAs("ready"), "嵌套文件也算数据，应为就绪");
        } finally {
            Files.deleteIfExists(copy);
            Files.deleteIfExists(nested);
        }
    }

    @Test
    void 单个目录读失败只影响该天() throws Exception {
        // §5.6：一次扫描不该因为一天读不了就丢掉窗口里其余的天。
        // 用 chmod 000 造真实的 AccessDenied（不是 mock）：exists 由父目录 stat 得到 true，
        // 列目录才会抛 AccessDeniedException。
        LocalDate broken = today.minusDays(3);
        Path brokenDir = fixtureRoot().resolve("dt=" + broken);
        Files.createDirectories(brokenDir);
        Files.copy(firstParquet(fixtureRoot().resolve("dt=" + today)),
                brokenDir.resolve("part-0.parquet"));
        Files.setPosixFilePermissions(brokenDir, PosixFilePermissions.fromString("---------"));
        try {
            // 不抛：其余 4 天仍然落库
            new ReadinessScanJob().run(spark, platformConfig, Args.parse(new String[]{
                    "--job", LakeJobs.READINESS_SCAN, "--days", "5", "--run-id", "scan-partial"}));

            Row brokenRow = latest("orders", broken, ReadinessWriter.CHECK_KIND_INVENTORY);
            assertNotNull(brokenRow, "坏目录也要留一行，否则页面上它变成「未扫描」");
            assertFalse((Boolean) brokenRow.getAs("ready"), "读不到文件不能判就绪");
            assertTrue(((String) brokenRow.getAs("reason")).startsWith("读取落地区失败"),
                    "原因要与「落地分区不存在」区分开: " + brokenRow.getAs("reason"));
            assertEquals(0L, ((Number) brokenRow.getAs("file_count")).longValue(),
                    "读不到时不能拿 0 个文件冒充「确实没有文件」");
            assertTrue(brokenRow.isNullAt(brokenRow.fieldIndex("bytes")),
                    "读不到就不知道字节数，必须 NULL");

            Row okRow = latest("orders", today, ReadinessWriter.CHECK_KIND_INVENTORY);
            assertTrue((Boolean) okRow.getAs("ready"), "同一次扫描里其余的天必须照常判定");
            assertEquals(5L, scalar("SELECT count(*) FROM " + readiness.fqn()
                    + " WHERE run_id = 'scan-partial'"), "窗口仍是 --days 行，坏一天不少行");
        } finally {
            Files.setPosixFilePermissions(brokenDir, PosixFilePermissions.fromString("rwxr-xr-x"));
            deleteRecursively(brokenDir);
        }
    }

    @Test
    void 根目录不存在按落地区不可达失败而不是写整窗无数据() throws Exception {
        // 路径配错/挂载没挂上时 exists(子目录) 一律安静返回 false，逐天判定会写出整窗 NO_DATA，
        // 页面显示成「上游 92 天都没投」——这比作业失败更难排查（§5.6）。
        Args scan = Args.parse(new String[]{
                "--job", LakeJobs.READINESS_SCAN, "--days", "3",
                "--ingest-source", tempDir.resolve("fixtures/missing-orders").toString(),
                "--run-id", "scan-missing-root"});

        RetryableJobException failure = assertThrows(RetryableJobException.class,
                () -> new ReadinessScanJob().run(spark, platformConfig, scan));

        assertTrue(failure.getMessage().contains("根目录不存在"),
                "失败原因要指向落地区不可达: " + failure.getMessage());
        assertEquals(0L, scalar("SELECT count(*) FROM " + readiness.fqn()
                + " WHERE run_id = 'scan-missing-root'"), "不可达时一行都不写");
    }

    @Test
    void 整窗目录都列不出来时作业失败() throws Exception {
        // 本地 file:// 表达不了「目录在、但列不出来」：java.io.File 在权限不足时只返回 false，
        // 于是表现得像「上游没投」。HDFS/S3 的 listStatus 才会抛 AccessDenied，所以这里注入一个
        // 文件系统来模拟它——否则「整窗读不到判失败」这段逻辑在测试里永远走不到（§5.6）。
        ReadinessScanJob job = new ReadinessScanJob() {
            @Override
            FileSystem fileSystem(
                    SparkSession session,
                    org.apache.hadoop.fs.Path root) {
                return new UnlistableFileSystem();
            }
        };
        Args scan = Args.parse(new String[]{
                "--job", LakeJobs.READINESS_SCAN, "--days", "3", "--run-id", "scan-unreadable-root"});

        RetryableJobException failure = assertThrows(RetryableJobException.class,
                () -> job.run(spark, platformConfig, scan));

        assertTrue(failure.getMessage().contains("整窗读取失败"),
                "整窗读不到要判作业失败: " + failure.getMessage());
        assertEquals(0L, scalar("SELECT count(*) FROM " + readiness.fqn()
                + " WHERE run_id = 'scan-unreadable-root'"), "失败的一批不留半批库存");
    }

    /** 根目录与每个分区都"存在"，但只要列目录就抛错——模拟 HDFS/S3 上目录不可读。 */
    private static final class UnlistableFileSystem extends LocalFileSystem {

        @Override
        public boolean exists(org.apache.hadoop.fs.Path path) {
            return true;
        }

        @Override
        public RemoteIterator<LocatedFileStatus> listFiles(
                org.apache.hadoop.fs.Path path,
                boolean recursive) throws IOException {
            throw new IOException("模拟 HDFS 403：目录在但列不出来");
        }
    }

    private Path fixtureRoot() {
        return java.nio.file.Paths.get(System.getProperty("platform.ingest.source.uri"));
    }

    private static Path firstParquet(Path dayDir) throws IOException {
        try (Stream<Path> files = Files.list(dayDir)) {
            return files.filter(file -> file.getFileName().toString().endsWith(".parquet"))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("夹具目录里没有 parquet: " + dayDir));
        }
    }

    /** 落地区真实存在的 parquet 数（递归），用于和库存的 file_count 对账 */
    private static long countParquet(Path dayDir) throws IOException {
        try (Stream<Path> files = Files.walk(dayDir)) {
            return files.filter(Files::isRegularFile)
                    .map(file -> file.getFileName().toString())
                    .filter(name -> name.endsWith(".parquet") && !name.startsWith("_"))
                    .count();
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            List<Path> ordered = paths.sorted(Comparator.reverseOrder()).toList();
            for (Path path : ordered) {
                Files.deleteIfExists(path);
            }
        }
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
