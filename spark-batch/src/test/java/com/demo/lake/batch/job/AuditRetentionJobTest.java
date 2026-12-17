package com.demo.lake.batch.job;

import com.demo.lake.common.audit.AuditChainHash;
import com.demo.lake.common.batch.BlockingJobException;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * audit-retention（G04_DESIGN §3.7.5）：唯一合法的审计事件删除路径。
 *
 * <p>在 H2 内存库上跑真实 SQL（建表 DDL 与 lake-service 的 {@code 51_audit_events.sql} 同形）：
 * 覆盖审批防门、dry-run 不删、legal_hold 永不删、分批删除后先写 {@code audit.purged}
 * 再删、证据行自身的哈希链可校验、以及「删前缀 + 证据行」对齐后剩余链仍然连续。</p>
 */
class AuditRetentionJobTest {

    private static final String DDL = """
            CREATE SCHEMA IF NOT EXISTS lake_audit;
            CREATE TABLE lake_audit.events (
              event_id VARCHAR(36) PRIMARY KEY,
              chain_id VARCHAR(64) NOT NULL,
              seq BIGINT NOT NULL,
              at_ms BIGINT NOT NULL,
              event VARCHAR(96) NOT NULL,
              actor VARCHAR(200) NOT NULL,
              roles VARCHAR(200),
              client_ip VARCHAR(64),
              request_id VARCHAR(64),
              outcome VARCHAR(24),
              sql_fp VARCHAR(32),
              fields_json TEXT,
              instance_id VARCHAR(64),
              prev_hash VARCHAR(64),
              hash VARCHAR(64),
              legal_hold BOOLEAN NOT NULL DEFAULT FALSE,
              CONSTRAINT uk_audit_events_chain_seq UNIQUE (chain_id, seq)
            )
            """;

    private String url;

    @BeforeEach
    void setUpDatabase() throws SQLException {
        url = "jdbc:h2:mem:audit_retention_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             Statement statement = connection.createStatement()) {
            statement.execute(DDL);
        }
    }

    @AfterEach
    void clearProperties() {
        System.clearProperty("platform.audit-db.url");
        System.clearProperty("platform.audit-db.user");
        System.clearProperty("platform.audit-db.password");
        System.clearProperty("platform.audit.event-retention-days");
    }

    private PlatformConfig config(boolean withPassword) {
        System.setProperty("platform.audit-db.url", url);
        System.setProperty("platform.audit-db.user", "sa");
        if (withPassword) {
            System.setProperty("platform.audit-db.password", "test-secret");
        } else {
            System.clearProperty("platform.audit-db.password");
        }
        return PlatformConfig.load();
    }

    @Test
    void execute没有审批被拒() {
        BlockingJobException error = assertThrows(BlockingJobException.class,
                () -> new AuditRetentionJob().run(null, config(false),
                        Args.parse(new String[]{"--job", "audit-retention", "--execute"})));

        assertTrue(error.getMessage().contains("--approval"), error.getMessage());
    }

    @Test
    void 保留天数必须为正() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> new AuditRetentionJob().run(null, config(false),
                        Args.parse(new String[]{"--job", "audit-retention", "--retention-days", "0"})));

        assertTrue(error.getMessage().contains("必须为正整数"), error.getMessage());
    }

    @Test
    void 缺少维护账号密码时明确报错() {
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> new AuditRetentionJob().run(null, config(false),
                        Args.parse(new String[]{"--job", "audit-retention", "--execute", "--approval", "OPS-9"})));

        assertTrue(error.getMessage().contains("platform.audit-db.password"), error.getMessage());
    }

    @Test
    void dryRun只统计不删也不写证据() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        seedChain("chain-a", 3, old, false);
        seedChain("chain-b", 2, old, true);

        new AuditRetentionJob().run(null, config(true),
                Args.parse(new String[]{"--job", "audit-retention", "--retention-days", "180"}));

        assertEquals(5, count("SELECT COUNT(*) FROM lake_audit.events"));
        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE event = 'audit.purged'"));
    }

    @Test
    void execute删除到期事件写证据并保留legalHold() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        Map<Long, String> chainAHashBySeq = seedChain("chain-a", 3, old, false);
        seedChain("chain-b", 2, old, true);
        // 新鲜事件不该被删
        seedChain("chain-fresh", 2, now - 86_400_000L, false);

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-1",
                "--retention-days", "180", "--run-id", "run-audit-purge-1"}));

        // chain-a 到期且非保全 → 全删；chain-b 保全 → 全留；chain-fresh 未到期 → 全留
        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-a'"));
        assertEquals(2, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-b'"));
        assertEquals(2, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-fresh'"));

        List<Map<String, String>> markers = markersOf("chain-a");
        assertEquals(1, markers.size());
        Map<String, String> marker = markers.get(0);
        assertEquals("3", marker.get("last_seq"));
        assertEquals(chainAHashBySeq.get(3L), marker.get("last_hash"));
        assertEquals("3", marker.get("rows"));
        assertEquals("OPS-2026-1", marker.get("approval"));
        assertEquals("180", marker.get("retention_days"));
        assertEquals("run-audit-purge-1", marker.get("run_id"));
        assertTrue(markersOf("chain-b").isEmpty(), "保全行没删就不该有证据");

        // 证据行自成一条哈希链，能被同一个算法验过
        List<Map<String, Object>> evidence = rows("retention-run-audit-purge-1");
        assertEquals(1, evidence.size());
        Map<String, Object> row = evidence.get(0);
        assertEquals("audit.purged", row.get("event"));
        assertEquals(1L, row.get("seq"));
        assertEquals(AuditChainHash.GENESIS_HASH, row.get("prev_hash"));
        assertEquals(expectedHash(row), row.get("hash"));
    }

    @Test
    void 分批删除后剩余链可用证据对齐校验() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        long fresh = now - 86_400_000L;
        // chain-a：seq 1..3 到期，seq 4..5 未到期；batch-size=2 会拆成两批（2 + 1）
        Map<Long, String> hashes = new LinkedHashMap<>();
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret")) {
            String prev = AuditChainHash.GENESIS_HASH;
            for (int seq = 1; seq <= 5; seq++) {
                long atMs = seq <= 3 ? old + seq : fresh + seq;
                String hash = insertEvent(connection, "chain-a", seq, atMs, false, prev);
                hashes.put((long) seq, hash);
                prev = hash;
            }
        }

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-2",
                "--retention-days", "180", "--batch-size", "2", "--run-id", "run-audit-purge-2"}));

        assertEquals(List.of(4L, 5L), seqsOf("chain-a"));
        List<Map<String, String>> markers = markersOf("chain-a");
        assertEquals(2, markers.size(), "两批各写一条证据");
        assertEquals("2", markers.get(0).get("last_seq"));
        assertEquals(hashes.get(2L), markers.get(0).get("last_hash"));
        assertEquals("3", markers.get(1).get("last_seq"));
        assertEquals(hashes.get(3L), markers.get(1).get("last_hash"));

        // 模拟 lake-service 的校验：窗口首条的 prev_hash 用证据里最大 last_seq 的 last_hash 对齐
        Map<String, Object> firstRetained = rows("chain-a").get(0);
        assertEquals("3", lastBoundarySeq("chain-a"));
        assertEquals(hashes.get(3L), firstRetained.get("prev_hash"));
        assertTrue(AuditChainHash.GENESIS_HASH.equals(firstRetained.get("prev_hash")) == false,
                "首条 prev_hash 指向已删的行，必须靠证据对齐才不报断链");
    }

    @Test
    void 超长runId截断后哈希仍一致且重跑续写证据链() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        seedChain("chain-long", 2, old, false);
        String longRunId = "r".repeat(100);

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-LONG",
                "--retention-days", "180", "--run-id", longRunId}));

        String effectiveRunId = longRunId.substring(0, 64);
        String chainId = ("retention-" + effectiveRunId).substring(0, 64);
        List<Map<String, Object>> evidence = rows(chainId);
        assertEquals(1, evidence.size());
        Map<String, Object> row = evidence.get(0);
        assertEquals(effectiveRunId, row.get("request_id"));
        assertEquals(expectedHash(row), row.get("hash"));

        // 同 run-id 重跑：不能撞 (chain_id, seq)，应续成 seq=2 并指向上一行 hash
        seedChain("chain-long-2", 2, old, false);
        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-LONG-2",
                "--retention-days", "180", "--run-id", longRunId}));
        List<Map<String, Object>> rerunEvidence = rows(chainId);
        assertEquals(2, rerunEvidence.size());
        assertEquals(2L, rerunEvidence.get(1).get("seq"));
        assertEquals(rerunEvidence.get(0).get("hash"), rerunEvidence.get(1).get("prev_hash"));
        assertEquals(expectedHash(rerunEvidence.get(1)), rerunEvidence.get(1).get("hash"));
    }

    @Test
    void 保留天数读取共享配置platformAuditEventRetentionDays() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        seedChain("chain-config", 2, old, false);
        System.setProperty("platform.audit.event-retention-days", "365");
        try {
            new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                    "--job", "audit-retention", "--execute", "--approval", "OPS-2026-CFG"}));
            assertEquals(2, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-config'"));
        } finally {
            System.clearProperty("platform.audit.event-retention-days");
        }
    }

    @Test
    void 极小保留期下新写的证据行不会被同一次清理删掉() throws SQLException {
        // 证据行的 at_ms 是清理时刻；把保留期设到极小（1 天）也不会删到刚刚写下的证据
        long now = System.currentTimeMillis();
        seedChain("chain-old", 1, now - 10L * 86_400_000L, false);

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-3",
                "--retention-days", "1", "--run-id", "run-audit-purge-3"}));

        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-old'"));
        assertEquals(1, count("SELECT COUNT(*) FROM lake_audit.events WHERE event = 'audit.purged'"));
    }

    @Test
    void legalHold夹在链中间时整链跳过避免链内缺口() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret")) {
            String prev = AuditChainHash.GENESIS_HASH;
            for (int seq = 1; seq <= 3; seq++) {
                prev = insertEvent(connection, "chain-mixed", seq, old + seq, seq == 2, prev);
            }
        }
        seedChain("chain-due", 2, old, false);

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-HOLD",
                "--retention-days", "180", "--run-id", "run-audit-purge-hold"}));

        // 保全行前后的到期行也不能删，否则 verify 会在链中间报 seq-gap / prev-hash-mismatch
        assertEquals(List.of(1L, 2L, 3L), seqsOf("chain-mixed"));
        assertTrue(markersOf("chain-mixed").isEmpty());
        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-due'"));
        assertEquals(1, markersOf("chain-due").size());
    }

    @Test
    void 删除失败时同批证据行回滚不留下假证据() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 200L * 86_400_000L;
        seedChain("chain-fail", 2, old, false);
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE USER maint PASSWORD 'maint-secret'");
            statement.execute("GRANT SELECT, INSERT ON lake_audit.events TO maint");
        }
        System.setProperty("platform.audit-db.url", url);
        System.setProperty("platform.audit-db.user", "maint");
        System.setProperty("platform.audit-db.password", "maint-secret");

        assertThrows(IllegalStateException.class, () -> new AuditRetentionJob().run(null, PlatformConfig.load(),
                Args.parse(new String[]{"--job", "audit-retention", "--execute",
                        "--approval", "OPS-2026-ROLLBACK", "--retention-days", "180",
                        "--run-id", "run-audit-purge-rollback"})));

        assertEquals(2, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-fail'"));
        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE event = 'audit.purged'"));
    }

    @Test
    void 旧证据行不会被后续保留期清理删除() throws SQLException {
        long now = System.currentTimeMillis();
        long old = now - 400L * 86_400_000L;
        seedChain("chain-old", 1, old, false);
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             PreparedStatement statement = connection.prepareStatement(
                     "INSERT INTO lake_audit.events (event_id, chain_id, seq, at_ms, event, actor, roles, "
                             + "client_ip, request_id, outcome, sql_fp, fields_json, instance_id, prev_hash, hash, "
                             + "legal_hold) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            statement.setString(1, "old-marker");
            statement.setString(2, "retention-old-run");
            statement.setLong(3, 1L);
            statement.setLong(4, old);
            statement.setString(5, AuditRetentionJob.PURGED_EVENT);
            statement.setString(6, "audit-retention");
            statement.setString(7, null);
            statement.setString(8, null);
            statement.setString(9, "old-run");
            statement.setString(10, "success");
            statement.setString(11, null);
            statement.setString(12, "{}");
            statement.setString(13, "test-host-1");
            statement.setString(14, AuditChainHash.GENESIS_HASH);
            statement.setString(15, "legacy-hash");
            statement.setBoolean(16, false);
            statement.executeUpdate();
        }

        new AuditRetentionJob().run(null, config(true), Args.parse(new String[]{
                "--job", "audit-retention", "--execute", "--approval", "OPS-2026-MARKER",
                "--retention-days", "180", "--run-id", "run-audit-purge-old"}));

        assertEquals(0, count("SELECT COUNT(*) FROM lake_audit.events WHERE chain_id = 'chain-old'"));
        assertEquals(1, count("SELECT COUNT(*) FROM lake_audit.events WHERE event_id = 'old-marker'"));
        assertEquals(1, count("SELECT COUNT(*) FROM lake_audit.events "
                + "WHERE chain_id = 'retention-run-audit-purge-old'"));
    }

    private Map<Long, String> seedChain(
            String chainId,
            int rows,
            long atMs,
            boolean legalHold) {
        Map<Long, String> hashes = new LinkedHashMap<>();
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret")) {
            String prev = AuditChainHash.GENESIS_HASH;
            for (int seq = 1; seq <= rows; seq++) {
                String hash = insertEvent(connection, chainId, seq, atMs + seq, legalHold, prev);
                hashes.put((long) seq, hash);
                prev = hash;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return hashes;
    }

    /** 插入一条真实哈希链事件（与 lake-service 写入的 canonical 规则一致） */
    private String insertEvent(
            Connection connection,
            String chainId,
            long seq,
            long atMs,
            boolean legalHold,
            String prevHash) throws SQLException {
        String eventId = UUID.randomUUID().toString();
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("event_id", eventId);
        fields.put("seq", String.valueOf(seq));
        fields.put("chain_id", chainId);
        String fieldsJson = AuditChainHash.canonicalJson(fields);
        String canonical = AuditChainHash.canonical(eventId, chainId, seq, atMs, "table.query",
                "alice", "ANALYST", "10.0.0.7", "req-" + seq, "success", null, fieldsJson,
                "test-host-1", legalHold, prevHash);
        String hash = AuditChainHash.hash(canonical);
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO lake_audit.events (event_id, chain_id, seq, at_ms, event, actor, roles, "
                        + "client_ip, request_id, outcome, sql_fp, fields_json, instance_id, prev_hash, hash, "
                        + "legal_hold) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            statement.setString(1, eventId);
            statement.setString(2, chainId);
            statement.setLong(3, seq);
            statement.setLong(4, atMs);
            statement.setString(5, "table.query");
            statement.setString(6, "alice");
            statement.setString(7, "ANALYST");
            statement.setString(8, "10.0.0.7");
            statement.setString(9, "req-" + seq);
            statement.setString(10, "success");
            statement.setString(11, null);
            statement.setString(12, fieldsJson);
            statement.setString(13, "test-host-1");
            statement.setString(14, prevHash);
            statement.setString(15, hash);
            statement.setBoolean(16, legalHold);
            statement.executeUpdate();
        }
        return hash;
    }

    private String expectedHash(Map<String, Object> row) {
        String canonical = AuditChainHash.canonical(
                String.valueOf(row.get("event_id")),
                String.valueOf(row.get("chain_id")),
                ((Number) row.get("seq")).longValue(),
                ((Number) row.get("at_ms")).longValue(),
                String.valueOf(row.get("event")),
                String.valueOf(row.get("actor")),
                (String) row.get("roles"),
                (String) row.get("client_ip"),
                (String) row.get("request_id"),
                (String) row.get("outcome"),
                (String) row.get("sql_fp"),
                (String) row.get("fields_json"),
                (String) row.get("instance_id"),
                Boolean.TRUE.equals(row.get("legal_hold")),
                (String) row.get("prev_hash"));
        return AuditChainHash.hash(canonical);
    }

    private long count(String sql) throws SQLException {
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private List<Long> seqsOf(String chainId) throws SQLException {
        List<Long> seqs = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT seq FROM lake_audit.events WHERE chain_id = ? ORDER BY seq")) {
            statement.setString(1, chainId);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    seqs.add(rs.getLong(1));
                }
            }
        }
        return seqs;
    }

    private String lastBoundarySeq(String chainId) throws SQLException {
        List<Map<String, String>> markers = markersOf(chainId);
        String maxSeq = null;
        long maxValue = Long.MIN_VALUE;
        for (Map<String, String> marker : markers) {
            long value = Long.parseLong(marker.get("last_seq"));
            if (value > maxValue) {
                maxValue = value;
                maxSeq = marker.get("last_seq");
            }
        }
        return maxSeq;
    }

    private List<Map<String, String>> markersOf(String purgedChainId) throws SQLException {
        List<Map<String, String>> markers = new ArrayList<>();
        for (Map<String, Object> row : rows(null)) {
            if (!"audit.purged".equals(row.get("event"))) {
                continue;
            }
            Map<String, String> fields = parseFields((String) row.get("fields_json"));
            if (purgedChainId.equals(fields.get("chain_id"))) {
                markers.add(fields);
            }
        }
        return markers;
    }

    private List<Map<String, Object>> rows(String chainId) throws SQLException {
        String sql = chainId == null
                ? "SELECT * FROM lake_audit.events ORDER BY at_ms, event_id"
                : "SELECT * FROM lake_audit.events WHERE chain_id = ? ORDER BY seq";
        List<Map<String, Object>> result = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(url, "sa", "test-secret");
             PreparedStatement statement = connection.prepareStatement(sql)) {
            if (chainId != null) {
                statement.setString(1, chainId);
            }
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new HashMap<>();
                    for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                        String column = rs.getMetaData().getColumnLabel(i).toLowerCase();
                        row.put(column, rs.getObject(i));
                    }
                    result.add(row);
                }
            }
        }
        return result;
    }

    /** 测试侧极简扁平 JSON 解析（fields_json 的值里不会有转义引号，够用） */
    private static Map<String, String> parseFields(String json) {
        Map<String, String> fields = new LinkedHashMap<>();
        if (json == null || json.length() < 2) {
            return fields;
        }
        String body = json.substring(1, json.length() - 1);
        for (String pair : body.split(",")) {
            int colon = pair.indexOf(':');
            if (colon < 0) {
                continue;
            }
            fields.put(unquote(pair.substring(0, colon)), unquote(pair.substring(colon + 1)));
        }
        return fields;
    }

    private static String unquote(String text) {
        String trimmed = text.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed;
    }

    /** 批处理侧也只有一个口子能删审计事件：除 AuditRetentionJob 外禁止出现删 lake_audit 的 SQL */
    @Test
    void 批处理里只有AuditRetentionJob能删审计事件() throws IOException {
        Path root = repositoryRoot();
        Pattern deletePattern = Pattern.compile("(?is)\\bdelete\\s+from\\s+lake_audit\\.");
        List<String> offenders = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(root.resolve("spark-batch/src/main/java"))) {
            for (Path file : walk.filter(path -> path.toString().endsWith(".java")).toList()) {
                String code = Files.readString(file, StandardCharsets.UTF_8)
                        .replaceAll("(?s)/\\*.*?\\*/", " ")
                        .replaceAll("(?m)//.*$", " ");
                if (deletePattern.matcher(code).find()
                        && !file.getFileName().toString().equals("AuditRetentionJob.java")) {
                    offenders.add(root.relativize(file).toString());
                }
            }
        }
        assertTrue(offenders.isEmpty(), "只有 AuditRetentionJob 能删审计事件（且用维护账号）: " + offenders);
        assertTrue(Files.exists(root.resolve("platform-common/src/main/java/com/demo/lake/common/audit/AuditChainHash.java")),
                "哈希算法必须在 platform-common 共用，两侧不能各写一份");
        assertEquals("audit-retention", new AuditRetentionJob().name());
    }

    private static Path repositoryRoot() {
        Path current = Paths.get("").toAbsolutePath();
        while (current != null) {
            if (Files.isDirectory(current.resolve("lake-service/src/main/java"))
                    && Files.isDirectory(current.resolve("platform-common"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("找不到仓库根（需要同时看到 lake-service 与 platform-common）");
    }
}
