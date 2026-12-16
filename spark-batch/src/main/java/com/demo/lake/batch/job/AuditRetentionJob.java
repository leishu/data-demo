package com.demo.lake.batch.job;

import com.demo.lake.batch.BackupFreshnessGuard;
import com.demo.lake.batch.LakeJob;
import com.demo.lake.common.audit.AuditChainHash;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunIds;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.apache.spark.sql.SparkSession;

import java.net.InetAddress;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 审计事件保留期清理（G04_DESIGN §3.7.5 / §3.8.6）：唯一合法的删除审计事件路径。
 *
 * <p>为什么在 spark-batch 而不是 lake-service：服务侧应用账号 {@code lake_audit_app} 在
 * {@code lake_audit.events} 上没有 DELETE（append-only 是权限问题，不是代码约定）。
 * 清理用独立维护账号 {@code lake_audit_maintenance}（{@code platform.audit-db.*}），
 * 与写入账号分离。</p>
 *
 * <p>纪律：</p>
 * <ul>
 *   <li>默认 dry-run：只统计待删/受保全的行数，不改库；</li>
 *   <li>{@code --execute} 必须带 {@code --approval <ticket>}（破坏性操作防门，缺了退出码 4）；</li>
 *   <li>{@code legal_hold = TRUE} 的行永不被删（SQL 里显式过滤，不信调用方）；</li>
 *   <li>每批先写 {@code audit.purged} 证据事件（记录被删区间的最后一条 {@code (seq, hash)}、
 *       条数、审批号、保留期），再删——删完才知道删了什么就晚了；</li>
 *   <li>分批删：{@code DELETE ... WHERE event_id IN (主键子查询)}，H2 单测与 Postgres 写法一致；</li>
 *   <li>不碰锚点、不碰 {@code query_text}、不做「修复链」。</li>
 * </ul>
 *
 * <p>链对齐：删掉链的前缀后，剩下第一条的 {@code prev_hash} 指向已不存在的行；
 * {@code audit.purged} 里保存的 {@code (last_seq, last_hash)} 就是给校验用的边界
 * （{@code AuditChainService} 先查库、查不到再按这条记录对齐），否则「按保留期删旧数据」
 * 会被误判成「有人删了证据」。</p>
 */
public class AuditRetentionJob implements LakeJob {

    /** 保留期默认 180 天（G04_DESIGN §3.8.6）；可用 platform.audit.event-retention-days 或 --retention-days 覆盖 */
    static final int DEFAULT_RETENTION_DAYS = 180;
    static final int DEFAULT_BATCH_SIZE = 1000;
    static final String RETENTION_DAYS_CONFIG = "platform.audit.event-retention-days";
    static final String PURGED_EVENT = "audit.purged";

    private static final int MAX_RUN_ID_LENGTH = 64;
    private static final String TABLE = "lake_audit.events";
    private static final String COLUMNS = "event_id, chain_id, seq, at_ms, event, actor, roles, client_ip, "
            + "request_id, outcome, sql_fp, fields_json, instance_id, prev_hash, hash, legal_hold";
    private static final String COUNT_DUE =
            "SELECT COUNT(*) FROM " + TABLE + " WHERE at_ms < ? AND legal_hold = FALSE";
    private static final String COUNT_HELD =
            "SELECT COUNT(*) FROM " + TABLE + " WHERE at_ms < ? AND legal_hold = TRUE";
    private static final String SELECT_BATCH = "SELECT event_id, chain_id, seq, hash FROM " + TABLE
            + " WHERE at_ms < ? AND legal_hold = FALSE ORDER BY at_ms, event_id LIMIT ?";
    private static final String DELETE_BATCH = "DELETE FROM " + TABLE
            + " WHERE event_id IN (%s) AND legal_hold = FALSE";
    private static final String INSERT_EVENT = "INSERT INTO " + TABLE + " (" + COLUMNS + ")"
            + " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

    @Override
    public String name() {
        return LakeJobs.AUDIT_RETENTION;
    }

    @Override
    public void run(
            SparkSession spark,
            PlatformConfig platformConfig,
            Args args) {
        boolean dryRun = !args.flag("execute");
        int days = args.getInt("retention-days",
                platformConfig.getInt(RETENTION_DAYS_CONFIG, DEFAULT_RETENTION_DAYS));
        if (days <= 0) {
            // 0/负数会把 cutoff 推到未来，等于清空整张审计表；宁可让作业失败
            throw new IllegalArgumentException(RETENTION_DAYS_CONFIG + " 必须为正整数: " + days);
        }
        int batchSize = args.getInt("batch-size", DEFAULT_BATCH_SIZE);
        if (batchSize <= 0) {
            throw new IllegalArgumentException("--batch-size 必须为正整数: " + batchSize);
        }
        String approval = null;
        if (!dryRun) {
            approval = BackupFreshnessGuard.requireApproval(args, LakeJobs.AUDIT_RETENTION);
        }
        // request_id / run_id / 证据链哈希全部用同一个截断后的 runId，避免 canonical 超出列宽后哈希对不上
        String runId = truncateRunId(RunIds.resolve(args));
        DatabaseTarget target = DatabaseTarget.from(platformConfig);
        long cutoffMs = System.currentTimeMillis() - Duration.ofDays(days).toMillis();

        try (Connection connection = DriverManager.getConnection(target.url(), target.user(), target.password())) {
            long due = count(connection, COUNT_DUE, cutoffMs);
            long held = count(connection, COUNT_HELD, cutoffMs);
            System.out.printf("[audit-retention] %s retention=%dd cutoff_ms=%d 待删=%d 行 legal_hold保留=%d 行 batch=%d%n",
                    dryRun ? "DRY-RUN" : "EXECUTE", days, cutoffMs, due, held, batchSize);
            if (dryRun) {
                System.out.println("[audit-retention] DRY-RUN：未删除任何行；"
                        + "加 --execute --approval <ticket> 才执行（先写 audit.purged 再删）");
                return;
            }

            MarkerWriter markers = new MarkerWriter(connection, runId);
            long deletedTotal = 0;
            int batches = 0;
            while (true) {
                List<EventHead> batch = selectBatch(connection, cutoffMs, batchSize);
                if (batch.isEmpty()) {
                    break;
                }
                // 先写证据：记录每条被删链的区间末尾 (seq, hash)，校验时用它对齐
                Map<String, ChainTail> tails = lastByChain(batch);
                for (Map.Entry<String, ChainTail> entry : tails.entrySet()) {
                    int chainRows = (int) batch.stream()
                            .filter(item -> item.chainId().equals(entry.getKey())).count();
                    markers.recordPurged(new PurgedRange(entry.getKey(), entry.getValue().seq(),
                            entry.getValue().hash(), chainRows, cutoffMs, days, approval));
                }
                int deleted = deleteBatch(connection, batch);
                deletedTotal += deleted;
                batches++;
                System.out.printf("[audit-retention] 批次 %d：删除 %d 行（marker 覆盖 %d 条链）%n",
                        batches, deleted, tails.size());
            }
            System.out.printf("[audit-retention] EXECUTE 完成（run_id=%s，删除 %d 行 / %d 批，审批=%s）%n",
                    runId, deletedTotal, batches, approval);
        } catch (SQLException e) {
            throw new IllegalStateException("审计库操作失败（" + target.url() + "）: " + e.getMessage(), e);
        }
    }

    private static long count(
            Connection connection,
            String sql,
            long cutoffMs) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, cutoffMs);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    private static List<EventHead> selectBatch(
            Connection connection,
            long cutoffMs,
            int batchSize) throws SQLException {
        List<EventHead> batch = new ArrayList<>(batchSize);
        try (PreparedStatement statement = connection.prepareStatement(SELECT_BATCH)) {
            statement.setLong(1, cutoffMs);
            statement.setInt(2, batchSize);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    batch.add(new EventHead(rs.getString("event_id"), rs.getString("chain_id"),
                            rs.getLong("seq"), rs.getString("hash")));
                }
            }
        }
        return batch;
    }

    /** 每条链在本批里的最后一条（按 seq 取最大；链内 seq 唯一，所以就是被删区间的末尾） */
    private static Map<String, ChainTail> lastByChain(List<EventHead> batch) {
        Map<String, ChainTail> tails = new LinkedHashMap<>();
        for (EventHead head : batch) {
            ChainTail current = tails.get(head.chainId());
            if (current == null || head.seq() > current.seq()) {
                tails.put(head.chainId(), new ChainTail(head.seq(), head.hash()));
            }
        }
        return tails;
    }

    private static int deleteBatch(
            Connection connection,
            List<EventHead> batch) throws SQLException {
        String placeholders = String.join(",", java.util.Collections.nCopies(batch.size(), "?"));
        try (PreparedStatement statement = connection.prepareStatement(DELETE_BATCH.formatted(placeholders))) {
            for (int i = 0; i < batch.size(); i++) {
                statement.setString(i + 1, batch.get(i).eventId());
            }
            return statement.executeUpdate();
        }
    }

    /**
     * 写 audit.purged 证据事件：每次运行一条自己的链（{@code retention-<runId>}），
     * 哈希算法与 lake-service 共用 {@link AuditChainHash}，所以这些行同样能被链校验验过。
     */
    private static final class MarkerWriter {

        private final Connection connection;
        private final String runId;
        private final String chainId;
        private final String instanceId;
        private long seq = 0;
        private String prevHash = AuditChainHash.GENESIS_HASH;

        MarkerWriter(Connection connection, String runId) throws SQLException {
            this.connection = connection;
            this.runId = runId;
            this.chainId = truncate("retention-" + runId, 64);
            this.instanceId = instanceId();
            resumeExistingChain();
        }

        /** 同 run-id 重跑时接着已有证据链写，避免 (chain_id, seq) 唯一约束冲突 */
        private void resumeExistingChain() throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT seq, hash FROM " + TABLE + " WHERE chain_id = ? ORDER BY seq DESC LIMIT 1")) {
                statement.setString(1, chainId);
                try (ResultSet rs = statement.executeQuery()) {
                    if (rs.next()) {
                        seq = rs.getLong("seq");
                        prevHash = rs.getString("hash");
                    }
                }
            }
        }

        void recordPurged(PurgedRange range) throws SQLException {
            long nowMs = System.currentTimeMillis();
            String eventId = UUID.randomUUID().toString();
            long nextSeq = seq + 1;
            Map<String, String> fields = new LinkedHashMap<>();
            fields.put("event_id", eventId);
            fields.put("chain_id", range.purgedChainId());
            fields.put("last_seq", String.valueOf(range.lastSeq()));
            fields.put("last_hash", range.lastHash());
            fields.put("rows", String.valueOf(range.rows()));
            fields.put("to_ms", String.valueOf(range.cutoffMs()));
            fields.put("retention_days", String.valueOf(range.retentionDays()));
            fields.put("approval", range.approval());
            fields.put("run_id", runId);
            String fieldsJson = AuditChainHash.canonicalJson(fields);
            String canonical = AuditChainHash.canonical(eventId, chainId, nextSeq, nowMs, PURGED_EVENT,
                    "audit-retention", null, null, runId, "success", null, fieldsJson, instanceId, false, prevHash);
            String hash = AuditChainHash.hash(canonical);
            try (PreparedStatement statement = connection.prepareStatement(INSERT_EVENT)) {
                statement.setString(1, eventId);
                statement.setString(2, chainId);
                statement.setLong(3, nextSeq);
                statement.setLong(4, nowMs);
                statement.setString(5, PURGED_EVENT);
                statement.setString(6, "audit-retention");
                statement.setString(7, null);
                statement.setString(8, null);
                statement.setString(9, runId);
                statement.setString(10, "success");
                statement.setString(11, null);
                statement.setString(12, fieldsJson);
                statement.setString(13, instanceId);
                statement.setString(14, prevHash);
                statement.setString(15, hash);
                statement.setBoolean(16, false);
                statement.executeUpdate();
            }
            System.out.printf("[audit-retention] audit.purged chain=%s last_seq=%d rows=%d approval=%s%n",
                    range.purgedChainId(), range.lastSeq(), range.rows(), range.approval());
            seq = nextSeq;
            prevHash = hash;
        }

        private static String instanceId() {
            String host;
            try {
                host = InetAddress.getLocalHost().getHostName();
            } catch (Exception e) {
                host = "localhost";
            }
            long pid = ProcessHandle.current().pid();
            return truncate(host + "-" + pid + "-retention", 64);
        }

        private static String truncate(
                String value,
                int maxLength) {
            return value.length() <= maxLength ? value : value.substring(0, maxLength);
        }
    }

    private static String truncateRunId(String runId) {
        return runId.length() <= MAX_RUN_ID_LENGTH ? runId : runId.substring(0, MAX_RUN_ID_LENGTH);
    }

    /** 审计库连接参数：独立维护账号 platform.audit-db.*（生产用环境变量/密钥注入，不写配置文件） */
    record DatabaseTarget(String url, String user, String password) {

        static DatabaseTarget from(PlatformConfig platformConfig) {
            String url = platformConfig.get("platform.audit-db.url",
                    "jdbc:postgresql://localhost:5432/metastore");
            String user = platformConfig.get("platform.audit-db.user", "lake_audit_maintenance");
            String password = platformConfig.get("platform.audit-db.password", "");
            if (password.isBlank()) {
                throw new IllegalStateException("缺少必填配置: platform.audit-db.password"
                        + "（本地可用环境变量 LAKE_AUDIT__DB_PASSWORD，生产走密钥引用）");
            }
            return new DatabaseTarget(url, user, password);
        }
    }

    private record EventHead(String eventId, String chainId, long seq, String hash) {
    }

    private record ChainTail(long seq, String hash) {
    }

    /** 一批要删的区间摘要：哪条链、末尾 (seq, hash)、条数、cutoff、保留期、审批号 */
    record PurgedRange(String purgedChainId, long lastSeq, String lastHash, int rows,
                       long cutoffMs, int retentionDays, String approval) {
    }
}
