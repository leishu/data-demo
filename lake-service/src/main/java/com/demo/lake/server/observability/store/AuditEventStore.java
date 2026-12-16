package com.demo.lake.server.observability.store;

import com.demo.lake.common.audit.AuditChainHash;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditCursor;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.model.AuditQueryRequest;
import com.demo.lake.server.observability.service.AuditChainService;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@code lake_audit.events} 的持久化访问（G04_DESIGN §3.8.2 / §3.7.3）。
 *
 * <p>只做 INSERT 与 SELECT：应用账号 {@code lake_audit_app} 在这张表上没有 UPDATE / DELETE
 * （清理走独立维护账号的 {@code AuditRetentionJob}）。因此链头取值用普通 SELECT +
 * {@code (chain_id, seq)} 唯一约束重试，**不用** {@code SELECT ... FOR UPDATE}——PostgreSQL 的
 * {@code FOR UPDATE} 需要 UPDATE 权限，会与 append-only 回收冲突。</p>
 *
 * <p>本类启动只做 DDL / 探测，不抛异常：审计库挂了业务接口也不能 500（降级见
 * {@code AuditEventWriter} 与 {@code AuditQueryService}），由
 * {@code AuditHealthIndicator} 把 {@code audit} 组件标成 DOWN。</p>
 */
@Component
@Slf4j
public class AuditEventStore {

    private static final String TABLE = StateDbTables.AUDIT_EVENTS;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<LinkedHashMap<String, String>> FIELDS_TYPE = new TypeReference<>() {
    };

    private static final int MAX_CHAIN_RETRIES = 3;
    /** 清理作业写的证据事件名：fields_json 里带被删区间的 chain_id / last_seq / last_hash */
    public static final String PURGED_EVENT = "audit.purged";

    private static final String INSERT_ROW = """
            INSERT INTO %s (event_id, chain_id, seq, at_ms, event, actor, roles, client_ip,
            request_id, outcome, sql_fp, fields_json, instance_id, prev_hash, hash, legal_hold)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """.formatted(TABLE);
    private static final String SELECT_COLUMNS = """
            event_id, chain_id, seq, at_ms, event, actor, roles, client_ip, request_id,
            outcome, sql_fp, fields_json, instance_id, prev_hash, hash, legal_hold
            """;
    private static final String SELECT_BY_ID = "SELECT " + SELECT_COLUMNS + " FROM " + TABLE
            + " WHERE event_id=?";
    private static final String SELECT_CHAIN_TAIL = "SELECT seq, hash FROM " + TABLE
            + " WHERE chain_id=? ORDER BY seq DESC LIMIT 1";
    private static final String SELECT_CHAIN_HASH = "SELECT hash FROM " + TABLE
            + " WHERE chain_id=? AND seq=?";
    private static final String SELECT_CHAINS_IN_WINDOW = "SELECT DISTINCT chain_id FROM " + TABLE
            + " WHERE at_ms >= ? AND at_ms < ? ORDER BY chain_id";
    private static final String SELECT_CHAIN_ROWS_IN_WINDOW = "SELECT " + SELECT_COLUMNS + " FROM " + TABLE
            + " WHERE chain_id=? AND at_ms >= ? AND at_ms < ? ORDER BY seq";

    private final JdbcTemplate jdbc;
    private final boolean autoDdl;
    /** 每条链的链头缓存（chain_id → seq/hash）；单实例单线程写，重启后从库里重新取 */
    private final Map<String, ChainTail> tailsByChain = new ConcurrentHashMap<>();
    private final Object chainLock = new Object();
    private final AtomicReference<String> lastError = new AtomicReference<>("");

    public AuditEventStore(
            @Qualifier("auditJdbc")
            JdbcTemplate jdbc,
            LakeProperties properties) {
        this.jdbc = jdbc;
        this.autoDdl = properties.getAudit().isAutoDdl();
    }

    /** 建表 / 探测；失败只记降级，不阻止服务启动 */
    @PostConstruct
    public void init() {
        try {
            if (autoDdl) {
                jdbc.execute(StateDbDdl.schemaAudit());
                jdbc.execute(StateDbDdl.auditEvents());
                executeIndexes();
            } else {
                probe();
            }
            lastError.set("");
            log.info("审计事件库就绪: {} (autoDdl={})", TABLE, autoDdl);
        } catch (DataAccessException e) {
            lastError.set(String.valueOf(e.getMessage()));
            log.warn("审计事件库不可用（降级为内存缓冲 + 本机日志）: {}", e.getMessage());
        }
    }

    private void executeIndexes() {
        for (String indexSql : StateDbDdl.auditEventsIndexes()) {
            try {
                jdbc.execute(indexSql);
            } catch (DataAccessException e) {
                // 老版本 H2 不支持 CREATE INDEX IF NOT EXISTS：只影响性能，不阻止建表
                log.debug("审计事件索引创建失败（忽略）: {}", e.getMessage());
            }
        }
    }

    private void probe() {
        jdbc.queryForList("SELECT " + SELECT_COLUMNS + " FROM " + TABLE + " WHERE 1=0");
    }

    /** 起停时探测一次：健康检查与读路径用它区分「表在」和「库挂了」 */
    public boolean isReady() {
        try {
            probe();
            return true;
        } catch (DataAccessException e) {
            lastError.set(String.valueOf(e.getMessage()));
            return false;
        }
    }

    public String lastError() {
        return lastError.get();
    }

    /**
     * 追加一批事件：逐条按链头分配 seq / prev_hash / hash 后插入（seq 与 hash 按单条计算，
     * 只有事务性批量提交才成批）。主键冲突视为重复，幂等跳过；{@code (chain_id, seq)} 冲突说明
     * 有另一个写者同链（多实例撞了 instance_id），重新取链头重试。
     */
    public List<AuditEventRow> insertBatch(List<AuditEventRow> rows) {
        InsertBatchResult result = insertBatchTracked(rows);
        if (result.failure() != null) {
            throw result.failure();
        }
        return result.inserted();
    }

    /**
     * 逐条插入并返回「已写入的行 + 中途异常」：批量中途失败时写入方据此只把真正失败的行计为失败，
     * 不会把已落库的事件也按失败计数。
     */
    public InsertBatchResult insertBatchTracked(List<AuditEventRow> rows) {
        List<AuditEventRow> inserted = new ArrayList<>(rows.size());
        synchronized (chainLock) {
            for (AuditEventRow row : rows) {
                try {
                    AuditEventRow stored = insertOne(row);
                    if (stored != null) {
                        inserted.add(stored);
                    }
                } catch (RuntimeException e) {
                    return new InsertBatchResult(List.copyOf(inserted), e);
                }
            }
        }
        return new InsertBatchResult(List.copyOf(inserted), null);
    }

    private AuditEventRow insertOne(AuditEventRow row) {
        for (int attempt = 0; attempt < MAX_CHAIN_RETRIES; attempt++) {
            ChainTail tail = tail(row.chainId());
            long nextSeq = tail.seq() + 1;
            String prevHash = tail.hash();
            AuditEventRow chained = row.withChain(row.chainId(), nextSeq, prevHash, "");
            String hash = AuditChainService.hash(chained);
            AuditEventRow withHash = chained.withChain(row.chainId(), nextSeq, prevHash, hash);
            try {
                jdbc.update(INSERT_ROW, insertArgs(withHash));
                tailsByChain.put(row.chainId(), new ChainTail(nextSeq, hash));
                return withHash;
            } catch (DuplicateKeyException e) {
                if (tail.seq() > 0 && sequenceConflict(row.chainId(), nextSeq)) {
                    // (chain_id, seq) 冲突：同链有别的写者，丢掉缓存重新取链头再试
                    tailsByChain.remove(row.chainId());
                    continue;
                }
                // 主键冲突：同一条事件重复投递，幂等跳过，不覆盖已入库的行
                log.debug("审计事件重复（event_id={}），跳过: {}", row.eventId(), e.getMessage());
                return null;
            }
        }
        throw new IllegalStateException("审计链分配序号冲突重试超过上限: chain=" + row.chainId());
    }

    /** 冲突究竟是 (chain_id, seq) 还是主键：按事件 ID 是否能查到判断 */
    private boolean sequenceConflict(
            String chainId,
            long seq) {
        try {
            List<String> ids = jdbc.queryForList("SELECT event_id FROM " + TABLE + " WHERE chain_id=? AND seq=?",
                    String.class, chainId, seq);
            return !ids.isEmpty();
        } catch (DataAccessException e) {
            tailsByChain.remove(chainId);
            return true;
        }
    }

    private ChainTail tail(String chainId) {
        ChainTail cached = tailsByChain.get(chainId);
        if (cached != null) {
            return cached;
        }
        ChainTail loaded = jdbc.query(SELECT_CHAIN_TAIL,
                rs -> rs.next()
                        ? new ChainTail(rs.getLong("seq"), rs.getString("hash")) : ChainTail.GENESIS,
                chainId);
        ChainTail tail = loaded == null ? ChainTail.GENESIS : loaded;
        tailsByChain.put(chainId, tail);
        return tail;
    }

    private static Object[] insertArgs(AuditEventRow row) {
        return new Object[]{
                row.eventId(), row.chainId(), row.seq(), row.atMs(), row.event(), row.actor(),
                row.roles(), row.clientIp(), row.requestId(), row.outcome(), row.sqlFp(),
                row.fieldsJson(), row.instanceId(), row.prevHash(), row.hash(), row.legalHold()};
    }

    public Optional<AuditEventRow> findById(String eventId) {
        List<AuditEventRow> rows = jdbc.query(SELECT_BY_ID, AuditEventStore::mapRow, eventId);
        return rows.isEmpty() ? Optional.empty() : Optional.ofNullable(rows.getFirst());
    }

    /**
     * keyset 分页查询（G04_DESIGN §3.8.4）：{@code ORDER BY at_ms DESC, event_id DESC}，
     * 游标是上一页最后一条的 {@code (at_ms, event_id)}，避免 OFFSET 越翻越慢。
     *
     * @param limit 调用方多要一条（limit+1）用来判断是否还有下一页
     */
    public List<AuditEventRow> query(
            AuditQueryRequest request,
            AuditCursor cursor,
            Long fromMs,
            Long toMs,
            int limit) {
        StringBuilder sql = new StringBuilder("SELECT ").append(SELECT_COLUMNS)
                .append(" FROM ").append(TABLE).append(" WHERE 1=1");
        List<Object> args = new ArrayList<>();
        if (cursor != null) {
            sql.append(" AND (at_ms < ? OR (at_ms = ? AND event_id < ?))");
            args.add(cursor.atMs());
            args.add(cursor.atMs());
            args.add(cursor.eventId());
        }
        appendEquals(sql, args, "actor", request.actor());
        appendEquals(sql, args, "event", request.event());
        appendEquals(sql, args, "outcome", normalizeOutcome(request.outcome()));
        appendEquals(sql, args, "event_id", request.eventId());
        if (fromMs != null) {
            sql.append(" AND at_ms >= ?");
            args.add(fromMs);
        }
        if (toMs != null) {
            sql.append(" AND at_ms < ?");
            args.add(toMs);
        }
        sql.append(" ORDER BY at_ms DESC, event_id DESC LIMIT ?");
        args.add(limit);
        return jdbc.query(sql.toString(), AuditEventStore::mapRow, args.toArray());
    }

    private static String normalizeOutcome(String value) {
        return value == null || value.isBlank() ? null : value.trim().toLowerCase(Locale.ROOT);
    }

    private static void appendEquals(
            StringBuilder sql,
            List<Object> args,
            String column,
            String value) {
        if (value == null || value.isBlank()) {
            return;
        }
        sql.append(" AND ").append(column).append("=?");
        args.add(value.trim());
    }

    /**
     * 清理边界证据：所有 {@code audit.purged} 事件（G04_DESIGN §3.7.5）。
     *
     * <p>保留期清理会删掉链的前缀，剩下的第一条 {@code prev_hash} 指向已不在库里的行；
     * 校验时靠这些记录里保存的 {@code (last_seq, last_hash)} 对齐，否则会把「按保留期删旧数据」
     * 误判成「有人删了证据」。事件量很小（每次清理每批一条），全量取出在内存里建索引即可。</p>
     */
    public List<Map<String, String>> purgeMarkers() {
        List<String> rows = jdbc.queryForList("SELECT fields_json FROM " + TABLE + " WHERE event = ?",
                String.class, PURGED_EVENT);
        List<Map<String, String>> markers = new ArrayList<>(rows.size());
        for (String fieldsJson : rows) {
            markers.add(parseFields(fieldsJson));
        }
        return markers;
    }

    /** 校验窗口内出现过的链（按 chain_id 排序，结果稳定） */
    public List<String> chainIdsInWindow(
            long fromMs,
            long toMs) {
        return jdbc.queryForList(SELECT_CHAINS_IN_WINDOW, String.class, fromMs, toMs);
    }

    public List<AuditEventRow> chainRowsInWindow(
            String chainId,
            long fromMs,
            long toMs) {
        return jdbc.query(SELECT_CHAIN_ROWS_IN_WINDOW, AuditEventStore::mapRow, chainId, fromMs, toMs);
    }

    /** 某链某序号的哈希；用于窗口首条的 prev_hash 对齐（首条不在窗口内时） */
    public Optional<String> hashAt(
            String chainId,
            long seq) {
        List<String> hashes = jdbc.queryForList(SELECT_CHAIN_HASH, String.class, chainId, seq);
        return hashes.isEmpty() ? Optional.empty() : Optional.ofNullable(hashes.getFirst());
    }

    /** 该链在库里是否已有比 seq 更大的行（保留期清理后用来判断「缺口是删的还是被改的」） */
    public boolean hasRowsBefore(
            String chainId,
            long seq) {
        List<Long> counts = jdbc.queryForList("SELECT COUNT(*) FROM " + TABLE + " WHERE chain_id=? AND seq<?",
                Long.class, chainId, seq);
        return !counts.isEmpty() && counts.getFirst() != null && counts.getFirst() > 0;
    }

    private static AuditEventRow mapRow(
            ResultSet rs,
            int rowNumber) throws SQLException {
        long seq = rs.getLong("seq");
        return new AuditEventRow(
                rs.getString("event_id"),
                rs.getString("chain_id"),
                seq,
                rs.getLong("at_ms"),
                rs.getString("event"),
                rs.getString("actor"),
                rs.getString("roles"),
                rs.getString("client_ip"),
                rs.getString("request_id"),
                rs.getString("outcome"),
                rs.getString("sql_fp"),
                rs.getString("fields_json"),
                rs.getString("instance_id"),
                rs.getString("prev_hash"),
                rs.getString("hash"),
                rs.getBoolean("legal_hold"));
    }

    /**
     * 规范化 JSON：key 排序、无多余空白——哈希链消费这份字符串，顺序必须稳定。
     *
     * <p>用 platform-common 的 {@link AuditChainHash#canonicalJson}：spark-batch 的
     * {@code AuditRetentionJob} 写 {@code audit.purged} 时用同一份实现，避免两侧序列化漂移。</p>
     */
    public static String canonicalJson(Map<String, String> fields) {
        return AuditChainHash.canonicalJson(fields);
    }

    /** 读回 fields_json；损坏时返回空 Map（不让一行坏数据把整页查询打挂） */
    public static Map<String, String> parseFields(String fieldsJson) {
        if (fieldsJson == null || fieldsJson.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, String> parsed = JSON.readValue(fieldsJson, FIELDS_TYPE);
            return parsed == null ? Map.of() : parsed;
        } catch (RuntimeException e) {
            log.warn("审计事件 fields_json 解析失败，按空字段返回: {}", e.getMessage());
            return Map.of();
        }
    }

    /** 链头：seq=0 / hash=genesis 表示该链还没有任何行 */
    record ChainTail(long seq, String hash) {
        static final ChainTail GENESIS = new ChainTail(0, AuditChainService.GENESIS_HASH);
    }

    /** 批量插入结果：失败时 inserted 是失败前已经落库的行，failure 非空 */
    public record InsertBatchResult(List<AuditEventRow> inserted, RuntimeException failure) {
    }
}
