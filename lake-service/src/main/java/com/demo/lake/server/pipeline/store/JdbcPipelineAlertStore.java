package com.demo.lake.server.pipeline.store;

import com.demo.lake.server.pipeline.model.PipelineAlertView;
import com.demo.lake.server.support.DbLocks;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * 告警事件的状态库存储（H2 / Postgres 双兼容）。
 *
 * <p>评估归并（建事件/刷新/touch/消解）在同一个状态库事务里并用 {@link DbLocks#PIPELINE_ALERT}
 * 跨实例串行：多实例同时评估同一时刻时，只有一个实例会创建事件并发送通知，其余实例只刷新
 * {@code last_seen_ms}。通知在事务提交后由服务层发送，不把 HTTP 调用放进锁里。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JdbcPipelineAlertStore {

    private static final String TABLE = StateDbTables.PIPELINE_ALERTS;
    private static final String COLUMNS = """
            alert_id, fingerprint, alert_type, severity, source, logical_date, layer, owner,
            status, message, detail, first_seen_ms, last_seen_ms, acked_by, acked_ms,
            resolved_ms, notified_ms, notify_status, notify_error
            """;
    private static final String SELECT_WINDOW = "SELECT " + COLUMNS + " FROM " + TABLE
            + " WHERE source=? AND logical_date BETWEEN ? AND ?";
    private static final String SELECT_BY_ID = "SELECT " + COLUMNS + " FROM " + TABLE + " WHERE alert_id=?";
    private static final String SELECT_OPEN_BY_FINGERPRINT = "SELECT " + COLUMNS + " FROM " + TABLE
            + " WHERE fingerprint=? AND status IN ('OPEN','ACKED') ORDER BY last_seen_ms DESC LIMIT 1";
    private static final String INSERT = """
            INSERT INTO %s (alert_id, fingerprint, alert_type, severity, source, logical_date, layer, owner,
            status, message, detail, first_seen_ms, last_seen_ms, acked_by, acked_ms,
            resolved_ms, notified_ms, notify_status, notify_error)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """.formatted(TABLE);
    private static final String TOUCH_OPEN = """
            UPDATE %s SET last_seen_ms=?, message=?, detail=?, owner=?, severity=? WHERE alert_id=?
            """.formatted(TABLE);
    private static final String MARK_RESOLVED = """
            UPDATE %s SET status='RESOLVED', resolved_ms=?, last_seen_ms=? WHERE alert_id=? AND status IN ('OPEN','ACKED')
            """.formatted(TABLE);
    private static final String ACK = """
            UPDATE %s SET status='ACKED', acked_by=?, acked_ms=? WHERE alert_id=? AND status='OPEN'
            """.formatted(TABLE);
    private static final String NOTIFY_RESULT = """
            UPDATE %s SET notified_ms=?, notify_status=?, notify_error=? WHERE alert_id=?
            """.formatted(TABLE);

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;
    @Qualifier("stateTx")
    private final TransactionTemplate tx;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.pipelineAlerts());
            try {
                jdbc.execute(StateDbDdl.pipelineAlertsFingerprintIndex());
            } catch (DataAccessException indexError) {
                log.warn("管道告警 fingerprint 索引初始化失败（只影响查询性能）: {}", indexError.getMessage());
            }
            try {
                jdbc.execute(StateDbDdl.pipelineAlertsWindowIndex());
            } catch (DataAccessException indexError) {
                log.warn("管道告警窗口索引初始化失败（只影响查询性能）: {}", indexError.getMessage());
            }
            DbLocks.ensure(jdbc.getDataSource(), DbLocks.PIPELINE_ALERT);
            log.info("管道告警表就绪: {}", TABLE);
        } catch (DataAccessException e) {
            log.warn("管道告警表初始化失败（告警历史暂不可用）: {}", e.getMessage());
        }
    }

    /**
     * 在同一状态库事务与跨实例锁内完成一次评估归并：
     * 已存在 OPEN/ACKED 的 fingerprint 只刷新；不存在的新建；窗口内不再成立的自动消解。
     *
     * @return 本次新建的告警（事务提交后由调用方发送通知，避免锁内做网络 IO）
     */
    public MergeResult mergeEvaluation(
            List<AlertDraft> drafts,
            String source,
            LocalDate from,
            LocalDate to,
            long nowMs) {
        MergeResult result = tx.execute(status -> jdbc.execute((ConnectionCallback<MergeResult>) conn -> {
            DbLocks.lock(conn, DbLocks.PIPELINE_ALERT);
            int created = 0;
            int updated = 0;
            int resolved = 0;
            Set<String> activeFingerprints = new HashSet<>();
            List<PipelineAlertView> createdViews = new ArrayList<>();
            for (AlertDraft draft : drafts) {
                activeFingerprints.add(draft.fingerprint());
                Optional<PipelineAlertView> existing = findOpen(draft.fingerprint());
                if (existing.isPresent()) {
                    PipelineAlertView current = existing.get();
                    touch(current.id(), nowMs, draft.message(), draft.detail(),
                            draft.owner(), draft.severity());
                    updated++;
                    continue;
                }
                PipelineAlertView createdView = new PipelineAlertView(
                        "alert-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16),
                        draft.fingerprint(), draft.type(), draft.severity(), draft.source(),
                        draft.logicalDate(), draft.layer(), draft.owner(),
                        PipelineAlertView.STATUS_OPEN, draft.message(), draft.detail(),
                        nowMs, nowMs, null, null, null, null, "PENDING", null);
                insert(createdView);
                createdViews.add(createdView);
                created++;
            }
            for (PipelineAlertView stored : findInWindow(source, from, to)) {
                if (stored.open() && !activeFingerprints.contains(stored.fingerprint())) {
                    resolved += resolve(stored.id(), nowMs, nowMs);
                }
            }
            return new MergeResult(created, updated, resolved, List.copyOf(createdViews));
        }));
        return result == null ? new MergeResult(0, 0, 0, List.of()) : result;
    }

    public Optional<PipelineAlertView> findOpen(String fingerprint) {
        List<PipelineAlertView> rows = jdbc.query(SELECT_OPEN_BY_FINGERPRINT,
                (rs, index) -> mapRow(rs), fingerprint);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public Optional<PipelineAlertView> findById(String id) {
        List<PipelineAlertView> rows = jdbc.query(SELECT_BY_ID, (rs, index) -> mapRow(rs), id);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public List<PipelineAlertView> findInWindow(
            String source,
            LocalDate from,
            LocalDate to) {
        return jdbc.query(SELECT_WINDOW + """
                 ORDER BY CASE status WHEN 'OPEN' THEN 0 WHEN 'ACKED' THEN 1 ELSE 2 END,
                          last_seen_ms DESC
                """, (rs, index) -> mapRow(rs), source, Date.valueOf(from), Date.valueOf(to));
    }

    private void insert(PipelineAlertView alertView) {
        jdbc.update(INSERT,
                alertView.id(),
                alertView.fingerprint(),
                alertView.type(),
                alertView.severity(),
                alertView.source(),
                Date.valueOf(alertView.logicalDate()),
                alertView.layer(),
                alertView.owner(),
                alertView.status(),
                alertView.message(),
                alertView.detail(),
                alertView.firstSeenMs(),
                alertView.lastSeenMs(),
                alertView.ackedBy(),
                alertView.ackedMs(),
                alertView.resolvedMs(),
                alertView.notifiedMs(),
                alertView.notifyStatus(),
                alertView.notifyError());
    }

    private void touch(
            String id,
            long lastSeenMs,
            String message,
            String detail,
            String owner,
            String severity) {
        jdbc.update(TOUCH_OPEN, lastSeenMs, trims(message, 1000), trims(detail, 2000), owner, severity, id);
    }

    private int resolve(
            String id,
            long resolvedMs,
            long lastSeenMs) {
        return jdbc.update(MARK_RESOLVED, resolvedMs, lastSeenMs, id);
    }

    public int ack(
            String id,
            String actor,
            long ackedMs) {
        return jdbc.update(ACK, actor, ackedMs, id);
    }

    public void recordNotify(
            String id,
            long notifiedMs,
            String status,
            String error) {
        jdbc.update(NOTIFY_RESULT, notifiedMs, status, trims(error, 1000), id);
    }

    private static PipelineAlertView mapRow(ResultSet rs) throws SQLException {
        Date date = rs.getDate("logical_date");
        return new PipelineAlertView(
                rs.getString("alert_id"),
                rs.getString("fingerprint"),
                rs.getString("alert_type"),
                rs.getString("severity"),
                rs.getString("source"),
                date == null ? null : date.toLocalDate(),
                rs.getString("layer"),
                rs.getString("owner"),
                rs.getString("status"),
                rs.getString("message"),
                rs.getString("detail"),
                rs.getLong("first_seen_ms"),
                rs.getLong("last_seen_ms"),
                rs.getString("acked_by"),
                nullableLong(rs, "acked_ms"),
                nullableLong(rs, "resolved_ms"),
                nullableLong(rs, "notified_ms"),
                rs.getString("notify_status"),
                rs.getString("notify_error"));
    }

    private static Long nullableLong(
            ResultSet rs,
            String column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private static String trims(
            String value,
            int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }

    /** 评估输入（服务层生成，存储层负责归并）。 */
    public record AlertDraft(
            String fingerprint,
            String type,
            String severity,
            String source,
            LocalDate logicalDate,
            String layer,
            String owner,
            String message,
            String detail) {
    }

    /** 一次评估归并的结果。 */
    public record MergeResult(
            int created,
            int updated,
            int resolved,
            List<PipelineAlertView> createdAlerts) {
    }
}
