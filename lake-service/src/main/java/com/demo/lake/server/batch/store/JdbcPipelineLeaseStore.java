package com.demo.lake.server.batch.store;

import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 状态库里的管道租约。
 *
 * <p>有效性只看 {@code batch_runs}：owner 对应 RUNNING 且 heartbeat 未过期才算持有。
 * 这样不用维护第二套 TTL，也不会出现「租约过期但作业还在跑」的误判。</p>
 */
@Slf4j
@Component
public class JdbcPipelineLeaseStore implements PipelineLeaseStore {

    private static final String TABLE = StateDbTables.PIPELINE_LOCKS;
    /**
     * 只有 owner 为空才算空闲。心跳/终态只用来发现候选，不能作为放锁依据：
     * 作业失联不等于写者已停，凭状态放行会留下双写窗口。
     */
    private static final String FREE = "owner_run_id IS NULL";
    private static final String INSERT_LOCK = "INSERT INTO " + TABLE + " (lock_key) "
            + "SELECT ? WHERE NOT EXISTS (SELECT 1 FROM " + TABLE + " WHERE lock_key = ?)";
    private static final String ACQUIRE = "UPDATE " + TABLE
            + " SET owner_run_id=?, acquired_ms=?, updated_ms=? WHERE lock_key=? AND " + FREE;
    private static final String RELEASE = "UPDATE " + TABLE
            + " SET owner_run_id=NULL, updated_ms=? WHERE lock_key=? AND owner_run_id=?";
    private static final String HELD = "SELECT count(*) FROM " + TABLE
            + " WHERE lock_key=? AND owner_run_id=?";
    private static final String STALE = "SELECT lock_key, owner_run_id, acquired_ms, updated_ms FROM "
            + TABLE + " WHERE owner_run_id IS NOT NULL AND NOT EXISTS ("
            + "SELECT 1 FROM " + StateDbTables.BATCH_RUNS + " r "
            + "WHERE r.run_id = " + TABLE + ".owner_run_id "
            + "AND r.status = 'RUNNING' AND r.heartbeat_ms >= ?)";

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;

    public JdbcPipelineLeaseStore(
            @Qualifier("stateJdbc")
            JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** 生命周期方法必须无参；建表在这里，预置锁行由 {@link JdbcRunStateStore#init()} 调 ensure(String...) 完成。 */
    @PostConstruct
    public void init() {
        ensure();
    }

    @Override
    public void ensure(
            String... lockKeys) {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.pipelineLocks());
            for (String lockKey : lockKeys) {
                jdbc.update(INSERT_LOCK, lockKey, lockKey);
            }
        } catch (DataAccessException e) {
            // 与运行状态表一致：infra 没起时不阻止启动，作业提交会由别处报 503
            log.warn("管道租约表初始化失败（批作业接口暂不可用）: {}", e.getMessage());
        }
    }

    @Override
    public Optional<PipelineLease> find(
            String lockKey) {
        List<PipelineLease> rows = jdbc.query(
                "SELECT lock_key, owner_run_id, acquired_ms, updated_ms FROM " + TABLE + " WHERE lock_key=?",
                (rs, n) -> new PipelineLease(rs.getString(1), rs.getString(2),
                        (Long) rs.getObject(3), (Long) rs.getObject(4)),
                lockKey);
        return rows.stream().findFirst();
    }

    @Override
    public boolean acquire(
            String lockKey,
            String runId,
            Instant now) {
        // 先补一次锁行：老库或自定义管道可能没有预置行；并发补行撞唯一键时回滚到 savepoint
        insertLock(lockKey);
        int changed = jdbc.update(ACQUIRE, runId, now.toEpochMilli(), now.toEpochMilli(), lockKey);
        return changed == 1;
    }

    /** 与 DbLocks.insert 同款：重复键是预期结果，不能让整个认领事务失败。 */
    private void insertLock(
            String lockKey) {
        jdbc.execute((ConnectionCallback<Void>) conn -> {
            Savepoint savepoint = conn.getAutoCommit() ? null : conn.setSavepoint();
            try (PreparedStatement ps = conn.prepareStatement(INSERT_LOCK)) {
                ps.setString(1, lockKey);
                ps.setString(2, lockKey);
                ps.executeUpdate();
            } catch (SQLException duplicate) {
                if (savepoint == null) {
                    // 自动提交：重复是预期的，直接忽略
                    return null;
                }
                conn.rollback(savepoint);
            } finally {
                if (savepoint != null) {
                    conn.releaseSavepoint(savepoint);
                }
            }
            return null;
        });
    }

    @Override
    public void release(
            String lockKey,
            String runId) {
        jdbc.update(RELEASE, System.currentTimeMillis(), lockKey, runId);
    }

    @Override
    public boolean heldBy(
            String lockKey,
            String runId) {
        Integer count = jdbc.queryForObject(HELD, Integer.class, lockKey, runId);
        return count != null && count > 0;
    }

    @Override
    public List<PipelineLease> stale(
            Instant now,
            Duration staleAfter) {
        long fresh = now.minus(staleAfter).toEpochMilli();
        return jdbc.query(STALE,
                (rs, n) -> new PipelineLease(rs.getString(1), rs.getString(2),
                        (Long) rs.getObject(3), (Long) rs.getObject(4)), fresh);
    }
}
