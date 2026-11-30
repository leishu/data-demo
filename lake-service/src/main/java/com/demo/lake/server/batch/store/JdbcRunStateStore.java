package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * 用 Postgres 存运行态（复用 infra 的元数据库；数据库访问走 `spring-jdbc` 的
 * `JdbcTemplate` / `TransactionTemplate`，不引入新的数据库组件）。
 *
 * <p>表在服务启动时幂等创建；SQL 全是固定语句 + 占位符，没有 SQL 注入面。
 * 每条记录带 owner / heartbeat_ms：心跳只由「执行器还活着」的 run 续期，失联的对账后落终态。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JdbcRunStateStore implements RunStateStore {

    private static final String TABLE = StateDbTables.BATCH_RUNS;
    /** 调度在后台线程跑：等锁也要有上限，否则一条卡住的事务会长期占着状态库连接 */
    private static final long DISPATCH_LOCK_TIMEOUT_MS = 3_000;
    /** SQL 里的状态字面量统一取自枚举，避免与 Java 侧定义漂移 */
    private static final String S_RUNNING = BatchRunStatus.RUNNING.name();
    private static final String S_QUEUED = BatchRunStatus.QUEUED.name();
    private static final String S_FAILED = BatchRunStatus.FAILED.name();

    private static final String SELECT = """
            SELECT run_id, job, command, status, exit_code, started_ms,
            finished_ms, duration_ms, log_file, message FROM %s
            """.formatted(TABLE);

    private static final String INSERT_RUN = """
            INSERT INTO %s (run_id, job, command, status, exit_code,
            started_ms, finished_ms, duration_ms, log_file, message, owner, heartbeat_ms, updated_ms)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """.formatted(TABLE);

    // insert 各列的类型：null 值按列类型 setNull（默认推断会丢失列类型，跨 H2/Postgres 不稳）
    private static final int[] INSERT_RUN_TYPES = new int[]{
            Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.INTEGER,
            Types.BIGINT, Types.BIGINT, Types.BIGINT, Types.VARCHAR, Types.VARCHAR,
            Types.VARCHAR, Types.BIGINT, Types.BIGINT};

    private static final String FIND_COLUMN = """
            SELECT 1 FROM information_schema.columns
            WHERE LOWER(table_schema)='lake_batch'
            AND LOWER(table_name)='batch_runs' AND LOWER(column_name)=?
            """;
    private static final String ADD_COLUMN = "ALTER TABLE " + TABLE + " ADD COLUMN %s";
    private static final String FIND_IDEMPOTENCY = "SELECT run_id FROM lake_batch.idempotency WHERE idem_key=?";
    private static final String INSERT_IDEMPOTENCY = """
            INSERT INTO lake_batch.idempotency (idem_key, run_id)
            VALUES (?,?)
            """;
    private static final String SELECT_BY_ID = SELECT + " WHERE run_id=?";
    private static final String SELECT_RECENT = SELECT + " ORDER BY started_ms DESC LIMIT ?";
    private static final String SELECT_STALE = SELECT + " WHERE status=? AND heartbeat_ms < ? ORDER BY started_ms";
    private static final String FINISH_RUN = """
            UPDATE %s SET status=?, exit_code=?, finished_ms=?,
            duration_ms=?, message=?, updated_ms=? WHERE run_id=?
            """.formatted(TABLE);
    private static final String HEARTBEAT = """
            UPDATE %s SET heartbeat_ms=?, updated_ms=?
            WHERE run_id=? AND status=?
            """.formatted(TABLE);
    /** 占位符个数按本轮活跃 run 数拼，值仍走 ? 绑定；H2 不支持 ANY(?) 数组参数 */
    private static final String HEARTBEAT_BATCH = """
            UPDATE %s SET heartbeat_ms=?, updated_ms=?
            WHERE status=? AND run_id IN (%s)
            """;
    private static final String MARK_LOST = """
            UPDATE %s SET status=?, exit_code=1, finished_ms=?,
            duration_ms=? - started_ms, message=?, updated_ms=? WHERE run_id=? AND status=?
            """.formatted(TABLE);
    private static final String COUNT_BY_STATUS = "SELECT COUNT(*) FROM " + TABLE + " WHERE status=?";
    private static final String SELECT_CLAIM_CANDIDATE = """
            SELECT run_id FROM %s
            WHERE status=? ORDER BY started_ms LIMIT 1
            """.formatted(TABLE);
    private static final String CLAIM_RUN = """
            UPDATE %s SET status=?, owner=?, heartbeat_ms=?, updated_ms=?
            WHERE run_id=? AND status=?
            """.formatted(TABLE);
    private static final String SET_HANDLE = "UPDATE " + TABLE + " SET handle=?, updated_ms=? WHERE run_id=?";

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;
    @Qualifier("stateTx")
    private final TransactionTemplate tx;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.batchRuns());
            try {
                jdbc.execute(StateDbDdl.batchRunsIndex());
                jdbc.execute(StateDbDdl.batchRunsStatusIndex());
            } catch (DataAccessException ignored) {
                // 老版本 H2 可能不支持 IF NOT EXISTS；索引只是优化，缺了不影响正确性
            }
            // 老库升级：幂等/调度引入的新列按需补上（Postgres 与 H2 都支持 information_schema）
            ensureColumn("handle", StateDbDdl.batchRunsAddHandle());
            jdbc.execute(StateDbDdl.idempotency());
            DbLocks.ensure(jdbc.getDataSource(), DbLocks.SUBMIT, DbLocks.DISPATCH);
            log.info("运行状态表就绪: {}", TABLE);
        } catch (DataAccessException e) {
            // 不阻止启动：infra 没起时只读查询还能用，批作业接口会返回 503
            log.warn("运行状态表初始化失败（批作业接口暂不可用）: {}", e.getMessage());
        }
    }

    private void ensureColumn(String name, String ddl) {
        List<Long> found = jdbc.query(FIND_COLUMN, (rs, n) -> rs.getLong(1), new Object[]{name});
        if (found.isEmpty()) {
            jdbc.execute(String.format(ADD_COLUMN, ddl));
        }
    }

    @Override
    public void insert(BatchRun run, String owner) {
        jdbc.update(INSERT_RUN, bindRun(run, owner), INSERT_RUN_TYPES);
    }

    @Override
    public String insertWithIdempotency(BatchRun run, String owner, String key) {
        return tx.execute(status -> jdbc.execute((ConnectionCallback<String>) conn -> {
            // 全局提交锁：同一时刻只有一个请求在做「查键 + 插记录 + 登记键」
            DbLocks.lock(conn, DbLocks.SUBMIT);
            List<String> existing = jdbc.query(
                    FIND_IDEMPOTENCY,
                    (rs, n) -> rs.getString(1),
                    new Object[]{key});
            if (!existing.isEmpty()) {
                return existing.getFirst();
            }
            jdbc.update(INSERT_RUN, bindRun(run, owner), INSERT_RUN_TYPES);
            jdbc.update(INSERT_IDEMPOTENCY, key, run.id());
            return run.id();
        }));
    }

    private static Object[] bindRun(BatchRun run, String owner) {
        long now = System.currentTimeMillis();
        return new Object[]{
                run.id(),
                run.job(),
                run.command(),
                run.status() == null ? null : run.status().name(),
                run.exitCode(),
                run.startedAt().toEpochMilli(),
                run.finishedAt() == null ? null : run.finishedAt().toEpochMilli(),
                run.durationMs(),
                run.logFile(),
                run.message(),
                owner,
                now,
                now,
        };
    }

    @Override
    public void finish(BatchRun run) {
        jdbc.update(FINISH_RUN,
                new Object[]{run.status() == null ? null : run.status().name(), run.exitCode(),
                        run.finishedAt() == null ? System.currentTimeMillis() : run.finishedAt().toEpochMilli(),
                        run.durationMs(), run.message(), System.currentTimeMillis(), run.id()},
                new int[]{Types.VARCHAR, Types.INTEGER, Types.BIGINT, Types.BIGINT, Types.VARCHAR,
                        Types.BIGINT, Types.VARCHAR});
    }

    @Override
    public Optional<BatchRun> find(String id) {
        List<BatchRun> rows = jdbc.query(SELECT_BY_ID,
                (rs, n) -> map(rs),
                new Object[]{id});
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    @Override
    public List<BatchRun> recent(int limit) {
        return jdbc.query(SELECT_RECENT,
                (rs, n) -> map(rs),
                new Object[]{limit});
    }

    @Override
    public void heartbeat(String runId, Instant now) {
        heartbeat(List.of(runId), now);
    }

    @Override
    public void heartbeat(Collection<String> runIds, Instant now) {
        if (runIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", Collections.nCopies(runIds.size(), "?"));
        Object[] params = new Object[runIds.size() + 3];
        params[0] = now.toEpochMilli();
        params[1] = now.toEpochMilli();
        params[2] = S_RUNNING;
        int index = 3;
        for (String runId : runIds) {
            params[index++] = runId;
        }
        int[] types = new int[params.length];
        types[0] = Types.BIGINT;
        types[1] = Types.BIGINT;
        types[2] = Types.VARCHAR;
        for (int i = 3; i < types.length; i++) {
            types[i] = Types.VARCHAR;
        }
        jdbc.update(String.format(HEARTBEAT_BATCH, TABLE, placeholders), params, types);
    }

    @Override
    public List<BatchRun> staleRunning(Instant before) {
        return jdbc.query(SELECT_STALE,
                (rs, n) -> map(rs),
                new Object[]{S_RUNNING, before.toEpochMilli()});
    }

    @Override
    public void markLost(String id, String message, Instant now) {
        jdbc.update(MARK_LOST,
                new Object[]{S_FAILED, now.toEpochMilli(), now.toEpochMilli(), message, now.toEpochMilli(), id, S_RUNNING},
                new int[]{Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.VARCHAR, Types.BIGINT, Types.VARCHAR, Types.VARCHAR});
    }

    @Override
    public Optional<BatchRun> findByIdempotencyKey(String key) {
        List<String> ids = jdbc.query(FIND_IDEMPOTENCY,
                (rs, n) -> rs.getString(1),
                new Object[]{key});
        return ids.isEmpty() ? Optional.empty() : find(ids.getFirst());
    }

    @Override
    public void recordIdempotency(String key, String runId) {
        if (findByIdempotencyKey(key).isPresent()) {
            return;
        }
        try {
            jdbc.update(INSERT_IDEMPOTENCY, key, runId);
        } catch (RuntimeException e) {
            // 并发重复提交：别人先插了，按已存在的记录处理
            log.debug("幂等键已存在 {}: {}", key, e.getMessage());
        }
    }

    @Override
    public int runningCount() {
        return countByStatus(BatchRunStatus.RUNNING);
    }

    @Override
    public int queuedCount() {
        return countByStatus(BatchRunStatus.QUEUED);
    }

    private int countByStatus(BatchRunStatus status) {
        return jdbc.queryForObject(COUNT_BY_STATUS, Long.class, status.name()).intValue();
    }

    @Override
    public BatchRun claimNext(String owner) {
        return tx.execute(status -> claimOnConnection(owner));
    }

    @Override
    public BatchRun claimNextIfSlotAvailable(String owner, int maxConcurrent) {
        return tx.execute(status -> {
            // 名额检查 + 认领在同一把全局行锁内完成，跨实例也不会一起超员
            return jdbc.execute((ConnectionCallback<BatchRun>) conn -> {
                try {
                    DbLocks.lockWithTimeout(conn, DbLocks.DISPATCH, DISPATCH_LOCK_TIMEOUT_MS);
                } catch (SQLException e) {
                    // 等锁超时：本轮放弃认领，连接及时归还；下一轮扫描再试
                    status.setRollbackOnly();
                    return null;
                }
                if (jdbc.queryForObject(COUNT_BY_STATUS, Long.class, S_RUNNING)
                        >= maxConcurrent) {
                    status.setRollbackOnly();
                    return null;
                }
                return claimOnConnection(owner);
            });
        });
    }

    private BatchRun claimOnConnection(String owner) {
        List<String> ids = jdbc.query(SELECT_CLAIM_CANDIDATE,
                (rs, n) -> rs.getString(1),
                new Object[]{S_QUEUED});
        if (ids.isEmpty()) {
            return null;
        }
        String id = ids.getFirst();
        long now = System.currentTimeMillis();
        int changed = jdbc.update(CLAIM_RUN,
                new Object[]{S_RUNNING, owner, now, now, id, S_QUEUED},
                new int[]{Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.VARCHAR, Types.VARCHAR});
        // 多实例可能同时看到同一个候选；只有抢到 update 的那个实例真正执行
        if (changed == 0) {
            return null;
        }
        List<BatchRun> rows = jdbc.query(SELECT_BY_ID,
                (rs, n) -> map(rs),
                new Object[]{id});
        return rows.isEmpty() ? null : rows.getFirst();
    }

    @Override
    public void setHandle(String runId, String handle) {
        jdbc.update(SET_HANDLE,
                new Object[]{handle, System.currentTimeMillis(), runId},
                new int[]{Types.VARCHAR, Types.BIGINT, Types.VARCHAR});
    }

    private static BatchRun map(ResultSet rs) throws SQLException {
        Long finished = (Long) rs.getObject("finished_ms");
        Long duration = (Long) rs.getObject("duration_ms");
        Integer exit = (Integer) rs.getObject("exit_code");
        return new BatchRun(
                rs.getString("run_id"),
                rs.getString("job"),
                rs.getString("command"),
                BatchRunStatus.from(rs.getString("status")),
                exit,
                Instant.ofEpochMilli(rs.getLong("started_ms")),
                finished == null ? null : Instant.ofEpochMilli(finished),
                duration,
                rs.getString("log_file"),
                rs.getString("message"));
    }
}
