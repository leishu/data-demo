package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.common.batch.RunSemantics;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.support.DbLocks;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * 用 Postgres 存运行态（复用 infra 的元数据库；数据库访问走 `spring-jdbc` 的
 * `JdbcTemplate` / `TransactionTemplate`，不引入新的数据库组件）。
 *
 * <p>表在服务启动时幂等创建；SQL 全是固定语句 + 占位符，没有 SQL 注入面。
 * 每条记录带 owner / heartbeat_ms：心跳只由「执行器还活着」的 run 续期，失联的对账后落终态。</p>
 *
 * <p>调度并发闸门在 {@code batch_counters} 上条件加一，终态/失联时减一；认领候选在 Postgres 下用
 * {@code FOR UPDATE SKIP LOCKED}，多实例可以并行扫队列而不互相抢同一把全局锁。H2 单测下退回普通 SELECT，
 * 由条件 UPDATE 保证只有一个实例认领成功。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JdbcRunStateStore implements RunStateStore {

    private static final String TABLE = StateDbTables.BATCH_RUNS;
    private static final String BATCH_COUNTERS = StateDbTables.BATCH_COUNTERS;
    private static final String RUNNING_NAME = "running";
    /** 调度在后台线程跑：等锁也要有上限，否则一条卡住的事务会长期占着状态库连接 */
    private static final long DISPATCH_LOCK_TIMEOUT_MS = 3_000;
    /** 提交也要等锁：脚本猛刷接口时不许把状态库连接全堵在提交锁上 */
    private static final long SUBMIT_LOCK_TIMEOUT_MS = 3_000;
    /** SQL 里的状态字面量统一取自枚举，避免与 Java 侧定义漂移 */
    private static final String S_RUNNING = BatchRunStatus.RUNNING.name();
    private static final String S_QUEUED = BatchRunStatus.QUEUED.name();
    private static final String S_SUCCEEDED = BatchRunStatus.SUCCEEDED.name();
    private static final String S_FAILED = BatchRunStatus.FAILED.name();
    private static final String S_TIMEOUT = BatchRunStatus.TIMEOUT.name();
    private static final String S_ABORTED = BatchRunStatus.ABORTED.name();

    private static final String SELECT = """
            SELECT run_id, job, command, status, exit_code, started_ms, queued_ms,
            finished_ms, duration_ms, log_file, message, logical_date, run_kind, failure_class,
            run_seq FROM %s
            """.formatted(TABLE);

    private static final String INSERT_RUN = """
            INSERT INTO %s (run_id, job, command, status, exit_code,
            started_ms, queued_ms, finished_ms, duration_ms, log_file, message,
            logical_date, run_kind, failure_class, run_seq, owner, heartbeat_ms, updated_ms)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """.formatted(TABLE);

    // insert 各列的类型：null 值按列类型 setNull（默认推断会丢失列类型，跨 H2/Postgres 不稳）
    private static final int[] INSERT_RUN_TYPES = new int[]{
            Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.INTEGER,
            Types.BIGINT, Types.BIGINT, Types.BIGINT, Types.BIGINT, Types.VARCHAR,
            Types.VARCHAR, Types.DATE, Types.VARCHAR, Types.VARCHAR, Types.INTEGER,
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
    private static final String SELECT_BY_LOGICAL = SELECT
            + " WHERE job=? AND logical_date=? AND run_kind=? ORDER BY started_ms DESC LIMIT 1";
    private static final String SELECT_LATEST_BY_LOGICAL = SELECT
            + " WHERE job=? AND logical_date=? ORDER BY started_ms DESC LIMIT 1";
    private static final String SELECT_RECENT = SELECT + " ORDER BY started_ms DESC LIMIT ?";
    private static final String SELECT_RECENT_BY_LOGICAL_DATE = SELECT
            + " WHERE logical_date BETWEEN ? AND ? ORDER BY started_ms DESC LIMIT ?";
    /** 提交锁内分配 run_seq：同一个 (job, 逻辑日, 运行类型) 下取下一个序号 */
    private static final String SELECT_NEXT_RUN_SEQ = """
            SELECT COALESCE(MAX(run_seq),0)+1 FROM %s WHERE job=? AND logical_date=? AND run_kind=?
            """.formatted(TABLE);
    /** 依赖门问的是「这个日子成功过没有」，不是「最后一次成没成功」；不限 run_kind */
    private static final String SELECT_SUCCEEDED = """
            SELECT 1 FROM %s WHERE job=? AND logical_date=? AND status=? LIMIT 1
            """.formatted(TABLE);

    private static final String SELECT_STALE = SELECT + " WHERE status=? AND heartbeat_ms < ? ORDER BY started_ms";
    /** 只捞「终态由服务侧产生」的记录：湖表终态到达后由对账覆盖并清掉标记，不会重复查 Trino */
    private static final String SELECT_RECOVERABLE = SELECT
            + " WHERE recoverable='Y' AND updated_ms >= ? ORDER BY updated_ms LIMIT ?";
    private static final String FINISH_RUN = """
            UPDATE %s SET status=?, exit_code=?, finished_ms=?,
            duration_ms=?, message=?, updated_ms=?, failure_class=? WHERE run_id=? AND status=?
            """.formatted(TABLE);
    /**
     * 同一逻辑运行的失败重试：保持 run_id 不变，把终态字段清空后重新排队。
     * 唯一约束 (job, logical_date, run_kind, run_seq) 因此仍然成立，调度器的重试不会拿到旧的 FAILED 记录。
     *
     * <p>只对「不能重跑」的作业走这条路（服务层只在独占语义下调用）：只读作业的第二次运行
     * 应该是一条新记录，用它自己失败过的那条重排会丢掉「第 1 次失败」的历史。</p>
     */
    private static final String REQUEUE_RUN = """
            UPDATE %s SET status=?, exit_code=NULL, finished_ms=NULL, duration_ms=NULL,
            message=?, failure_class=NULL, handle=NULL, recoverable='N',
            started_ms=?, queued_ms=?, heartbeat_ms=?, updated_ms=?
            WHERE run_id=? AND status IN (?,?,?)
            """.formatted(TABLE);
    /** 停机/取消产生的 ABORTED 不是作业真实终态：留标记等对账从湖表拿回真相 */
    private static final String FINISH_RECOVERABLE_RUN = """
            UPDATE %s SET status=?, exit_code=?, finished_ms=?,
            duration_ms=?, message=?, updated_ms=?, recoverable='Y', failure_class=? WHERE run_id=? AND status=?
            """.formatted(TABLE);
    /** 采纳湖表终态：名额在落服务侧终态时已经归还，这里不能再动 batch_counters */
    private static final String ADOPT_TERMINAL = """
            UPDATE %s SET status=?, exit_code=?, finished_ms=?,
            duration_ms=?, message=?, updated_ms=?, recoverable=NULL, failure_class=? WHERE run_id=?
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
            duration_ms=? - started_ms, message=?, updated_ms=?, recoverable='Y', failure_class='MANUAL'
            WHERE run_id=? AND status=?
            """.formatted(TABLE);
    private static final String COUNT_BY_STATUS = "SELECT COUNT(*) FROM " + TABLE + " WHERE status=?";
    /**
     * 日常优先于回填：BACKFILL 排在后面；同优先级按入队时间先进先出。
     * 取一批候选而不是 LIMIT 1：管道租约被占的候选可以跳过，避免队头阻塞后面的只读作业。
     */
    private static final String SELECT_CLAIM_CANDIDATE = """
            SELECT run_id, job FROM %s
            WHERE status=? ORDER BY CASE WHEN run_kind='BACKFILL' THEN 1 ELSE 0 END, started_ms LIMIT 8
            """.formatted(TABLE);
    /** 回填名额已满：候选里排除 BACKFILL，日常仍可继续认领 */
    private static final String SELECT_CLAIM_CANDIDATE_NO_BACKFILL = """
            SELECT run_id, job FROM %s
            WHERE status=? AND (run_kind IS NULL OR run_kind<>'BACKFILL')
            ORDER BY started_ms LIMIT 8
            """.formatted(TABLE);
    /** 认领时把 started_ms 改成真正的执行开始时刻，入队时刻挪到 queued_ms（排队耗时不再混进执行耗时） */
    private static final String CLAIM_RUN = """
            UPDATE %s SET status=?, owner=?, heartbeat_ms=?, updated_ms=?,
            started_ms=?, queued_ms=started_ms WHERE run_id=? AND status=?
            """.formatted(TABLE);
    private static final String SELECT_CLAIM_CANDIDATE_SKIP = SELECT_CLAIM_CANDIDATE + " FOR UPDATE SKIP LOCKED";
    private static final String SELECT_CLAIM_CANDIDATE_NO_BACKFILL_SKIP =
            SELECT_CLAIM_CANDIDATE_NO_BACKFILL + " FOR UPDATE SKIP LOCKED";
    private static final String COUNT_RUNNING_BACKFILL =
            "SELECT COUNT(*) FROM " + TABLE + " WHERE status=? AND run_kind=?";
    private static final String FIND_HANDLE = "SELECT handle FROM " + TABLE + " WHERE run_id=?";
    private static final String INSERT_RUNNING_COUNTER = "INSERT INTO " + BATCH_COUNTERS + " (name, used) VALUES (?,0)";
    private static final String TAKE_RUNNING =
            "UPDATE " + BATCH_COUNTERS + " SET used=used+1 WHERE name=? AND used<?";
    private static final String RELEASE_RUNNING =
            "UPDATE " + BATCH_COUNTERS + " SET used=used-1 WHERE name=? AND used>0";
    /** 与 TAKE/RELEASE_RUNNING 抢同一行锁：对账重算时认领和终态减一都不会插进来 */
    private static final String LOCK_RUNNING = "SELECT used FROM " + BATCH_COUNTERS + " WHERE name=? FOR UPDATE";
    private static final String SYNC_RUNNING =
            "UPDATE " + BATCH_COUNTERS + " SET used=(SELECT COUNT(*) FROM " + TABLE + " WHERE status=?) WHERE name=?";
    private static final String SET_HANDLE = "UPDATE " + TABLE + " SET handle=?, updated_ms=? WHERE run_id=?";

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;
    @Qualifier("stateTx")
    private final TransactionTemplate tx;
    private final PipelineLeaseStore leases;
    private final LakeProperties properties;
    /** H2 不支持 SKIP LOCKED，认领时按数据库类型选择 SQL */
    private volatile boolean postgres;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.batchRuns());
            // 与新增列无关的索引先建；老版本 H2 可能不支持 IF NOT EXISTS，缺了只影响性能
            executeIndex(StateDbDdl.batchRunsIndex(), "batch_runs_started");
            executeIndex(StateDbDdl.batchRunsStatusIndex(), "batch_runs_status_started");
            // 老库升级：幂等/调度引入的新列按需补上（Postgres 与 H2 都支持 information_schema）
            ensureColumn("handle", StateDbDdl.batchRunsAddHandle());
            ensureColumn("queued_ms", StateDbDdl.batchRunsAddQueued());
            ensureColumn("recoverable", StateDbDdl.batchRunsAddRecoverable());
            ensureColumn("logical_date", StateDbDdl.batchRunsAddLogicalDate());
            ensureColumn("run_kind", StateDbDdl.batchRunsAddRunKind());
            ensureColumn("failure_class", StateDbDdl.batchRunsAddFailureClass());
            ensureColumn("run_seq", StateDbDdl.batchRunsAddRunSeq());
            // 必须等逻辑日/运行类型/序号补完再建，否则新装与首次升级都会因列不存在而失败。
            // 先删三列版本（它等价于「每类每天一条」，会挡住只读作业的第二次运行）再建四列版本：
            // 老库不删的话 CREATE ... IF NOT EXISTS 建的是另一个名字，旧索引仍然生效。
            executeIndex(StateDbDdl.batchRunsDropLegacyLogicalIndex(), "uq_batch_runs_logical");
            executeIndex(StateDbDdl.batchRunsLogicalIndex(), "uq_batch_runs_logical_seq");
            jdbc.execute(StateDbDdl.idempotency());
            jdbc.execute(StateDbDdl.batchCounters());
            DbLocks.ensure(jdbc.getDataSource(), DbLocks.SUBMIT, DbLocks.DISPATCH);
            leases.ensure(LakeJobs.ORDERS_PIPELINE);
            try {
                jdbc.update(INSERT_RUNNING_COUNTER, RUNNING_NAME);
            } catch (DataAccessException duplicate) {
                // 计数器行已存在
            }
            // 升级/重启时以真实 RUNNING 记录为准重建计数；之后由认领与终态回调增量维护
            jdbc.update(SYNC_RUNNING, S_RUNNING, RUNNING_NAME);
            String product = jdbc.execute((ConnectionCallback<String>) conn ->
                    conn.getMetaData().getDatabaseProductName());
            postgres = product != null && product.toLowerCase(Locale.ROOT).contains("postgres");
            log.info("运行状态表就绪: {}", TABLE);
        } catch (DataAccessException e) {
            // 不阻止启动：infra 没起时只读查询还能用，批作业接口会返回 503
            log.warn("运行状态表初始化失败（批作业接口暂不可用）: {}", e.getMessage());
        }
    }

    /** 索引是优化/兜底：老 H2 不支持 IF NOT EXISTS 时只记一条提示，不阻止启动 */
    private void executeIndex(String ddl, String name) {
        try {
            jdbc.execute(ddl);
        } catch (DataAccessException e) {
            log.debug("索引 {} 创建失败（不影响启动）: {}", name, e.getMessage());
        }
    }

    private void ensureColumn(String name, String ddl) {
        if (columnExists(name)) {
            return;
        }
        try {
            jdbc.execute(String.format(ADD_COLUMN, ddl));
        } catch (DataAccessException e) {
            // 多实例同时升级：另一个实例刚加过这一列，重新确认后继续，别让整个 init 失败
            if (columnExists(name)) {
                log.debug("列已由其他实例添加: {}", name);
                return;
            }
            throw e;
        }
    }

    private boolean columnExists(String name) {
        return !jdbc.query(FIND_COLUMN, (rs, n) -> rs.getLong(1), new Object[]{name}).isEmpty();
    }

    @Override
    public void insert(BatchRun run, String owner) {
        jdbc.update(INSERT_RUN, bindRun(run, owner), INSERT_RUN_TYPES);
    }

    @Override
    public String insertWithIdempotency(
            BatchRun run,
            String owner,
            String key) {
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

    @Override
    public BatchRun submitQueued(
            BatchRun run,
            String owner,
            String key,
            int maxQueued,
            RunSemantics semantics) {
        try {
            return submitQueuedInLock(run, owner, key, maxQueued, semantics);
        } catch (DuplicateKeyException e) {
            // 唯一约束事务已回滚：在新事务里回查，命中就返回已有记录，而不是把 503 抛给客户端。
            // 先按幂等键查：可重复执行的作业同一天有多条记录，按逻辑运行回落可能拿到另一条。
            if (key != null) {
                BatchRun byKey = findByIdempotencyKey(key).orElse(null);
                if (byKey != null) {
                    return byKey;
                }
            }
            if (run.logicalDate() == null || run.runKind() == null) {
                throw e;
            }
            return findByLogicalRun(run.job(), run.logicalDate(), run.runKind()).orElseThrow(() -> e);
        }
    }

    private BatchRun submitQueuedInLock(
            BatchRun run,
            String owner,
            String key,
            int maxQueued,
            RunSemantics semantics) {
        return tx.execute(status -> jdbc.execute((ConnectionCallback<BatchRun>) conn -> {
            // 全局提交锁：幂等键、逻辑运行回查、run_seq 分配、队列深度、插入必须在同一临界区，
            // 否则并发提交会一起穿过深度检查，或者两个只读运行抢到同一个序号
            DbLocks.lockWithTimeout(conn, DbLocks.SUBMIT, SUBMIT_LOCK_TIMEOUT_MS);
            if (key != null) {
                List<String> existing = jdbc.query(
                        FIND_IDEMPOTENCY,
                        (rs, n) -> rs.getString(1),
                        new Object[]{key});
                if (!existing.isEmpty()) {
                    return findByRunId(existing.getFirst());
                }
            }
            // 不能重跑的作业：同一 (job, 逻辑日, 运行类型) 只能有一条，客户端换了 Idempotency-Key 也不能重复插。
            // 可重复执行的作业跳过这一步，由 run_seq 分配出第二条记录。
            if (!semantics.allowsRepeatRuns() && run.logicalDate() != null && run.runKind() != null) {
                List<String> byLogical = jdbc.query(
                        SELECT_BY_LOGICAL,
                        (rs, n) -> rs.getString("run_id"),
                        run.job(),
                        Date.valueOf(run.logicalDate()),
                        run.runKind().name());
                if (!byLogical.isEmpty()) {
                    return findByRunId(byLogical.getFirst());
                }
            }
            int queued = jdbc.queryForObject(COUNT_BY_STATUS, Long.class, S_QUEUED).intValue();
            if (queued >= Math.max(0, maxQueued)) {
                return null;
            }
            int runSeq = nextRunSeq(run);
            // 唯一约束是最后一道防线：老实例/绕过提交锁的写入命中时，外层回查已有记录
            jdbc.update(INSERT_RUN, bindRun(run, owner, runSeq), INSERT_RUN_TYPES);
            if (key != null) {
                jdbc.update(INSERT_IDEMPOTENCY, key, run.id());
            }
            return findByRunId(run.id());
        }));
    }

    /**
     * 分配「同一逻辑日的第几次」：业务写入作业只有一次机会（唯一约束会挡住第二次），
     * 只读/审计作业在提交锁内递增，所以并发提交也不会撞号。
     */
    private int nextRunSeq(BatchRun run) {
        if (run.logicalDate() == null || run.runKind() == null) {
            return 1;
        }
        Integer next = jdbc.queryForObject(SELECT_NEXT_RUN_SEQ, Integer.class,
                run.job(), Date.valueOf(run.logicalDate()), run.runKind().name());
        return next == null ? 1 : next;
    }

    /** 刚写入/命中的记录必须读回来：run_seq 是存储层分配的，服务层构造的对象里没有值 */
    private BatchRun findByRunId(String runId) {
        List<BatchRun> rows = jdbc.query(SELECT_BY_ID, (rs, n) -> map(rs), new Object[]{runId});
        if (rows.isEmpty()) {
            throw new IllegalStateException("运行记录刚写入却查不到: " + runId);
        }
        return rows.getFirst();
    }

    @Override
    public boolean requeue(BatchRun run, int maxQueued) {
        return tx.execute(status -> jdbc.execute((ConnectionCallback<Boolean>) conn -> {
            DbLocks.lockWithTimeout(conn, DbLocks.SUBMIT, SUBMIT_LOCK_TIMEOUT_MS);
            int queued = jdbc.queryForObject(COUNT_BY_STATUS, Long.class, S_QUEUED).intValue();
            if (queued >= Math.max(0, maxQueued)) {
                return false;
            }
            long now = System.currentTimeMillis();
            int changed = jdbc.update(REQUEUE_RUN,
                    S_QUEUED, "重新排队（重试）",
                    now, now, now, now,
                    run.id(), S_FAILED, S_TIMEOUT, S_ABORTED);
            // 不在这里释放租约：FAILED 可能是 markLost 写的，而旧执行器未必已停。
            // 正常失败的 finish 已经释放；失联留下的 owner 由调度器确认停止后才释放。
            return changed == 1;
        }));
    }

    private static Object[] bindRun(BatchRun run, String owner) {
        return bindRun(run, owner, run.runSeq() == null ? 1 : run.runSeq());
    }

    private static Object[] bindRun(
            BatchRun run,
            String owner,
            int runSeq) {
        long now = System.currentTimeMillis();
        return new Object[]{
                run.id(),
                run.job(),
                run.command(),
                run.status() == null ? null : run.status().name(),
                run.exitCode(),
                run.startedAt().toEpochMilli(),
                run.queuedAt() == null ? run.startedAt().toEpochMilli() : run.queuedAt().toEpochMilli(),
                run.finishedAt() == null ? null : run.finishedAt().toEpochMilli(),
                run.durationMs(),
                run.logFile(),
                run.message(),
                run.logicalDate() == null ? null : Date.valueOf(run.logicalDate()),
                run.runKind() == null ? null : run.runKind().name(),
                run.failureClass() == null ? null : run.failureClass().name(),
                runSeq,
                owner,
                now,
                now,
        };
    }

    @Override
    public void finish(BatchRun run) {
        String runningSql = run.status() == BatchRunStatus.ABORTED ? FINISH_RECOVERABLE_RUN : FINISH_RUN;
        tx.executeWithoutResult(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
            // 名额归还和终态写入同一事务：第二步失败时第一步一起回滚，used 不会永久泄漏
            lockRunningCounter();
            int changed = jdbc.update(runningSql, bindFinish(run, S_RUNNING), FINISH_TYPES);
            if (changed == 1) {
                releaseRunning();
            } else {
                // 排队中取消：没占过名额，只把 QUEUED 改成终态；作业从未执行，也不标 recoverable
                jdbc.update(FINISH_RUN, bindFinish(run, S_QUEUED), FINISH_TYPES);
            }
            releaseLease(run);
            return null;
        }));
    }

    private static Object[] bindFinish(BatchRun run, String expectedStatus) {
        long now = System.currentTimeMillis();
        return new Object[]{
                run.status() == null ? null : run.status().name(),
                run.exitCode(),
                run.finishedAt() == null ? now : run.finishedAt().toEpochMilli(),
                run.durationMs(),
                run.message(),
                now,
                run.failureClass() == null ? null : run.failureClass().name(),
                run.id(),
                expectedStatus,
        };
    }

    private static final int[] FINISH_TYPES = new int[]{
            Types.VARCHAR, Types.INTEGER, Types.BIGINT, Types.BIGINT, Types.VARCHAR,
            Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR};

    private void lockRunningCounter() {
        // SELECT ... FOR UPDATE 与认领的条件加一、终态减一抢同一行，确保重算窗口里没有并发写入
        jdbc.queryForObject(LOCK_RUNNING, Long.class, RUNNING_NAME);
    }

    @Override
    public Optional<BatchRun> find(String id) {
        List<BatchRun> rows = jdbc.query(SELECT_BY_ID,
                (rs, n) -> map(rs),
                new Object[]{id});
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    @Override
    public Optional<BatchRun> findByLogicalRun(
            String job,
            LocalDate logicalDate,
            RunKind runKind) {
        List<BatchRun> rows = jdbc.query(SELECT_BY_LOGICAL,
                (rs, n) -> map(rs),
                new Object[]{job, Date.valueOf(logicalDate), runKind.name()});
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    @Override
    public Optional<BatchRun> findLatestByLogicalDate(String job, LocalDate logicalDate) {
        List<BatchRun> rows = jdbc.query(SELECT_LATEST_BY_LOGICAL,
                (rs, n) -> map(rs),
                new Object[]{job, Date.valueOf(logicalDate)});
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    @Override
    public boolean hasSucceeded(String job, LocalDate logicalDate) {
        if (logicalDate == null) {
            return false;
        }
        List<Integer> hits = jdbc.query(SELECT_SUCCEEDED,
                (rs, n) -> rs.getInt(1),
                new Object[]{job, Date.valueOf(logicalDate), S_SUCCEEDED});
        return !hits.isEmpty();
    }

    @Override
    public List<BatchRun> recent(int limit) {
        return jdbc.query(SELECT_RECENT,
                (rs, n) -> map(rs),
                new Object[]{limit});
    }

    @Override
    public List<BatchRun> recentByLogicalDate(
            LocalDate from,
            LocalDate to,
            int limit) {
        return jdbc.query(SELECT_RECENT_BY_LOGICAL_DATE,
                (rs, n) -> map(rs),
                new Object[]{Date.valueOf(from), Date.valueOf(to), limit});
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
    public void markLost(
            String id,
            String message,
            Instant now) {
        tx.executeWithoutResult(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
            lockRunningCounter();
            int changed = jdbc.update(MARK_LOST,
                    new Object[]{S_FAILED, now.toEpochMilli(), now.toEpochMilli(), message,
                            now.toEpochMilli(), id, S_RUNNING},
                    new int[]{Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.VARCHAR,
                            Types.BIGINT, Types.VARCHAR, Types.VARCHAR});
            if (changed == 1) {
                releaseRunning();
                // 不释放租约：连续失联只说明状态库没收到终态，不能证明子进程 / Pod 已停。
                // 保留 owner 让调度器走「先杀后抢」，未确认前宁可让管道占用等人工处理。
            }
            return null;
        }));
    }

    /** 终态与释放租约同事务：状态改了但租约没放，整批回滚，避免租约永久泄漏 */
    private void releaseLease(
            BatchRun run) {
        String lockKey = LakeJobs.lockKeyOf(run.job());
        if (lockKey != null) {
            leases.release(lockKey, run.id());
        }
    }

    /** 终态只减一次：UPDATE 带 RUNNING 条件，重复回调不会把计数扣成负数 */
    private void releaseRunning() {
        jdbc.update(RELEASE_RUNNING, RUNNING_NAME);
    }

    /**
     * 按真实 RUNNING 记录重算计数器，兜底修掉历史遗留的泄漏（例如旧版本只落终态没减计数）。
     * 与认领/终态共用计数器行锁，重算出来的值不会被并发写入覆盖。
     */
    @Override
    public void syncRunningCounter() {
        tx.executeWithoutResult(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
            lockRunningCounter();
            jdbc.update(SYNC_RUNNING, S_RUNNING, RUNNING_NAME);
            return null;
        }));
    }

    @Override
    public List<BatchRun> recoverableTerminals(Instant since, int limit) {
        return jdbc.query(SELECT_RECOVERABLE,
                (rs, n) -> map(rs),
                new Object[]{since.toEpochMilli(), Math.max(1, limit)});
    }

    @Override
    public void adoptTerminal(BatchRun archived) {
        tx.executeWithoutResult(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
            jdbc.update(ADOPT_TERMINAL,
                    new Object[]{
                            archived.status() == null ? null : archived.status().name(),
                            archived.exitCode(),
                            archived.finishedAt() == null
                                    ? System.currentTimeMillis() : archived.finishedAt().toEpochMilli(),
                            archived.durationMs(),
                            archived.message(),
                            System.currentTimeMillis(),
                            archived.failureClass() == null ? null : archived.failureClass().name(),
                            archived.id()},
                    new int[]{Types.VARCHAR, Types.INTEGER, Types.BIGINT, Types.BIGINT, Types.VARCHAR,
                            Types.BIGINT, Types.VARCHAR, Types.VARCHAR});
            // 湖表终态是作业自己写的，说明该写者已停；与放锁放在同一事务
            releaseLease(archived);
            return null;
        }));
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
    public int runningBackfillCount() {
        return jdbc.queryForObject(COUNT_RUNNING_BACKFILL, Long.class,
                S_RUNNING, RunKind.BACKFILL.name()).intValue();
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
        return claimNextIfSlotAvailable(owner, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    @Override
    public BatchRun claimNextIfSlotAvailable(String owner, int maxConcurrent) {
        return claimNextIfSlotAvailable(owner, maxConcurrent, Integer.MAX_VALUE);
    }

    @Override
    public BatchRun claimNextIfSlotAvailable(
            String owner,
            int maxConcurrent,
            int maxBackfillConcurrent) {
        return tx.execute(status -> jdbc.execute((ConnectionCallback<BatchRun>) conn -> {
            DbLocks.setLockTimeout(conn, DISPATCH_LOCK_TIMEOUT_MS);
            // 条件加一就是名额闸门：满了不扣，跨实例也不会一起超员
            int taken = jdbc.update(TAKE_RUNNING, RUNNING_NAME, Math.max(1, maxConcurrent));
            if (taken == 0) {
                status.setRollbackOnly();
                return null;
            }
            BatchRun claimed = claimOnConnection(owner, maxBackfillConcurrent);
            if (claimed == null) {
                // 队列空或候选被别人抢走：连同计数一起回滚，别留下幽灵名额
                status.setRollbackOnly();
                return null;
            }
            String lockKey = LakeJobs.lockKeyOf(claimed.job());
            if (lockKey != null) {
                // 条件 UPDATE 命中行数就是互斥保证；失败时连同认领与名额一起回滚。
                // 只有 owner 为空才放行，心跳/终态不能替代「写者已停止」的确认。
                if (!leases.acquire(lockKey, claimed.id(), Instant.now())) {
                    status.setRollbackOnly();
                    return null;
                }
            }
            return claimed;
        }));
    }

    private BatchRun claimOnConnection(
            String owner,
            int maxBackfillConcurrent) {
        boolean backfillFull = maxBackfillConcurrent > 0
                && runningBackfillCount() >= maxBackfillConcurrent;
        String candidateSql;
        if (backfillFull) {
            candidateSql = postgres
                    ? SELECT_CLAIM_CANDIDATE_NO_BACKFILL_SKIP
                    : SELECT_CLAIM_CANDIDATE_NO_BACKFILL;
        } else {
            candidateSql = postgres ? SELECT_CLAIM_CANDIDATE_SKIP : SELECT_CLAIM_CANDIDATE;
        }
        List<ClaimCandidate> candidates = jdbc.query(candidateSql,
                (rs, n) -> new ClaimCandidate(rs.getString(1), rs.getString(2)),
                new Object[]{S_QUEUED});
        for (ClaimCandidate candidate : candidates) {
            String lockKey = LakeJobs.lockKeyOf(candidate.job());
            if (lockKey != null) {
                var held = leases.find(lockKey);
                if (held.isPresent() && held.get().ownerRunId() != null) {
                    // 管道被占：跳过这一条，后面的只读作业仍可被认领。
                    // 真正的互斥仍然由 acquire 的条件 UPDATE 保证，这里只是避免队头阻塞。
                    continue;
                }
            }
            long now = System.currentTimeMillis();
            int changed = jdbc.update(CLAIM_RUN,
                    new Object[]{S_RUNNING, owner, now, now, now, candidate.id(), S_QUEUED},
                    new int[]{Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.BIGINT,
                            Types.VARCHAR, Types.VARCHAR});
            // 多实例可能同时看到同一个候选；只有抢到 update 的那个实例真正执行
            if (changed == 0) {
                continue;
            }
            List<BatchRun> rows = jdbc.query(SELECT_BY_ID,
                    (rs, n) -> map(rs),
                    new Object[]{candidate.id()});
            if (!rows.isEmpty()) {
                return rows.getFirst();
            }
        }
        return null;
    }

    private record ClaimCandidate(
            String id,
            String job) {
    }

    @Override
    public void setHandle(String runId, String handle) {
        jdbc.update(SET_HANDLE,
                new Object[]{handle, System.currentTimeMillis(), runId},
                new int[]{Types.VARCHAR, Types.BIGINT, Types.VARCHAR});
    }

    @Override
    public Optional<String> findHandle(String runId) {
        List<String> handles = jdbc.query(FIND_HANDLE,
                (rs, n) -> rs.getString(1),
                new Object[]{runId});
        return handles.isEmpty() ? Optional.empty() : Optional.ofNullable(handles.getFirst());
    }

    private static BatchRun map(ResultSet rs) throws SQLException {
        Long finished = (Long) rs.getObject("finished_ms");
        Long duration = (Long) rs.getObject("duration_ms");
        Long queued = (Long) rs.getObject("queued_ms");
        Integer exit = (Integer) rs.getObject("exit_code");
        Date logicalDate = rs.getDate("logical_date");
        String runKind = rs.getString("run_kind");
        String failureClass = rs.getString("failure_class");
        Integer runSeq = (Integer) rs.getObject("run_seq");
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
                rs.getString("message"),
                queued == null ? null : Instant.ofEpochMilli(queued),
                logicalDate == null ? null : logicalDate.toLocalDate(),
                runKind == null ? null : RunKind.valueOf(runKind),
                failureClass == null ? null : FailureClass.valueOf(failureClass),
                runSeq);
    }
}
