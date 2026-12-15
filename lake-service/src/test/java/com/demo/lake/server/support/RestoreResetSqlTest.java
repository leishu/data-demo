package com.demo.lake.server.support;

import com.demo.lake.common.sql.SqlScript;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 恢复后临时态重置模板的守卫（G03.DESIGN §3.2.6 第 5 步）。
 *
 * <p>两件事：① 模板清理的表与 {@link StateDbTables#EPHEMERAL} 双向相等；
 * ② 在 H2 上真实执行一遍，锁住 RUNNING → ABORTED + recoverable='Y'、
 * QUEUED → ABORTED + recoverable=NULL 以及各类临时态归零的语义。</p>
 */
class RestoreResetSqlTest {

    private static final Pattern TARGET = Pattern.compile(
            "(?is)^\\s*(?:TRUNCATE\\s+(?:TABLE\\s+)?|UPDATE\\s+)([A-Za-z0-9_.]+)");
    private static final String RESET_RESOURCE = "sql/state/60_restore_reset.sql";
    private static final long NOW_MS = 1_797_300_000_000L;

    private JdbcDataSource dataSource;
    private JdbcTemplate jdbc;

    @BeforeEach
    void setUp() {
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:restore-reset-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute(StateDbDdl.schemaBatch());
        jdbc.execute(StateDbDdl.schemaAudit());
        jdbc.execute(StateDbDdl.batchRuns());
        jdbc.execute(StateDbDdl.idempotency());
        jdbc.execute(StateDbDdl.batchCounters());
        jdbc.execute(StateDbDdl.batchLogLines());
        jdbc.execute(StateDbDdl.serverLocks());
        jdbc.execute(StateDbDdl.queryLeases());
        jdbc.execute(StateDbDdl.queryEvents());
        jdbc.execute(StateDbDdl.queryWindows());
        jdbc.execute(StateDbDdl.queryCounters());
        jdbc.execute(StateDbDdl.pipelineLocks());
        jdbc.execute(StateDbDdl.queryText());
    }

    /**
     * 模板里被 TRUNCATE / UPDATE 的表，除去只做「作废」的 batch_runs，必须与 EPHEMERAL 双向相等。
     * 只断言子集不够——少清一张表、或偷偷清掉审计/幂等表，都要在这里红。
     */
    @Test
    void 模板清理的表与EPHEMERAL双向相等() {
        Set<String> touched = new LinkedHashSet<>();
        int abortStatements = 0;
        for (String statement : SqlScript.split(SqlScript.readResource(RESET_RESOURCE))) {
            String sql = SqlScript.stripComments(statement).trim();
            Matcher matcher = TARGET.matcher(sql);
            assertTrue(matcher.find(), "每条重置语句都应能解析出目标表: " + sql);
            String table = matcher.group(1);
            if (StateDbTables.BATCH_RUNS.equals(table)) {
                abortStatements++;
                continue;
            }
            touched.add(table);
        }
        assertEquals(2, abortStatements, "batch_runs 应有两条 UPDATE：RUNNING 与 QUEUED 各一条");
        assertEquals(StateDbTables.EPHEMERAL, touched, "模板清理的表与 StateDbTables.EPHEMERAL 必须双向相等");

        for (String kept : List.of(StateDbTables.BATCH_RUNS, StateDbTables.BATCH_LOG_LINES,
                StateDbTables.IDEMPOTENCY, StateDbTables.QUERY_TEXT)) {
            assertFalse(StateDbTables.EPHEMERAL.contains(kept), "EPHEMERAL 不能包含保留表: " + kept);
        }
        assertEquals(7, StateDbTables.EPHEMERAL.size(), "EPHEMERAL 本期清单固定为七张表");
        assertTrue(jdbc.queryForObject("SELECT COUNT(*) FROM lake_batch.batch_runs", Integer.class) == 0);
    }

    @Test
    void RUNNING作废留recoverable且对账时间刷为now() {
        jdbc.update("INSERT INTO lake_batch.batch_runs (run_id, job, command, status, started_ms, updated_ms, "
                        + "heartbeat_ms, owner, handle, failure_class, run_seq) "
                        + "VALUES ('run-running', 'transform', '--job transform', 'RUNNING', ?, ?, ?, 'svc-a', "
                        + "'k8s-pod-1', 'NONE', 1)",
                NOW_MS - 5_000, NOW_MS - 1_000, NOW_MS - 1_000);

        executeReset();

        assertEquals("ABORTED", jdbc.queryForObject(
                "SELECT status FROM lake_batch.batch_runs WHERE run_id='run-running'", String.class));
        assertNull(jdbc.queryForObject(
                "SELECT exit_code FROM lake_batch.batch_runs WHERE run_id='run-running'", Integer.class));
        assertEquals(NOW_MS, jdbc.queryForObject(
                "SELECT finished_ms FROM lake_batch.batch_runs WHERE run_id='run-running'", Long.class));
        assertEquals(5_000L, jdbc.queryForObject(
                "SELECT duration_ms FROM lake_batch.batch_runs WHERE run_id='run-running'", Long.class));
        assertEquals(NOW_MS, jdbc.queryForObject(
                "SELECT updated_ms FROM lake_batch.batch_runs WHERE run_id='run-running'", Long.class),
                "updated_ms 必须刷成 now，否则会滑出 recoverable 对账窗口");
        assertEquals(NOW_MS, jdbc.queryForObject(
                "SELECT heartbeat_ms FROM lake_batch.batch_runs WHERE run_id='run-running'", Long.class));
        assertNull(jdbc.queryForObject(
                "SELECT handle FROM lake_batch.batch_runs WHERE run_id='run-running'", String.class));
        assertEquals("MANUAL", jdbc.queryForObject(
                "SELECT failure_class FROM lake_batch.batch_runs WHERE run_id='run-running'", String.class));
        assertEquals("Y", jdbc.queryForObject(
                "SELECT recoverable FROM lake_batch.batch_runs WHERE run_id='run-running'", String.class));
        String message = jdbc.queryForObject(
                "SELECT message FROM lake_batch.batch_runs WHERE run_id='run-running'", String.class);
        assertTrue(message.contains("restore"), "message 应说明是恢复重置: " + message);
    }

    @Test
    void QUEUED取消不留recoverable且其它运行不受影响() {
        jdbc.update("INSERT INTO lake_batch.batch_runs (run_id, job, command, status, started_ms, updated_ms, "
                        + "heartbeat_ms, owner, handle, failure_class, run_seq) "
                        + "VALUES ('run-queued', 'quality', '--job quality', 'QUEUED', ?, ?, ?, 'svc-a', "
                        + "'k8s-pod-2', 'NONE', 1)",
                NOW_MS - 3_000, NOW_MS - 1_000, NOW_MS - 1_000);
        jdbc.update("INSERT INTO lake_batch.batch_runs (run_id, job, command, status, started_ms, finished_ms, "
                        + "updated_ms, heartbeat_ms, owner, exit_code, failure_class, run_seq) "
                        + "VALUES ('run-done', 'show', '--job show', 'SUCCEEDED', ?, ?, ?, ?, 'svc-a', 0, " + "'NONE', 1)",
                NOW_MS - 9_000, NOW_MS - 8_000, NOW_MS - 8_000, NOW_MS - 8_000);

        executeReset();

        assertEquals("ABORTED", jdbc.queryForObject(
                "SELECT status FROM lake_batch.batch_runs WHERE run_id='run-queued'", String.class));
        assertNull(jdbc.queryForObject(
                "SELECT recoverable FROM lake_batch.batch_runs WHERE run_id='run-queued'", String.class));
        assertEquals(0L, jdbc.queryForObject(
                "SELECT duration_ms FROM lake_batch.batch_runs WHERE run_id='run-queued'", Long.class));
        assertEquals("MANUAL", jdbc.queryForObject(
                "SELECT failure_class FROM lake_batch.batch_runs WHERE run_id='run-queued'", String.class));
        assertEquals("SUCCEEDED", jdbc.queryForObject(
                "SELECT status FROM lake_batch.batch_runs WHERE run_id='run-done'", String.class));
        assertEquals("NONE", jdbc.queryForObject(
                "SELECT failure_class FROM lake_batch.batch_runs WHERE run_id='run-done'", String.class));
        assertEquals(NOW_MS - 8_000, jdbc.queryForObject(
                "SELECT updated_ms FROM lake_batch.batch_runs WHERE run_id='run-done'", Long.class));
    }

    @Test
    void 临时态清零而幂等日志与审计原文保留() {
        jdbc.update("INSERT INTO lake_batch.server_locks (name) VALUES ('submit')");
        jdbc.update("INSERT INTO lake_batch.query_leases (permit_id, client, acquired_ms, expires_ms) "
                + "VALUES ('p1', 'operator', 1, 2)");
        jdbc.update("INSERT INTO lake_batch.query_windows (client, bucket_ms, used) VALUES ('operator', 1, 3)");
        jdbc.update("INSERT INTO lake_batch.query_counters (shard, used) VALUES (0, 2)");
        jdbc.update("INSERT INTO lake_batch.query_events (client, at_ms) VALUES ('operator', 1)");
        jdbc.update("INSERT INTO lake_batch.batch_counters (name, used) VALUES ('running', 3)");
        jdbc.update("INSERT INTO lake_batch.batch_pipeline_locks (lock_key, owner_run_id, acquired_ms, updated_ms) "
                + "VALUES ('orders', 'run-running', 1, 1)");
        jdbc.update("INSERT INTO lake_batch.idempotency (idem_key, run_id) VALUES ('key-1', 'run-done')");
        jdbc.update("INSERT INTO lake_batch.batch_log_lines (run_id, seq, line, at_ms) "
                + "VALUES ('run-done', 1, 'hello', 1)");
        jdbc.update("INSERT INTO lake_audit.query_text (event_id, actor, at_ms, expires_at, key_id, redacted) "
                + "VALUES ('evt-1', 'operator', 1, 2, 'k1', FALSE)");

        executeReset();

        for (String table : List.of(StateDbTables.SERVER_LOCKS, StateDbTables.QUERY_LEASES,
                StateDbTables.QUERY_WINDOWS, StateDbTables.QUERY_COUNTERS, StateDbTables.QUERY_EVENTS)) {
            assertEquals(0, count(table), table + " 应被清空");
        }
        assertEquals(0, jdbc.queryForObject(
                "SELECT used FROM lake_batch.batch_counters WHERE name='running'", Integer.class));
        assertNull(jdbc.queryForObject(
                "SELECT owner_run_id FROM lake_batch.batch_pipeline_locks WHERE lock_key='orders'", String.class));
        assertNull(jdbc.queryForObject(
                "SELECT acquired_ms FROM lake_batch.batch_pipeline_locks WHERE lock_key='orders'", Long.class));
        assertEquals(NOW_MS, jdbc.queryForObject(
                "SELECT updated_ms FROM lake_batch.batch_pipeline_locks WHERE lock_key='orders'", Long.class));

        assertEquals(1, count(StateDbTables.IDEMPOTENCY), "幂等键保留");
        assertEquals(1, count(StateDbTables.BATCH_LOG_LINES), "排障日志保留");
        assertEquals(1, count(StateDbTables.QUERY_TEXT), "审计原文保留");
    }

    private void executeReset() {
        for (String statement : StateDbDdl.restoreResetStatements(NOW_MS)) {
            jdbc.execute(statement);
        }
    }

    private int count(String table) {
        Integer value = jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return value == null ? 0 : value;
    }
}
