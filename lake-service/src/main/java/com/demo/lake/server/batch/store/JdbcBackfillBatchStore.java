package com.demo.lake.server.batch.store;

import com.demo.lake.server.batch.model.BackfillBatchView;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;

/**
 * 回填批次存储（H2 / Postgres 双兼容）：批次抬头 + 每日运行明细。
 *
 * <p>每日明细只关联 run_id；运行状态在读取时左连接 {@code lake_batch.batch_runs} 现算，
 * 不复制一份进度表（运行终态仍以调度/归档事实为准）。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JdbcBackfillBatchStore {

    private static final String BATCH_TABLE = StateDbTables.BACKFILL_BATCHES;
    private static final String RUN_TABLE = StateDbTables.BACKFILL_BATCH_RUNS;
    private static final String RUNS_TABLE = StateDbTables.BATCH_RUNS;

    private static final String INSERT_BATCH = """
            INSERT INTO %s (batch_id, job, from_date, to_date, batch_key, created_by, created_ms, total_days)
            VALUES (?,?,?,?,?,?,?,?)
            """.formatted(BATCH_TABLE);
    private static final String INSERT_DAY = """
            INSERT INTO %s (batch_id, logical_date, run_id, submit_status, message)
            VALUES (?,?,?,?,?)
            """.formatted(RUN_TABLE);
    private static final String SELECT_BATCHES = """
            SELECT batch_id, job, from_date, to_date, batch_key, created_by, created_ms, total_days
            FROM %s ORDER BY created_ms DESC LIMIT ?
            """.formatted(BATCH_TABLE);
    private static final String SELECT_DAYS = """
            SELECT d.logical_date, d.run_id, d.submit_status, d.message,
                   r.status AS run_status, r.exit_code, r.duration_ms
            FROM %s d LEFT JOIN %s r ON r.run_id = d.run_id
            WHERE d.batch_id=? ORDER BY d.logical_date
            """.formatted(RUN_TABLE, RUNS_TABLE);

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.backfillBatches());
            jdbc.execute(StateDbDdl.backfillBatchRuns());
            log.info("回填批次表就绪: {} / {}", BATCH_TABLE, RUN_TABLE);
        } catch (DataAccessException e) {
            log.warn("回填批次表初始化失败（回填批次视图暂不可用）: {}", e.getMessage());
        }
    }

    /** 先落批次抬头：在逐日提交运行前确保批次可回查，避免状态库故障时留下孤儿运行。 */
    public void insertBatchHeader(
            String batchId,
            String job,
            LocalDate from,
            LocalDate to,
            String batchKey,
            String createdBy,
            long createdMs,
            int totalDays) {
        jdbc.update(INSERT_BATCH, batchId, job, Date.valueOf(from), Date.valueOf(to), batchKey,
                createdBy, createdMs, totalDays);
    }

    /** 逐日提交后立即落当天明细（run_id 或拒绝原因）。 */
    public void insertDay(
            String batchId,
            DayRow dayRow) {
        jdbc.update(INSERT_DAY, batchId, Date.valueOf(dayRow.logicalDate()), dayRow.runId(),
                dayRow.submitStatus(), truncate(dayRow.message(), 1000));
    }

    public List<Header> recent(int limit) {
        return jdbc.query(SELECT_BATCHES, (rs, index) -> mapHeader(rs), limit);
    }


    public List<BackfillBatchView.DayView> days(String batchId) {
        return jdbc.query(SELECT_DAYS, (rs, index) -> mapDay(rs), batchId);
    }

    private static Header mapHeader(ResultSet rs) throws SQLException {
        return new Header(
                rs.getString("batch_id"),
                rs.getString("job"),
                rs.getDate("from_date").toLocalDate(),
                rs.getDate("to_date").toLocalDate(),
                rs.getString("batch_key"),
                rs.getString("created_by"),
                rs.getLong("created_ms"),
                rs.getInt("total_days"));
    }

    private static BackfillBatchView.DayView mapDay(ResultSet rs) throws SQLException {
        long exitCode = rs.getLong("exit_code");
        Integer exitCodeValue = rs.wasNull() ? null : (int) exitCode;
        long durationMs = rs.getLong("duration_ms");
        Long durationValue = rs.wasNull() ? null : durationMs;
        return new BackfillBatchView.DayView(
                rs.getDate("logical_date").toLocalDate(),
                rs.getString("run_id"),
                rs.getString("submit_status"),
                rs.getString("run_status"),
                exitCodeValue,
                durationValue,
                rs.getString("message"));
    }

    private static String truncate(
            String value,
            int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }

    /** 批次抬头（不含每日状态）。 */
    public record Header(
            String batchId,
            String job,
            LocalDate from,
            LocalDate to,
            String batchKey,
            String createdBy,
            long createdMs,
            int totalDays) {
    }

    /** 写入每日明细时的输入。 */
    public record DayRow(
            LocalDate logicalDate,
            String runId,
            String submitStatus,
            String message) {
    }

}
