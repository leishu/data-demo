package com.demo.lake.server.governance.store;

import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 质量检查阈值覆盖的状态库存储（H2 / Postgres 双兼容）。
 *
 * <p>只存改过的检查项：没改的继续用 {@code QualityChecks} 注册表默认阈值，删除覆盖即恢复默认。
 * 状态库不可用时读方法降级为空表（质量作业回落默认阈值），写方法抛出让接口明确失败。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JdbcDqThresholdStore {

    private static final String TABLE = StateDbTables.DQ_THRESHOLDS;
    private static final String SELECT_ALL =
            "SELECT check_name, threshold, reason, updated_by, updated_ms FROM " + TABLE;
    /**
     * 双库兼容的 upsert：先 UPDATE，影响 0 行再 INSERT，并发插冲突（DuplicateKeyException）回退 UPDATE。
     *
     * <p>不能用 H2 的 {@code MERGE ... KEY (...)}：PostgreSQL 16 的 MERGE 只支持
     * {@code USING ... ON ... WHEN MATCHED / NOT MATCHED}，会直接报语法错误。</p>
     */
    private static final String UPDATE = "UPDATE " + TABLE
            + " SET threshold=?, reason=?, updated_by=?, updated_ms=? WHERE check_name=?";
    private static final String INSERT = "INSERT INTO " + TABLE
            + " (check_name, threshold, reason, updated_by, updated_ms) VALUES (?,?,?,?,?)";
    private static final String DELETE = "DELETE FROM " + TABLE + " WHERE check_name=?";

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.dqThresholds());
        } catch (DataAccessException e) {
            log.warn("质量阈值覆盖表初始化失败（回落注册表默认阈值）: {}", e.getMessage());
        }
    }

    /** 全部覆盖项：check_name → 覆盖记录。 */
    public Map<String, ThresholdOverride> findAll() {
        Map<String, ThresholdOverride> overrides = new HashMap<>();
        try {
            List<ThresholdOverride> rows = jdbc.query(SELECT_ALL, (rs, rowNum) -> new ThresholdOverride(
                    rs.getString("check_name"),
                    rs.getDouble("threshold"),
                    rs.getString("reason"),
                    rs.getString("updated_by"),
                    rs.getLong("updated_ms")));
            for (ThresholdOverride row : rows) {
                overrides.put(row.checkName(), row);
            }
        } catch (DataAccessException e) {
            log.warn("读质量阈值覆盖失败（回落注册表默认阈值）: {}", e.getMessage());
        }
        return overrides;
    }

    public void upsert(
            String checkName,
            double threshold,
            String reason,
            String updatedBy,
            long updatedMs) {
        int updated = jdbc.update(UPDATE, threshold, reason, updatedBy, updatedMs, checkName);
        if (updated > 0) {
            return;
        }
        try {
            jdbc.update(INSERT, checkName, threshold, reason, updatedBy, updatedMs);
        } catch (DuplicateKeyException concurrentInsert) {
            // 另一个实例在这期间已经插入同一检查项：回退为更新，保留最后写入值
            jdbc.update(UPDATE, threshold, reason, updatedBy, updatedMs, checkName);
        }
    }

    public void delete(String checkName) {
        jdbc.update(DELETE, checkName);
    }

    /** 一条覆盖记录；reason / updatedBy 只用于展示与审计追溯。 */
    public record ThresholdOverride(
            String checkName,
            double threshold,
            String reason,
            String updatedBy,
            long updatedMs) {
    }
}
