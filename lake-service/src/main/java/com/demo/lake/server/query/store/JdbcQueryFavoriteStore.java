package com.demo.lake.server.query.store;

import com.demo.lake.server.query.model.QueryFavorite;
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
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Component;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;

/**
 * 自助查询门户个人收藏的持久化（状态库 {@code lake_batch.query_favorites}）。
 *
 * <p>所有读写都带 {@code actor} 条件，按当前用户严格隔离；同一用户重复收藏同一条 SQL
 * 由唯一约束 (actor, sql_fp) 兜底，返回已有记录。主键 {@code id} 为自增 BIGINT，
 * 插入时不显式给值，由数据库生成后回取。</p>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class JdbcQueryFavoriteStore {

    private static final String TABLE = StateDbTables.QUERY_FAVORITES;
    private static final String LEGACY_TABLE = "lake_batch.query_favorites_legacy";
    private static final String SELECT_COLUMNS = "id, actor, name, sql_fp, sql_text, created_ms";
    private static final String SELECT_BY_ACTOR = "SELECT " + SELECT_COLUMNS + " FROM " + TABLE
            + " WHERE actor=? ORDER BY created_ms DESC, id DESC";
    private static final String SELECT_BY_ACTOR_AND_FP = "SELECT " + SELECT_COLUMNS + " FROM " + TABLE
            + " WHERE actor=? AND sql_fp=?";
    private static final String INSERT_FAVORITE = "INSERT INTO " + TABLE
            + " (actor, name, sql_fp, sql_text, created_ms) VALUES (?,?,?,?,?)";
    private static final String INSERT_LEGACY_ROWS = "INSERT INTO " + TABLE
            + " (actor, name, sql_fp, sql_text, created_ms) "
            + "SELECT actor, name, sql_fp, sql_text, created_ms FROM " + LEGACY_TABLE;
    private static final String DELETE_BY_ACTOR_AND_ID = "DELETE FROM " + TABLE + " WHERE actor=? AND id=?";
    private static final String SELECT_ID_COLUMN_META = """
            SELECT data_type, is_identity FROM information_schema.columns
            WHERE UPPER(table_schema) = UPPER(?) AND UPPER(table_name) = UPPER(?)
              AND UPPER(column_name) = 'ID'
            """;

    @Qualifier("stateJdbc")
    private final JdbcTemplate jdbc;

    @PostConstruct
    public void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            migrateLegacyIdIfNeeded();
            jdbc.execute(StateDbDdl.queryFavorites());
            log.info("查询收藏表就绪: {} (id 自增 BIGINT)", TABLE);
        } catch (DataAccessException e) {
            log.warn("查询收藏表初始化失败（收藏能力暂不可用）: {}", e.getMessage());
        }
    }

    /**
     * 老库升级：早期版本 {@code id} 是 VARCHAR(36) UUID，改成自增 BIGINT 无法直接 ALTER。
     * 检测到旧结构时在事务里改名、建新表、搬迁数据（保留本人收藏）、删旧表。
     */
    private void migrateLegacyIdIfNeeded() {
        String[] columnMeta = jdbc.query(SELECT_ID_COLUMN_META,
                rs -> rs.next() ? new String[]{rs.getString(1), rs.getString(2)} : null,
                "lake_batch", "query_favorites");
        if (columnMeta == null) {
            return;
        }
        boolean alreadyIdentityBigInt = "BIGINT".equalsIgnoreCase(columnMeta[0])
                && "YES".equalsIgnoreCase(columnMeta[1]);
        if (alreadyIdentityBigInt) {
            return;
        }
        log.info("迁移 lake_batch.query_favorites.id 到自增 BIGINT（旧类型 data_type={}, is_identity={}）",
                columnMeta[0], columnMeta[1]);
        jdbc.execute((ConnectionCallback<Void>) connection -> {
            boolean originalAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS " + LEGACY_TABLE);
                statement.execute("ALTER TABLE " + TABLE + " RENAME TO query_favorites_legacy");
                // 临时表仍在同 schema：先释放同名唯一约束占用的名字，新表才能建回同名约束
                statement.execute("ALTER TABLE " + LEGACY_TABLE
                        + " DROP CONSTRAINT IF EXISTS uk_query_favorites_actor_fp");
                statement.execute(StateDbDdl.queryFavorites());
                statement.execute(INSERT_LEGACY_ROWS);
                statement.execute("DROP TABLE " + LEGACY_TABLE);
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(originalAutoCommit);
            }
            return null;
        });
    }

    public List<QueryFavorite> listByActor(String actor) {
        return jdbc.query(SELECT_BY_ACTOR, JdbcQueryFavoriteStore::mapRow, actor);
    }

    /**
     * 新增收藏；同 actor 同 sql_fp 已存在时直接返回已有记录（幂等）。
     */
    public QueryFavorite add(
            String actor,
            String name,
            String sqlFp,
            String sql,
            long createdMs) {
        Optional<QueryFavorite> existing = findByActorAndFingerprint(actor, sqlFp);
        if (existing.isPresent()) {
            return existing.get();
        }
        KeyHolder keyHolder = new GeneratedKeyHolder();
        try {
            jdbc.update(connection -> {
                PreparedStatement statement = connection.prepareStatement(
                        INSERT_FAVORITE, new String[]{"id"});
                statement.setString(1, actor);
                statement.setString(2, name);
                statement.setString(3, sqlFp);
                statement.setString(4, sql);
                statement.setLong(5, createdMs);
                return statement;
            }, keyHolder);
        } catch (DuplicateKeyException e) {
            // 并发收藏同一条 SQL：唯一约束兜底，返回已入库的那条
            return findByActorAndFingerprint(actor, sqlFp)
                    .orElseThrow(() -> new IllegalStateException("收藏写入冲突但查不到已有记录: " + sqlFp));
        }
        Number generatedKey = keyHolder.getKey();
        if (generatedKey == null) {
            throw new IllegalStateException("收藏已写入但没拿到自增 id: " + sqlFp);
        }
        return new QueryFavorite(generatedKey.longValue(), actor, name, sqlFp, sql, createdMs);
    }

    /** 删除当前 actor 自己的收藏；返回是否真的删掉了一行 */
    public boolean deleteByIdAndActor(
            String actor,
            long id) {
        return jdbc.update(DELETE_BY_ACTOR_AND_ID, actor, id) > 0;
    }

    private Optional<QueryFavorite> findByActorAndFingerprint(
            String actor,
            String sqlFp) {
        List<QueryFavorite> rows = jdbc.query(SELECT_BY_ACTOR_AND_FP, JdbcQueryFavoriteStore::mapRow,
                actor, sqlFp);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    private static QueryFavorite mapRow(
            ResultSet resultSet,
            int rowNumber) throws SQLException {
        return new QueryFavorite(
                resultSet.getLong("id"),
                resultSet.getString("actor"),
                resultSet.getString("name"),
                resultSet.getString("sql_fp"),
                resultSet.getString("sql_text"),
                resultSet.getLong("created_ms"));
    }
}
