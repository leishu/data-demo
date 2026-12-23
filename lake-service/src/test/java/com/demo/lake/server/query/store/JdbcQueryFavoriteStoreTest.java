package com.demo.lake.server.query.store;

import com.demo.lake.server.query.model.QueryFavorite;
import com.demo.lake.server.support.StateDbDdl;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 个人收藏表：自增数字主键、老 UUID 主键迁移保留数据与幂等。 */
class JdbcQueryFavoriteStoreTest {

    private JdbcTemplate jdbc;

    @BeforeEach
    void setUp() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:query-favorite-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute(StateDbDdl.schemaBatch());
    }

    @Test
    void 主键由数据库自增生成且同SQL幂等() {
        JdbcQueryFavoriteStore store = new JdbcQueryFavoriteStore(jdbc);
        store.init();

        QueryFavorite first = store.add("viewer", "第一条", "fp-1", "select 1", 1000L);
        QueryFavorite second = store.add("viewer", "第二条", "fp-2", "select 2", 2000L);
        QueryFavorite duplicate = store.add("viewer", "重复", "fp-1", "select 1", 3000L);

        assertTrue(first.id() > 0);
        assertTrue(second.id() > first.id(), "自增主键应递增: " + first.id() + " / " + second.id());
        assertEquals(first.id(), duplicate.id(), "同 actor+sql_fp 幂等返回已有记录");

        List<QueryFavorite> favorites = store.listByActor("viewer");
        assertEquals(2, favorites.size());
        assertEquals(second.id(), favorites.getFirst().id());
        assertTrue(store.deleteByIdAndActor("viewer", first.id()));
        assertTrue(!store.deleteByIdAndActor("viewer", first.id()));
    }

    @Test
    void 旧UUID主键表自动迁移为自增数字并保留数据() {
        jdbc.execute("""
                CREATE TABLE lake_batch.query_favorites (
                  id VARCHAR(36) PRIMARY KEY,
                  actor VARCHAR(200) NOT NULL,
                  name VARCHAR(200) NOT NULL,
                  sql_fp VARCHAR(32) NOT NULL,
                  sql_text TEXT NOT NULL,
                  created_ms BIGINT NOT NULL,
                  CONSTRAINT uk_query_favorites_actor_fp UNIQUE (actor, sql_fp)
                )
                """);
        jdbc.update("INSERT INTO lake_batch.query_favorites (id, actor, name, sql_fp, sql_text, created_ms) "
                        + "VALUES (?,?,?,?,?,?)",
                UUID.randomUUID().toString(), "viewer", "旧收藏", "fp-old", "select 9", 1000L);

        JdbcQueryFavoriteStore store = new JdbcQueryFavoriteStore(jdbc);
        store.init();

        List<QueryFavorite> migrated = store.listByActor("viewer");
        assertEquals(1, migrated.size());
        QueryFavorite legacy = migrated.getFirst();
        assertEquals("旧收藏", legacy.name());
        assertEquals("select 9", legacy.sql());
        assertTrue(legacy.id() > 0, "迁移后主键应为正数自增 id");

        QueryFavorite added = store.add("viewer", "新收藏", "fp-new", "select 10", 2000L);
        assertTrue(added.id() > legacy.id());

        // 再次初始化保持幂等，数据不重复、不丢
        new JdbcQueryFavoriteStore(jdbc).init();
        assertEquals(2, store.listByActor("viewer").size());
    }
}
