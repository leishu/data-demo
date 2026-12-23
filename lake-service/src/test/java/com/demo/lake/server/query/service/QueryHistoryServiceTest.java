package com.demo.lake.server.query.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.QueryFavorite;
import com.demo.lake.server.query.model.QueryFavoriteView;
import com.demo.lake.server.query.model.QueryHistoryPageView;
import com.demo.lake.server.query.store.JdbcQueryFavoriteStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 查询历史与收藏（H2）：actor 严格隔离、分页游标、原文保险箱开关、收藏幂等与删除。
 */
class QueryHistoryServiceTest {

    private JdbcDataSource dataSource;
    private JdbcTemplate jdbc;
    private LakeProperties properties;
    private AuditEventStore auditEventStore;
    private AuditBuffer auditBuffer;
    private JdbcQueryFavoriteStore favoriteStore;

    @BeforeEach
    void setUp() {
        properties = new LakeProperties();
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:query-history-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(dataSource);
        auditEventStore = new AuditEventStore(jdbc, properties);
        auditEventStore.init();
        auditBuffer = new AuditBuffer();
        favoriteStore = new JdbcQueryFavoriteStore(jdbc);
        favoriteStore.init();
    }

    private QueryHistoryService service(AuditTextStore textStore) {
        return new QueryHistoryService(auditEventStore, auditBuffer, textStore, favoriteStore, properties);
    }

    private AuditTextStore textStore(boolean enabled) {
        LakeProperties vaultProperties = new LakeProperties();
        vaultProperties.getAudit().setSqlCaptureEnabled(enabled);
        if (enabled) {
            byte[] key = new byte[32];
            for (int i = 0; i < key.length; i++) {
                key[i] = (byte) i;
            }
            vaultProperties.getAudit().setKey(Base64.getEncoder().encodeToString(key));
        }
        AuditTextStore textStore = new AuditTextStore(vaultProperties, jdbc, new SimpleMeterRegistry());
        textStore.init();
        return textStore;
    }

    private void insertQueryEvent(
            String eventId,
            long atMs,
            String actor,
            String sqlFp,
            String outcome,
            int rows) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("event_id", eventId);
        fields.put("sql_fp", sqlFp);
        fields.put("sql_len", "9");
        fields.put("outcome", outcome);
        fields.put("rows", String.valueOf(rows));
        auditEventStore.insertBatch(List.of(new AuditEventRow(
                eventId, "chain-" + actor, null, atMs, "query.execute", actor, "QUERY", "10.0.0.1",
                "trace-1", outcome, sqlFp, AuditEventStore.canonicalJson(fields), "instance-a",
                null, null, false)));
    }

    @Test
    void 历史只返回当前actor且按时间倒序分页() {
        insertQueryEvent("e1", 1000, "viewer", "fp-1", "success", 3);
        insertQueryEvent("e2", 2000, "viewer", "fp-2", "error", 0);
        insertQueryEvent("e3", 3000, "other", "fp-3", "success", 1);
        insertQueryEvent("e4", 4000, "viewer", "fp-1", "success", 5);

        QueryHistoryPageView page = service(textStore(false)).history("viewer", 2, null);
        assertEquals("db", page.source());
        assertFalse(page.degraded());
        assertEquals(2, page.items().size());
        assertEquals("e4", page.items().get(0).eventId());
        assertEquals("e2", page.items().get(1).eventId());
        assertNotNull(page.nextCursor());
        assertTrue(page.items().stream().allMatch(item -> item.sql() == null),
                "保险箱关闭时历史不返回 SQL 原文");

        QueryHistoryPageView next = service(textStore(false)).history("viewer", 2, page.nextCursor());
        assertEquals(1, next.items().size());
        assertEquals("e1", next.items().get(0).eventId());
        assertNull(next.nextCursor());

        QueryHistoryPageView other = service(textStore(false)).history("other", 10, null);
        assertEquals(1, other.items().size());
        assertEquals("e3", other.items().get(0).eventId());
    }

    @Test
    void 保险箱开启时只返回本人的SQL原文() {
        insertQueryEvent("e1", 1000, "viewer", "fp-1", "success", 1);
        insertQueryEvent("e2", 2000, "viewer", "fp-2", "success", 1);
        AuditTextStore textStore = textStore(true);
        textStore.save("e1", "viewer", "10.0.0.1", "select 1");
        // 归属人与当前查询 actor 不一致时不能返回（防越权/数据错配）
        textStore.save("e2", "other", "10.0.0.1", "select secret");

        QueryHistoryPageView page = service(textStore).history("viewer", 10, null);
        assertEquals(2, page.items().size());
        // 倒序：先 e2（原文归属人不是 viewer，不返回），再 e1
        assertNull(page.items().get(0).sql());
        assertEquals("select 1", page.items().get(1).sql());
    }

    @Test
    void 审计库不可用时降级到内存缓冲() {
        AuditEventStore brokenStore = new AuditEventStore(new JdbcTemplate(dataSource), properties) {
            @Override
            public List<AuditEventRow> query(
                    com.demo.lake.server.observability.model.AuditQueryRequest request,
                    com.demo.lake.server.observability.model.AuditCursor cursor,
                    Long fromMs,
                    Long toMs,
                    int limit) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }
        };
        AuditBuffer buffer = new AuditBuffer();
        buffer.add(new AuditEvent(Instant.ofEpochMilli(1000), "query.execute", "viewer",
                Map.of("event_id", "buf-1", "sql_fp", "fp-buf", "sql_len", "8", "outcome", "success",
                        "rows", "2")));
        buffer.add(new AuditEvent(Instant.ofEpochMilli(2000), "table.sample", "viewer",
                Map.of("event_id", "buf-2", "outcome", "success", "rows", "1")));
        QueryHistoryService service = new QueryHistoryService(
                brokenStore, buffer, textStore(false), favoriteStore, properties);

        QueryHistoryPageView page = service.history("viewer", 10, null);
        assertTrue(page.degraded());
        assertEquals("buffer", page.source());
        assertEquals(1, page.items().size());
        assertEquals("buf-1", page.items().get(0).eventId());
        assertEquals("fp-buf", page.items().get(0).sqlFp());
    }

    @Test
    void 收藏按actor隔离且重复收藏幂等() {
        QueryHistoryService service = service(textStore(false));
        QueryFavoriteView added = service.addFavorite("viewer", "select * from t limit 5;", "我的查询");
        assertEquals("我的查询", added.name());
        assertNotNull(added.id());
        assertEquals(added.id(), service.addFavorite("viewer", "select * from t limit 5", "重复收藏").id());

        assertTrue(service.favorites("viewer").stream().anyMatch(item -> item.id() == added.id()));
        assertTrue(service.favorites("other").isEmpty(), "不能看到别人的收藏");

        ApiException notFound = assertThrows(ApiException.class,
                () -> service.removeFavorite("other", added.id()));
        assertEquals(ErrorCode.CLIENT_NOT_FOUND, notFound.code());

        service.removeFavorite("viewer", added.id());
        assertTrue(service.favorites("viewer").isEmpty());
    }

    @Test
    void 历史条目带上本人收藏ID() {
        QueryHistoryService service = service(textStore(false));
        QueryFavoriteView favorite = service.addFavorite("viewer", "select 1", null);
        insertQueryEvent("e1", 1000, "viewer", favorite.sqlFp(), "success", 1);

        QueryHistoryPageView page = service.history("viewer", 10, null);
        assertEquals(Long.valueOf(favorite.id()), page.items().getFirst().favoriteId());
        assertEquals("select 1", favorite.name());
    }

    @Test
    void 降级缓冲分页按时间与event_id游标前进() {
        AuditEventStore brokenStore = new AuditEventStore(new JdbcTemplate(dataSource), properties) {
            @Override
            public List<AuditEventRow> query(
                    com.demo.lake.server.observability.model.AuditQueryRequest request,
                    com.demo.lake.server.observability.model.AuditCursor cursor,
                    Long fromMs,
                    Long toMs,
                    int limit) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }
        };
        AuditBuffer buffer = new AuditBuffer();
        buffer.add(new AuditEvent(Instant.ofEpochMilli(1000), "query.execute", "viewer",
                Map.of("event_id", "e1", "sql_fp", "fp-1", "sql_len", "8", "outcome", "success",
                        "rows", "1")));
        buffer.add(new AuditEvent(Instant.ofEpochMilli(1000), "query.execute", "viewer",
                Map.of("event_id", "e2", "sql_fp", "fp-2", "sql_len", "8", "outcome", "success",
                        "rows", "2")));
        buffer.add(new AuditEvent(Instant.ofEpochMilli(2000), "query.execute", "other",
                Map.of("event_id", "e3", "sql_fp", "fp-3", "sql_len", "8", "outcome", "success",
                        "rows", "3")));
        QueryHistoryService service = new QueryHistoryService(
                brokenStore, buffer, textStore(false), favoriteStore, properties);

        QueryHistoryPageView first = service.history("viewer", 1, null);
        assertTrue(first.degraded());
        assertEquals("e2", first.items().getFirst().eventId());
        assertNotNull(first.nextCursor());

        QueryHistoryPageView second = service.history("viewer", 1, first.nextCursor());
        assertEquals("e1", second.items().getFirst().eventId());
        assertNull(second.nextCursor());
    }

    @Test
    void 收藏存储不可用映射为503且不影响历史降级() {
        JdbcQueryFavoriteStore brokenFavorites = new JdbcQueryFavoriteStore(null) {
            @Override
            public List<QueryFavorite> listByActor(String actor) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }

            @Override
            public QueryFavorite add(
                    String actor,
                    String name,
                    String sqlFp,
                    String sql,
                    long createdMs) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }

            @Override
            public boolean deleteByIdAndActor(
                    String actor,
                    long id) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }
        };
        AuditEventStore brokenStore = new AuditEventStore(new JdbcTemplate(dataSource), properties) {
            @Override
            public List<AuditEventRow> query(
                    com.demo.lake.server.observability.model.AuditQueryRequest request,
                    com.demo.lake.server.observability.model.AuditCursor cursor,
                    Long fromMs,
                    Long toMs,
                    int limit) {
                throw new org.springframework.jdbc.BadSqlGrammarException("boom", "sql", null);
            }
        };
        AuditBuffer buffer = new AuditBuffer();
        buffer.add(new AuditEvent(Instant.ofEpochMilli(1000), "query.execute", "viewer",
                Map.of("event_id", "buf-1", "sql_fp", "fp-buf", "sql_len", "8", "outcome", "success",
                        "rows", "2")));
        QueryHistoryService service = new QueryHistoryService(
                brokenStore, buffer, textStore(false), brokenFavorites, properties);

        QueryHistoryPageView page = service.history("viewer", 10, null);
        assertTrue(page.degraded());
        assertEquals(1, page.items().size());
        assertNull(page.items().getFirst().favoriteId());

        ApiException listError = assertThrows(ApiException.class, () -> service.favorites("viewer"));
        assertEquals(ErrorCode.SYS_UNAVAILABLE, listError.code());
        ApiException addError = assertThrows(ApiException.class,
                () -> service.addFavorite("viewer", "select 1", null));
        assertEquals(ErrorCode.SYS_UNAVAILABLE, addError.code());
        ApiException removeError = assertThrows(ApiException.class,
                () -> service.removeFavorite("viewer", 1L));
        assertEquals(ErrorCode.SYS_UNAVAILABLE, removeError.code());
    }

    @Test
    void 非法SQL不能收藏() {
        QueryHistoryService service = service(textStore(false));
        assertThrows(InvalidQueryException.class,
                () -> service.addFavorite("viewer", "delete from silver_orders", null));
        assertThrows(InvalidQueryException.class,
                () -> service.addFavorite("viewer", "select 'a'; drop table x", null));
        List<QueryFavoriteView> favorites = new ArrayList<>(service.favorites("viewer"));
        assertTrue(favorites.isEmpty());
    }
}
