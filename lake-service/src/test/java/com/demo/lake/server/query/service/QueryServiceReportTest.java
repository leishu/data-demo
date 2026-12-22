package com.demo.lake.server.query.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.scheduler.Schedulers;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 报表旁路执行：deadline/语句超时映射 503，普通 SQL 异常仍是 400，回调内 503 不被二次翻译 */
class QueryServiceReportTest {

    private static JdbcTemplate h2() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:report-query-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        return new JdbcTemplate(ds);
    }

    private static QueryService service(
            JdbcTemplate jdbc,
            JdbcTemplate optionJdbc,
            LakeProperties properties,
            AtomicLong clock) {
        return new QueryService(jdbc, jdbc, jdbc, optionJdbc, properties, PlatformConfig.load(),
                Schedulers.immediate(), null, clock::get);
    }

    @Test
    void 语句超时错误码131075映射503且普通SQL异常仍400() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        JdbcTemplate timeoutJdbc = failingJdbc(new SQLException("Query failed: exceeded", "HY000", 131075));
        QueryService timeoutService = service(timeoutJdbc, timeoutJdbc, properties, clock);
        assertThrows(TrinoUnavailableException.class,
                () -> timeoutService.executeWithTimeout("SELECT 1", null, clock.get() + 5_000_000_000L));

        JdbcTemplate messageJdbc = failingJdbc(new SQLException("Query exceeded maximum time limit", "HY000", 0));
        QueryService messageService = service(messageJdbc, messageJdbc, properties, clock);
        assertThrows(TrinoUnavailableException.class,
                () -> messageService.executeReportMeta("SELECT 1", null, clock.get() + 5_000_000_000L));

        JdbcTemplate ordinaryJdbc = failingJdbc(new SQLException("syntax error", "42000", 1));
        QueryService ordinaryService = service(ordinaryJdbc, ordinaryJdbc, properties, clock);
        QueryFailedException failed = assertThrows(QueryFailedException.class,
                () -> ordinaryService.executeReportOption("SELECT 1", null));
        assertEquals("42000", failed.getSqlState());
    }

    @Test
    void 回调内deadline超时与直接抛503都原样透传() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong(1_000_000_000_000L);
        QueryService service = service(h2(), h2(), properties, clock);
        TrinoUnavailableException expired = assertThrows(TrinoUnavailableException.class,
                () -> service.executeWithTimeout("SELECT 1", null, clock.get() - 1L));
        assertTrue(expired.getMessage().contains("时间预算"), expired.getMessage());

        JdbcTemplate direct = new JdbcTemplate() {
            @Override
            public <T> T execute(ConnectionCallback<T> action) throws DataAccessException {
                throw new TrinoUnavailableException("回调内直接超时");
            }
        };
        QueryService directService = service(direct, direct, properties, clock);
        TrinoUnavailableException same = assertThrows(TrinoUnavailableException.class,
                () -> directService.executeWithTimeout("SELECT 1", null, clock.get() + 5_000_000_000L));
        assertEquals("回调内直接超时", same.getMessage());
    }

    @Test
    void 正常带参数查询可用并在H2上返回结果() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        QueryService service = service(h2(), h2(), properties, clock);
        var result = service.executeWithTimeout("SELECT ? AS v", null,
                clock.get() + 5_000_000_000L, "ok");
        assertEquals("ok", result.rows().getFirst().getFirst());
    }

    @Test
    void 元数据过期时间也会在借到连接后拦截() {
        LakeProperties properties = new LakeProperties();
        AtomicLong clock = new AtomicLong();
        QueryService service = service(h2(), h2(), properties, clock);
        clock.set(10_000_000_000L);
        assertThrows(TrinoUnavailableException.class,
                () -> service.executeReportMeta("SELECT 1", null, 5_000_000_000L));
    }

    @Test
    void 连接池打满时三个报表入口都快速返回503() throws SQLException {
        LakeProperties properties = new LakeProperties();
        properties.getQuery().setConnectionTimeoutMs(300);
        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl("jdbc:h2:mem:report-pool-exhaust;DB_CLOSE_DELAY=-1");
        hikari.setMaximumPoolSize(1);
        hikari.setConnectionTimeout(300);
        hikari.setInitializationFailTimeout(-1);
        HikariDataSource dataSource = new HikariDataSource(hikari);
        Connection held = dataSource.getConnection();
        try {
            JdbcTemplate jdbc = new JdbcTemplate(dataSource);
            AtomicLong clock = new AtomicLong();
            QueryService service = service(jdbc, jdbc, properties, clock);
            long start = System.nanoTime();
            assertThrows(TrinoUnavailableException.class,
                    () -> service.executeWithTimeout("SELECT 1", null, clock.get() + 60_000_000_000L));
            assertThrows(TrinoUnavailableException.class,
                    () -> service.executeReportMeta("SELECT 1", null, clock.get() + 60_000_000_000L));
            assertThrows(TrinoUnavailableException.class,
                    () -> service.executeReportOption("SELECT 1", null));
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue(elapsedMs < 3000L, "借连接超时应快速失败（实测 " + elapsedMs + "ms）");
        } finally {
            held.close();
            dataSource.close();
        }
    }

    private static JdbcTemplate failingJdbc(SQLException sqlException) {
        return new JdbcTemplate() {
            @Override
            public <T> T execute(ConnectionCallback<T> action) throws DataAccessException {
                throw new UncategorizedSQLException("task", "sql", sqlException);
            }
        };
    }
}
