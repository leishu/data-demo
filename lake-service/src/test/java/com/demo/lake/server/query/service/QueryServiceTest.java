package com.demo.lake.server.query.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.service.TrinoUnavailableException;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.query.model.QueryEvent;
import com.demo.lake.server.query.model.QueryResult;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 连不上 Trino 时必须抛 {@link TrinoUnavailableException}（映射 503），
 * 而不是普通的 SQL 执行失败（映射 400）。这里连一个必然拒绝的端口来复现。
 *
 * <p>服务已经是响应式的，测试用 {@code Schedulers.immediate()} 让订阅同步执行，
 * 再 {@code block()} 拿结果——不额外引 reactor-test。</p>
 */
class QueryServiceTest {

    /** 本测试只验证执行路径，配额不参与；QueryQuotaService 传 null 即可。 */
    private static QueryService service(JdbcTemplate jdbc) {
        return new QueryService(jdbc, jdbc, new LakeProperties(), PlatformConfig.load(),
                Schedulers.immediate(), null);
    }

    private QueryService serviceAgainstDeadPort() {
        HikariConfig hc = new HikariConfig();
        hc.setPoolName("dead-trino");
        hc.setJdbcUrl("jdbc:trino://127.0.0.1:1/iceberg/lake");
        hc.setUsername("tester");
        hc.setDriverClassName("io.trino.jdbc.TrinoDriver");
        hc.setConnectionTimeout(800);
        hc.setInitializationFailTimeout(-1);
        HikariDataSource ds = new HikariDataSource(hc);
        return service(new JdbcTemplate(ds));
    }

    @Test
    void 内部轮询走独立连接池不受用户池故障影响() {
        JdbcDataSource internal = new JdbcDataSource();
        internal.setURL("jdbc:h2:mem:internal-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        QueryService service = new QueryService(serviceAgainstDeadPortInternal(), new JdbcTemplate(internal),
                new LakeProperties(), PlatformConfig.load(), Schedulers.immediate(), null);

        assertEquals(1, service.executeQuiet("select 1", null).rowCount());
        assertThrows(TrinoUnavailableException.class, () -> service.execute("select 1", null));
    }

    /** 用户池指向必然拒绝的端口，与内部池的 H2 形成对照 */
    private static JdbcTemplate serviceAgainstDeadPortInternal() {
        HikariConfig hc = new HikariConfig();
        hc.setPoolName("dead-trino-user");
        hc.setJdbcUrl("jdbc:trino://127.0.0.1:1/iceberg/lake");
        hc.setUsername("tester");
        hc.setDriverClassName("io.trino.jdbc.TrinoDriver");
        hc.setConnectionTimeout(800);
        hc.setInitializationFailTimeout(-1);
        return new JdbcTemplate(new HikariDataSource(hc));
    }

    @Test
    void 连接失败归类为依赖不可用() {
        QueryService service = serviceAgainstDeadPort();
        RuntimeException e = assertThrows(RuntimeException.class, () -> service.query("select 1", 10).block());
        System.out.println("[诊断] 抛出的类型 = " + e.getClass().getName()
                + " / cause = " + (e.getCause() == null ? "null" : e.getCause().getClass().getName())
                + " / sqlState = " + (e.getCause() instanceof java.sql.SQLException se ? se.getSQLState() : "-"));
        assertThrows(TrinoUnavailableException.class, () -> service.query("select 1", 10).block());
    }

    /** SSE 那条路径不能把连接失败变成 200 + 空流，必须落成 error 事件（也就是同样的异常） */
    @Test
    void 流式查询的连接失败也归为依赖不可用() {
        QueryService service = serviceAgainstDeadPort();
        assertThrows(TrinoUnavailableException.class, () -> service.streamQuery("select 1", 10).blockLast());
    }

    /** 带参走 PreparedStatement，值按参数绑定；无参仍走 Statement（即席查询可能是 SHOW/EXPLAIN） */
    @Test
    void 参数绑定按值传入而不是拼进SQL() {
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl("jdbc:h2:mem:trino-params;DB_CLOSE_DELAY=-1");
        HikariDataSource ds = new HikariDataSource(hc);
        QueryService service = service(new JdbcTemplate(ds));

        QueryResult bound = service.execute("SELECT ? AS v", null, "O'Reilly");
        assertEquals("O'Reilly", bound.rows().getFirst().getFirst());

        QueryResult plain = service.execute("SELECT 'plain' AS v", null);
        assertEquals("plain", plain.rows().getFirst().getFirst());
    }

    /**
     * 行数没到 maxRows，但宽行把字符预算用完时也必须截断：
     * SSE 的 BUFFER 占用由「行数 × 单行宽度」决定，只断言行数不够。
     */
    @Test
    void 同步与流式结果都受字符预算约束() {
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl("jdbc:h2:mem:char-budget-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        JdbcTemplate jdbc = new JdbcTemplate(new HikariDataSource(hikariConfig));
        jdbc.execute("CREATE TABLE long_text (v VARCHAR(2000))");
        for (int i = 0; i < 5; i++) {
            jdbc.update("INSERT INTO long_text VALUES (?)", "x".repeat(1000));
        }

        LakeProperties properties = new LakeProperties();
        properties.getQuery().setMaxResultChars(2500);
        QueryService service = new QueryService(jdbc, jdbc, properties, PlatformConfig.load(),
                Schedulers.immediate(), null);

        QueryResult sync = service.execute("SELECT v FROM long_text", null);
        assertEquals(2, sync.rowCount());
        assertTrue(sync.truncated());

        List<QueryEvent> events = service.streamQuery("SELECT v FROM long_text", null)
                .collectList().block();
        QueryEvent.Done done = (QueryEvent.Done) events.getLast();
        assertEquals(2, done.rowCount());
        assertTrue(done.truncated());
    }

    /**
     * 行数截断：调用方 SQL 多取 1 行（语义入口按 limit+1 渲染）时，
     * QueryService 读到第 limit+1 行必须丢弃并返回 truncated=true。
     */
    @Test
    void 行数达到上限且存在多出的一行时标记截断() {
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl("jdbc:h2:mem:row-limit-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        JdbcTemplate jdbc = new JdbcTemplate(new HikariDataSource(hikariConfig));
        jdbc.execute("CREATE TABLE wide_rows (v INT)");
        for (int i = 1; i <= 1001; i++) {
            jdbc.update("INSERT INTO wide_rows VALUES (?)", i);
        }
        QueryService service = service(jdbc);

        // 1001 行数据、max-rows 默认 1000：SQL 多取 1 行 -> 返回 1000 行 + truncated=true
        QueryResult atCap = service.execute("SELECT v FROM wide_rows ORDER BY v LIMIT 1001", null);
        assertEquals(1000, atCap.rowCount());
        assertTrue(atCap.truncated());

        // 数据刚好只有 1000 行、SQL 取 1001 行 -> 不截断
        QueryResult exact = service.execute("SELECT v FROM wide_rows ORDER BY v LIMIT 1000", null);
        assertEquals(1000, exact.rowCount());
        assertFalse(exact.truncated());

        // 小的显式上限：SQL 取 6 行、执行侧只保留 5 行 -> truncated=true
        QueryResult small = service.execute("SELECT v FROM wide_rows ORDER BY v LIMIT 6", 5);
        assertEquals(5, small.rowCount());
        assertTrue(small.truncated());

        List<QueryEvent> events = service.streamQuery(
                "SELECT v FROM wide_rows ORDER BY v LIMIT 6", 5).collectList().block();
        QueryEvent.Done done = (QueryEvent.Done) events.getLast();
        assertEquals(5, done.rowCount());
        assertTrue(done.truncated());
    }

    /** 成功日志只留指纹与长度：SQL 原文（含字面量）不能借 INFO 日志绕过审计策略。 */
    @Test
    void 查询日志不泄露SQL原文() {
        Logger queryLogger = (Logger) LoggerFactory.getLogger(QueryService.class);
        ListAppender<ILoggingEvent> logAppender = new ListAppender<>();
        logAppender.start();
        queryLogger.addAppender(logAppender);
        try {
            HikariConfig hikariConfig = new HikariConfig();
            hikariConfig.setJdbcUrl("jdbc:h2:mem:query-log;DB_CLOSE_DELAY=-1");
            QueryService service = service(new JdbcTemplate(new HikariDataSource(hikariConfig)));

            // 长字面量同时覆盖旧的 abbreviate：即便原文超长，也不能把前 160 字符写进日志
            String sql = "SELECT 'SENSITIVE_LITERAL_" + "x".repeat(200) + "' AS v";
            service.execute(sql, null);
            service.streamQuery(sql, null).blockLast();

            assertFalse(logAppender.list.isEmpty());
            for (ILoggingEvent event : logAppender.list) {
                String message = event.getFormattedMessage();
                assertFalse(message.contains("SENSITIVE_LITERAL"), message);
                assertFalse(message.contains("xxxx"), message);
                assertTrue(message.contains("sql_fp=" + AuditService.fingerprint(sql)), message);
                assertTrue(message.contains("sql_len=" + sql.length()), message);
            }
        } finally {
            queryLogger.detachAppender(logAppender);
            logAppender.stop();
        }
    }
}
