package com.demo.lake.server.query.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.model.AuditEvent;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.report.service.ReportService;
import com.demo.lake.server.report.model.MerchantListView;
import com.demo.lake.server.report.model.ReportOptionSearchRequest;
import com.demo.lake.server.report.model.ReportOverviewRequest;
import com.demo.lake.server.query.service.InvalidReportRangeException;
import com.demo.lake.server.report.model.ReportOverviewView;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 三池隔离：reportOptionJdbc / reportMetaJdbc / internalJdbc 各自打满不互相拖垮 */
@ResourceLock("iceberg-h2")
class ReportServicePoolIsolationTest {

    private static final String URL = "jdbc:h2:mem:iceberg;DB_CLOSE_DELAY=-1";

    private static final class ToggleDataSource implements DataSource {
        private final JdbcDataSource delegate = new JdbcDataSource();
        volatile boolean exhausted;

        ToggleDataSource() {
            delegate.setURL(URL);
            delegate.setUser("sa");
            delegate.setPassword("");
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (exhausted) {
                throw new SQLTransientConnectionException("模拟连接池打满");
            }
            return delegate.getConnection();
        }

        @Override
        public Connection getConnection(
                String user,
                String password) throws SQLException {
            if (exhausted) {
                throw new SQLTransientConnectionException("模拟连接池打满");
            }
            return delegate.getConnection(user, password);
        }

        @Override
        public PrintWriter getLogWriter() {
            return delegate.getLogWriter();
        }

        @Override
        public void setLogWriter(PrintWriter out) {
            delegate.setLogWriter(out);
        }

        @Override
        public void setLoginTimeout(int seconds) {
            delegate.setLoginTimeout(seconds);
        }

        @Override
        public int getLoginTimeout() {
            return delegate.getLoginTimeout();
        }

        @Override
        public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            return delegate.unwrap(iface);
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return delegate.isWrapperFor(iface);
        }
    }

    private ToggleDataSource business;
    private ToggleDataSource meta;
    private ToggleDataSource option;
    private ToggleDataSource internal;

    @BeforeEach
    void setUpDatabase() throws Exception {
        try (Connection conn = DriverManager.getConnection(URL, "sa", "");
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
            stmt.execute("CREATE SCHEMA lake");
            stmt.execute("""
                    CREATE TABLE iceberg.lake.gold_daily_revenue (
                      dt DATE, merchant_id VARCHAR, category VARCHAR,
                      order_cnt BIGINT, buyer_cnt BIGINT,
                      gmv DECIMAL(18,2), refund_amount DECIMAL(18,2),
                      net_revenue DECIMAL(18,2), updated_at TIMESTAMP)
                    """);
            stmt.execute("""
                    INSERT INTO iceberg.lake.gold_daily_revenue VALUES
                    (DATE '2026-12-21', 'M001', 'c1', 2, 2, 100.00, 5.00, 95.00,
                     TIMESTAMP '2026-12-21 02:31:00')
                    """);
        }
        business = new ToggleDataSource();
        meta = new ToggleDataSource();
        option = new ToggleDataSource();
        internal = new ToggleDataSource();
    }

    private ReportService service(
            QueryService queryService,
            AuditBuffer buffer,
            AtomicLong clockNanos) {
        LakeProperties properties = new LakeProperties();
        ReportQueryExecutor executor = new ReportQueryExecutor(
                queryService, properties, Schedulers.immediate(), clockNanos::get);
        return new ReportService(PlatformConfig.load(), properties, executor,
                new AuditService(buffer), null, Schedulers.immediate());
    }

    private QueryService queryService() {
        AtomicLong clockNanos = new AtomicLong();
        return new QueryService(
                new JdbcTemplate(business),
                new JdbcTemplate(internal),
                new JdbcTemplate(meta),
                new JdbcTemplate(option),
                new LakeProperties(),
                PlatformConfig.load(),
                Schedulers.immediate(),
                null,
                clockNanos::get) {
            @Override
            <T> Mono<T> withQuota(
                    String client,
                    java.util.function.Supplier<Mono<T>> work) {
                return work.get();
            }
        };
    }

    @Test
    void 下拉池打满时overview仍成功而下拉返回503() {
        option.exhausted = true;
        AuditBuffer buffer = new AuditBuffer();
        AtomicLong clockNanos = new AtomicLong();
        ReportService service = service(queryService(), buffer, clockNanos);

        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertNotNull(view);
        assertEquals("100.00", view.kpis().gmv().value());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("success", event.fields().get("outcome"));
        assertEquals("3", event.fields().get("executedSqlCount"));

        assertThrows(TrinoUnavailableException.class, () -> service.merchants(
                new ReportOptionSearchRequest(null, null, null), "viewer").block());
    }

    @Test
    void 元数据池打满时overview返回503并写一条错误审计() {
        meta.exhausted = true;
        AuditBuffer buffer = new AuditBuffer();
        AtomicLong clockNanos = new AtomicLong();
        ReportService service = service(queryService(), buffer, clockNanos);

        assertThrows(TrinoUnavailableException.class, () -> service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block());

        assertEquals(1, buffer.recent(10).size());
        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("report.query", event.event());
        assertEquals("error", event.fields().get("outcome"));
        assertEquals("QUERY_ENGINE_UNAVAILABLE", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
        assertTrue(event.fields().containsKey("request_fp"));
        assertFalse(event.fields().containsKey("sql_fp"));
    }

    @Test
    void 内部轮询池打满不影响元数据与下拉() {
        internal.exhausted = true;
        AuditBuffer buffer = new AuditBuffer();
        AtomicLong clockNanos = new AtomicLong();
        QueryService queryService = queryService();
        ReportService service = service(queryService, buffer, clockNanos);

        ReportOverviewView view = service.overview(
                new ReportOverviewRequest(7, null, null, null, null),
                "viewer", AuditContext.system(), null).block();
        assertNotNull(view);
        MerchantListView merchants = service.merchants(
                new ReportOptionSearchRequest(null, null, null), "viewer").block();
        assertNotNull(merchants);
        assertEquals("M001", merchants.items().getFirst().merchantId());
        assertThrows(TrinoUnavailableException.class,
                () -> queryService.executeQuiet("SELECT 1", null));
    }

    @Test
    void 元数据池打满时非法区间仍先返回400且不加载元数据() {
        meta.exhausted = true;
        AuditBuffer buffer = new AuditBuffer();
        AtomicLong clockNanos = new AtomicLong();
        ReportService service = service(queryService(), buffer, clockNanos);

        assertThrows(InvalidReportRangeException.class, () -> service.overview(
                new ReportOverviewRequest(10, null, null, null, null),
                "viewer", AuditContext.system(), null).block());

        AuditEvent event = buffer.recent(1).getFirst();
        assertEquals("report.query", event.event());
        assertEquals("REPORT_RANGE_INVALID", event.fields().get("error_code"));
        assertEquals("0", event.fields().get("executedSqlCount"));
    }
}
