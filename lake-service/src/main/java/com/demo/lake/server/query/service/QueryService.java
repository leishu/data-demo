package com.demo.lake.server.query.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.governance.MaskingCatalog;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.CodedException;
import com.demo.lake.server.query.model.Column;
import com.demo.lake.server.query.model.QueryEvent;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.model.TableInfo;
import com.demo.lake.server.observability.service.AuditService;
import io.trino.jdbc.TrinoResultSet;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Trino 查询执行：连接来自 Hikari 池，SQL 先过 {@link SqlGuard}。
 *
 * <p>JDBC 是阻塞 API，所以对外返回 Mono/Flux，并 {@code subscribeOn(blocking)} 到虚拟线程上执行。
 * Hikari 与 ResultSet 并没有变成响应式：那需要 r2dbc 驱动，Trino 没有，硬包一层只是把阻塞藏起来。</p>
 *
 * <p>HTTP 入口的用户查询走 {@code *WithQuota} 方法（先占配额再执行）；内部调用
 * （批作业历史、资产目录装配）走无配额方法，不占用户额度。</p>
 *
 * <p>成功日志与审计口径一致：只记 {@code sql_fp}（SHA-256 前 16 位）与 {@code sql_len}，
 * 不把 SQL 原文写进应用日志——原文默认只进可选的加密保险箱。</p>
 */
@Service
@Slf4j
public class QueryService {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    /** SSE 每批发多少行：太小帧数爆炸，太大首屏等得久 */
    private static final int STREAM_BATCH_ROWS = 200;

    /** catalog 出现两次（tables / columns），schema 走 ? 绑定 */
    private static final String LIST_TABLES_SQL = """
            SELECT t.table_name, t.table_type, c.column_name, c.data_type, c.comment
            FROM %s.information_schema.tables t
            LEFT JOIN %s.information_schema.columns c
            ON c.table_schema = t.table_schema AND c.table_name = t.table_name
            WHERE t.table_schema = ?
            ORDER BY t.table_name, c.ordinal_position
            """;
    private static final String SAMPLE_SQL = "SELECT * FROM %s.%s.%s LIMIT %d";

    private final JdbcTemplate jdbc;
    /** 内部轮询（运行历史/治理目录）走独立小连接池，不占用户查询名额与连接 */
    private final JdbcTemplate internalJdbc;
    /** 报表元数据 M1/M2 专用连接池 */
    private final JdbcTemplate reportMetaJdbc;
    /** 报表商户/品类下拉专用连接池 */
    private final JdbcTemplate reportOptionJdbc;
    private final LakeProperties properties;
    private final PlatformConfig platformConfig;
    private final Scheduler blocking;
    private final QueryQuotaService quotas;
    private final LongSupplier clockNanos;

    @Autowired
    public QueryService(
            @Qualifier("trinoJdbc")
            JdbcTemplate jdbc,
            @Qualifier("internalTrinoJdbc")
            JdbcTemplate internalJdbc,
            @Qualifier("reportMetaJdbc")
            JdbcTemplate reportMetaJdbc,
            @Qualifier("reportOptionJdbc")
            JdbcTemplate reportOptionJdbc,
            LakeProperties properties,
            PlatformConfig platformConfig,
            Scheduler blocking,
            QueryQuotaService quotas) {
        this(jdbc, internalJdbc, reportMetaJdbc, reportOptionJdbc, properties, platformConfig,
                blocking, quotas, System::nanoTime);
    }

    /** 包内测试构造器：额外接收可控时钟，预算/截止时间不真睡 */
    QueryService(
            JdbcTemplate jdbc,
            JdbcTemplate internalJdbc,
            JdbcTemplate reportMetaJdbc,
            JdbcTemplate reportOptionJdbc,
            LakeProperties properties,
            PlatformConfig platformConfig,
            Scheduler blocking,
            QueryQuotaService quotas,
            LongSupplier clockNanos) {
        this.jdbc = jdbc;
        this.internalJdbc = internalJdbc;
        this.reportMetaJdbc = reportMetaJdbc;
        this.reportOptionJdbc = reportOptionJdbc;
        this.properties = properties;
        this.platformConfig = platformConfig;
        this.blocking = blocking;
        this.quotas = quotas;
        this.clockNanos = clockNanos;
    }

    /** 兼容旧调用的构造（报表旁路池退回用户池）；Spring 用带 @Autowired 的 8 参主构造器 */
    public QueryService(
            JdbcTemplate jdbc,
            JdbcTemplate internalJdbc,
            LakeProperties properties,
            PlatformConfig platformConfig,
            Scheduler blocking,
            QueryQuotaService quotas) {
        this(jdbc, internalJdbc, jdbc, jdbc, properties, platformConfig, blocking, quotas, System::nanoTime);
    }

    /**
     * 用户发起的查询：先占配额再执行，HTTP 入口统一走这条。
     *
     * <p>配额只罩用户请求；{@code BatchHistoryService} / {@code GovernanceService} 这类内部调用
     * 直接用 {@link #executeQuiet} / {@link #listTables}，不占用户额度。</p>
     */
    public Mono<QueryResult> queryWithQuota(
            String client,
            String sql,
            Integer maxRows) {
        return Mono.usingWhen(quotas.acquire(client), permit -> query(sql, maxRows), quotas::release);
    }

    /** 报表包内配额包装：只操作状态库配额表，不占 Trino 连接；不对外 public，避免绕过配额 */
    <T> Mono<T> withQuota(
            String client,
            Supplier<Mono<T>> work) {
        return Mono.usingWhen(quotas.acquire(client), permit -> work.get(), quotas::release);
    }

    /**
     * 一次性返回完整结果（JSON 接口，也是控制台之外调用方最省事的形态）。
     *
     * <p>包内可见：用户入口走 {@link #queryWithQuota}，避免绕过配额。</p>
     */
    Mono<QueryResult> query(String sql, Integer maxRows) {
        return Mono.fromCallable(() -> execute(sql, maxRows)).subscribeOn(blocking);
    }

    /**
     * 周期性轮询（如运行历史列表）走这条：SQL 固定、几秒一次，INFO 会刷满日志，降到 debug 保留可查性。
     * 用的是内部 Trino 池，和用户查询的 {@link #queryWithQuota} 隔开。
     */
    public QueryResult executeQuiet(String sql, Integer maxRows) {
        return executeInternal(sql, maxRows, true, new Object[0]);
    }

    /** 带绑定参数的轮询版本：值走 {@code ?}，不拼进 SQL 字符串。 */
    public QueryResult executeQuiet(
            String sql,
            Integer maxRows,
            Object... params) {
        return executeInternal(sql, maxRows, true, params);
    }

    /**
     * 同步执行的实现，只允许在 blocking 调度器线程里调用。
     *
     * <p>包内可见：内部调用方（{@code BatchHistoryService} 等）走 {@link #executeQuiet}；
     * 错误翻译与 {@code SqlGuard} 都在这里，重写一遍 JDBC 只会把同一个坑再踩一次。</p>
     */
    QueryResult execute(String sql, Integer maxRows) {
        return executeInternal(sql, maxRows, false, new Object[0]);
    }

    /** 带绑定参数的版本：Trino JDBC 会把 {@code ?} 转成 PREPARE/EXECUTE USING 在服务端绑定。 */
    QueryResult execute(
            String sql,
            Integer maxRows,
            Object... params) {
        return executeInternal(sql, maxRows, false, params);
    }

    /**
     * 报表业务 SQL：在拿到连接后按语句绝对截止时刻重算剩余时间并设 JDBC query timeout；
     * 借连接等待由同一个 deadline 吸收，超时统一映射 503（不落成 400）。
     */
    QueryResult executeWithTimeout(
            String sql,
            Integer maxRows,
            long deadlineNanos,
            Object... params) {
        return executeReportSql(jdbc, sql, maxRows, deadlineNanos, true, params);
    }

    /** 报表元数据 M1/M2：走独立 reportMetaJdbc 池，共享短 deadline */
    QueryResult executeReportMeta(
            String sql,
            Integer maxRows,
            long deadlineNanos,
            Object... params) {
        return executeReportSql(reportMetaJdbc, sql, maxRows, deadlineNanos, true, params);
    }

    /** 报表下拉 distinct：走独立 reportOptionJdbc 池，按配置 timeout-seconds 设语句超时 */
    QueryResult executeReportOption(
            String sql,
            Integer maxRows,
            Object... params) {
        return executeReportSql(reportOptionJdbc, sql, maxRows, 0L, false, params);
    }

    private QueryResult executeReportSql(
            JdbcTemplate template,
            String sql,
            Integer maxRows,
            long deadlineNanos,
            boolean useDeadline,
            Object[] params) {
        String safeSql = SqlGuard.requireReadOnly(sql, properties.getQuery().isAllowWrites());
        int cap = properties.getQuery().getMaxRows();
        int limit = (maxRows == null || maxRows <= 0) ? cap : Math.min(maxRows, cap);
        long start = System.nanoTime();
        try {
            return template.execute((ConnectionCallback<QueryResult>) conn -> {
                int queryTimeoutSeconds;
                if (useDeadline) {
                    long remaining = deadlineNanos - clockNanos.getAsLong();
                    if (remaining <= 0) {
                        throw new TrinoUnavailableException("报表查询超出时间预算，未发往 Trino");
                    }
                    queryTimeoutSeconds = (int) Math.max(1,
                            (remaining + 999_999_999L) / 1_000_000_000L);
                } else {
                    queryTimeoutSeconds = Math.max(1, properties.getQuery().getTimeoutSeconds());
                }
                if (params.length == 0) {
                    try (Statement stmt = conn.createStatement()) {
                        stmt.setQueryTimeout(queryTimeoutSeconds);
                        try (ResultSet rs = stmt.executeQuery(safeSql)) {
                            return read(rs, limit, start, safeSql, false);
                        }
                    }
                }
                try (PreparedStatement stmt = conn.prepareStatement(safeSql)) {
                    stmt.setQueryTimeout(queryTimeoutSeconds);
                    for (int i = 0; i < params.length; i++) {
                        stmt.setObject(i + 1, jdbcParam(params[i]));
                    }
                    try (ResultSet rs = stmt.executeQuery()) {
                        return read(rs, limit, start, safeSql, false);
                    }
                }
            });
        } catch (RuntimeException e) {
            throw translateReport(e);
        }
    }

    private QueryResult executeInternal(
            String sql,
            Integer maxRows,
            boolean quiet,
            Object[] params) {
        String safeSql = SqlGuard.requireReadOnly(sql, properties.getQuery().isAllowWrites());
        int cap = properties.getQuery().getMaxRows();
        int limit = (maxRows == null || maxRows <= 0) ? cap : Math.min(maxRows, cap);

        JdbcTemplate template = quiet ? internalJdbc : jdbc;
        long start = System.nanoTime();
        try {
            return template.execute((ConnectionCallback<QueryResult>) conn -> {
                // 无参时保留 Statement：即席查询可能是 SHOW/DESCRIBE/EXPLAIN，
                // 这类语句塞不进 Trino 的 PREPARE / EXECUTE IMMEDIATE。
                if (params.length == 0) {
                    try (Statement stmt = conn.createStatement()) {
                        stmt.setQueryTimeout(properties.getQuery().getTimeoutSeconds());
                        try (ResultSet rs = stmt.executeQuery(safeSql)) {
                            return read(rs, limit, start, safeSql, quiet);
                        }
                    }
                }
                try (PreparedStatement stmt = conn.prepareStatement(safeSql)) {
                    stmt.setQueryTimeout(properties.getQuery().getTimeoutSeconds());
                    for (int i = 0; i < params.length; i++) {
                        stmt.setObject(i + 1, jdbcParam(params[i]));
                    }
                    try (ResultSet rs = stmt.executeQuery()) {
                        return read(rs, limit, start, safeSql, quiet);
                    }
                }
            });
        } catch (RuntimeException e) {
            throw translate(e);
        }
    }

    private QueryResult read(
            ResultSet rs,
            int limit,
            long start,
            String safeSql,
            boolean quiet) throws SQLException {
        List<Column> columns = readColumns(rs);
        int columnCount = columns.size();

        List<List<String>> rows = new ArrayList<>();
        boolean truncated = false;
        long maxChars = maxResultChars();
        long usedChars = 0;
        while (rs.next()) {
            // 读到第 limit+1 行才置 truncated：调用方 SQL 必须多取 1 行（语义入口按 limit+1 渲染）
            if (rows.size() >= limit) {
                truncated = true;
                break;
            }
            List<String> row = readRow(rs, columnCount);
            int rowChars = rowChars(row);
            if (usedChars + rowChars > maxChars) {
                // 行数没到上限，但字符预算已经用完：宽行同样能把响应撑成 OOM
                truncated = true;
                log.warn("查询结果达到字符预算 {}，提前截断: sql_fp={}",
                        maxChars, AuditService.fingerprint(safeSql));
                break;
            }
            rows.add(row);
            usedChars += rowChars;
        }

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        // 与审计侧同一口径：指纹 + 长度，SQL 原文（含字面量）不进应用日志
        String sqlFingerprint = AuditService.fingerprint(safeSql);
        if (quiet) {
            log.debug("query ok rows={} truncated={} {}ms sql_fp={} sql_len={}",
                    rows.size(), truncated, elapsedMs, sqlFingerprint, safeSql.length());
        } else {
            log.info("query ok rows={} truncated={} {}ms sql_fp={} sql_len={}",
                    rows.size(), truncated, elapsedMs, sqlFingerprint, safeSql.length());
        }
        return new QueryResult(columns, rows, rows.size(), truncated, elapsedMs, stats(rs));
    }

    /** 列定义：同步查询与流式查询共用，避免两处各写一遍 JDBC 元数据遍历。 */
    private static List<Column> readColumns(ResultSet rs) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int columnCount = md.getColumnCount();
        List<Column> columns = new ArrayList<>(columnCount);
        for (int i = 1; i <= columnCount; i++) {
            columns.add(new Column(md.getColumnLabel(i), md.getColumnTypeName(i)));
        }
        return columns;
    }

    /** 单行渲染：同步查询与流式查询共用，列数由调用方按元数据结果传入。 */
    private static List<String> readRow(ResultSet rs, int columnCount) throws SQLException {
        List<String> row = new ArrayList<>(columnCount);
        for (int i = 1; i <= columnCount; i++) {
            row.add(format(rs.getObject(i)));
        }
        return row;
    }

    /** 结果集的字符预算：max-rows 之外的第二道硬上界，配置非法时至少保留 1 个字符。 */
    private long maxResultChars() {
        return Math.max(1L, properties.getQuery().getMaxResultChars());
    }

    /** 一行渲染后占用的字符数（null 列按 0 计），用于在入缓冲前判断预算。 */
    private static int rowChars(List<String> row) {
        int total = 0;
        for (String value : row) {
            total += value == null ? 0 : value.length();
        }
        return total;
    }

    /**
     * 流式查询：先发列定义，再按 {@value #STREAM_BATCH_ROWS} 行一批发数据，最后发统计。
     *
     * <p>用 {@code Flux.create} 而不是 {@code generate}：这里是一条「边读 ResultSet 边发」的循环，
     * 天然有多个元素；行数被 maxRows 卡住，所以即使下游慢、sink 缓冲也是有界的。</p>
     */
    Flux<QueryEvent> streamQuery(String sql, Integer maxRows) {
        return Flux.<QueryEvent>create(sink -> {
            long start = System.nanoTime();
            String safeSql;
            int limit;
            try {
                safeSql = SqlGuard.requireReadOnly(sql, properties.getQuery().isAllowWrites());
                int cap = properties.getQuery().getMaxRows();
                limit = (maxRows == null || maxRows <= 0) ? cap : Math.min(maxRows, cap);
            } catch (RuntimeException e) {
                sink.error(e);
                return;
            }
            // 客户端断开时立刻取消：循环里的 isCancelled() 要等 rs.next() 返回才看得到，
            // 长查询第一行迟迟不来时，只靠它会让 Trino 在那边继续白算。
            // cancel 信号在事件循环上触发，Statement.cancel() 也是 JDBC 调用，卸到 blocking
            AtomicReference<Statement> running = new AtomicReference<>();
            sink.onCancel(() -> {
                Statement statement = running.get();
                if (statement != null) {
                    Mono.fromRunnable(() -> cancelQuietly(statement))
                            .subscribeOn(blocking)
                            .subscribe(ignored -> { },
                                    e -> log.warn("取消查询失败: {}", e.getMessage()));
                }
            });
            try (Connection conn = jdbc.getDataSource().getConnection();
                 Statement stmt = conn.createStatement()) {
                running.set(stmt);
                if (sink.isCancelled()) {
                    return;
                }
                stmt.setQueryTimeout(properties.getQuery().getTimeoutSeconds());
                try (ResultSet rs = stmt.executeQuery(safeSql)) {
                    List<Column> columns = readColumns(rs);
                    int columnCount = columns.size();
                    sink.next(new QueryEvent.Meta(columns));

                    List<List<String>> batch = new ArrayList<>(STREAM_BATCH_ROWS);
                    int count = 0;
                    boolean truncated = false;
                    boolean budgetExceeded = false;
                    long maxChars = maxResultChars();
                    long usedChars = 0;
                    while (rs.next()) {
                        if (sink.isCancelled()) {
                            // 浏览器关页 / 前端 abort：别让 Trino 在那边继续算
                            stmt.cancel();
                            return;
                        }
                        if (count >= limit) {
                            truncated = true;
                            break;
                        }
                        List<String> row = readRow(rs, columnCount);
                        int rowChars = rowChars(row);
                        if (usedChars + rowChars > maxChars) {
                            // BUFFER 的实际占用由「行数 × 单行宽度」决定，宽行必须单独兜住
                            truncated = true;
                            budgetExceeded = true;
                            break;
                        }
                        batch.add(row);
                        usedChars += rowChars;
                        count++;
                        if (batch.size() >= STREAM_BATCH_ROWS) {
                            // copy 一份再清空，否则 sink 里拿到的就是同一个正在被清空的 list
                            sink.next(new QueryEvent.Rows(List.copyOf(batch)));
                            batch.clear();
                        }
                    }
                    if (!batch.isEmpty()) {
                        sink.next(new QueryEvent.Rows(List.copyOf(batch)));
                    }
                    if (budgetExceeded) {
                        log.warn("流式结果达到字符预算 {}，提前截断: sql_fp={}",
                                maxChars, AuditService.fingerprint(safeSql));
                    }
                    long elapsedMs = (System.nanoTime() - start) / 1_000_000;
                    sink.next(new QueryEvent.Done(count, truncated, elapsedMs, stats(rs)));
                    log.info("stream ok rows={} truncated={} {}ms sql_fp={} sql_len={}",
                            count, truncated, elapsedMs, AuditService.fingerprint(safeSql), safeSql.length());
                    sink.complete();
                }
            } catch (SQLException e) {
                sink.error(translate(e));
            } catch (RuntimeException e) {
                sink.error(e);
            } finally {
                running.set(null);
            }
        }, FluxSink.OverflowStrategy.BUFFER).subscribeOn(blocking);
    }

    /** 取消正在执行的语句；语句已结束或连接已关时驱动可能抛 SQLException，忽略即可 */
    private static void cancelQuietly(Statement statement) {
        if (statement == null) {
            return;
        }
        try {
            statement.cancel();
        } catch (SQLException ignored) {
            // 语句已结束或连接已关闭，没有补救动作
        }
    }

    /** SSE 版本的用户查询：与 {@link #queryWithQuota} 共用同一套配额。 */
    public Flux<QueryEvent> streamQueryWithQuota(
            String client,
            String sql,
            Integer maxRows) {
        return Flux.usingWhen(quotas.acquire(client), permit -> streamQuery(sql, maxRows), quotas::release);
    }

    /**
     * 表清单 + 字段清单，全部走 Trino 自己的 information_schema，不额外维护一份表结构。
     *
     * <p>一次 left join 把表和列一起捞回来：建表 DDL 里的 {@code COMMENT '订单号'} 就是
     * {@code information_schema.columns.comment}，页面直接拿它当字段中文名。</p>
     */
    public Mono<List<TableInfo>> listTables() {
        return listTables(false);
    }

    /** 内部资产目录装配走这条：用独立 Trino 池，不占用户查询名额与连接 */
    public Mono<List<TableInfo>> listTablesQuiet() {
        return listTables(true);
    }

    private Mono<List<TableInfo>> listTables(boolean quiet) {
        return Mono.fromCallable(() -> {
            String sql = String.format(LIST_TABLES_SQL, catalog(), catalog());
            QueryResult rs = quiet
                    ? executeQuiet(sql, null, database())
                    : execute(sql, null, database());
            // 表名 → 表信息；left join 下没有列的表只出现一行，column_name 为 null
            Map<String, TableInfo> byTable = new LinkedHashMap<>();
            for (List<String> row : rs.rows()) {
                TableInfo info = byTable.computeIfAbsent(row.getFirst(),
                        name -> new TableInfo(database(), name, row.get(1), new ArrayList<>()));
                if (row.get(2) != null) {
                    info.columns().add(new Column(row.get(2), row.get(3), row.get(4)));
                }
            }
            return List.copyOf(byTable.values());
        }).subscribeOn(blocking);
    }

    /** 用户发起的表清单请求：占配额；内部资产目录装配走 {@link #listTables()}。 */
    public Mono<List<TableInfo>> listTablesWithQuota(String client) {
        return Mono.usingWhen(quotas.acquire(client), permit -> listTables(), quotas::release);
    }

    /** 默认采样走最严档：普通 QUERY 角色拿不到 merchant_id 明文；用户入口走 {@link #sampleWithQuota}。 */
    Mono<QueryResult> sample(String table, int limit) {
        return sample(table, limit, MaskingCatalog.Access.RESTRICTED);
    }

    /** 按调用方角色选目标：分析角色读 *_masked，审计角色读基础表，其余读 *_restricted。 */
    Mono<QueryResult> sample(
            String table,
            int limit,
            MaskingCatalog.Access access) {
        return Mono.fromCallable(() -> {
            int cappedLimit = Math.max(1, Math.min(limit, properties.getQuery().getMaxRows()));
            String sql = sampleSql(catalog(), database(), table, cappedLimit, access);
            return execute(sql, cappedLimit);
        }).subscribeOn(blocking);
    }

    /** 用户发起的采样请求：占配额，并按角色选脱敏视图。 */
    public Mono<QueryResult> sampleWithQuota(String client, String table, int limit,
                                             MaskingCatalog.Access access) {
        return Mono.usingWhen(quotas.acquire(client),
                permit -> sample(table, limit, access), quotas::release);
    }

    /** 包内可见，单测用：验证角色到视图名的映射，不用起 Trino */
    static String sampleSql(String catalog, String database, String table, int limit,
                            MaskingCatalog.Access access) {
        MaskingCatalog.Access effective = access == null ? MaskingCatalog.Access.RESTRICTED : access;
        String target = MaskingCatalog.targetFor(identifier(table), effective);
        return String.format(SAMPLE_SQL, identifier(catalog), identifier(database), identifier(target), limit);
    }

    private String catalog() {
        return identifier(platformConfig.catalogName());
    }

    private String database() {
        return identifier(platformConfig.database());
    }

    private static String identifier(String raw) {
        if (raw == null || !IDENTIFIER.matcher(raw).matches()) {
            throw new InvalidQueryException("非法标识符: " + raw);
        }
        return raw;
    }

    /** 报表路径专用翻译：已有业务异常原样放行，语句/deadline 超时显式映射 503，其余才走 translate */
    private static RuntimeException translateReport(Throwable e) {
        if (e instanceof CodedException && e instanceof RuntimeException runtime) {
            return runtime;
        }
        if (isTrinoQueryTimeout(e)) {
            return new TrinoUnavailableException("Trino 查询执行超时", e);
        }
        return translate(e);
    }

    /**
     * Trino JDBC 476 的 setQueryTimeout 下发会话属性 query_max_run_time，服务端超时返回
     * EXCEEDED_TIME_LIMIT（错误码 131075）的普通 SQLException，而不是 SQLTimeoutException；
     * 只认错误码或消息兵底，不把任意 SQL 异常都当 503。
     */
    private static boolean isTrinoQueryTimeout(Throwable error) {
        final int exceededTimeLimit = 131075;
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof SQLException sqlException && sqlException.getErrorCode() == exceededTimeLimit) {
                return true;
            }
            String message = cause.getMessage();
            if (message != null && message.toLowerCase(Locale.ROOT).contains("exceeded maximum time limit")) {
                return true;
            }
        }
        return false;
    }

    private static RuntimeException translate(Throwable e) {
        SQLException se = findSqlException(e);
        String msg = messageOf(se != null ? se : e);
        if (se != null && isConnectionIssue(se)) {
            return new TrinoUnavailableException(
                    "连不上 Trino，确认 coordinator 已启动（bin/infra.sh up trino）且 platform.trino.host/port 正确：" + msg, se);
        }
        return new QueryFailedException(msg, se != null ? se.getSQLState() : null,
                se != null ? se.getErrorCode() : 0, e);
    }

    /** jdbcTemplate 把 SQLException 翻译成 DataAccessException 后，原 SQLException 在 cause 链里 */
    private static SQLException findSqlException(Throwable e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException) {
                return sqlException;
            }
        }
        return null;
    }

    private static String messageOf(Throwable e) {
        String message = e.getMessage();
        return message != null ? message : e.toString();
    }

    /**
     * 连接类错误的判定：SQLState 08xxx 是标准做法，但 Hikari 池拿不到连接时抛的
     * SQLTransientConnectionException 没有 SQLState，只能按类型 + 根因判断。
     */
    private static boolean isConnectionIssue(SQLException e) {
        if (e.getSQLState() != null && e.getSQLState().startsWith("08")) {
            return true;
        }
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLTransientConnectionException || cause instanceof SQLNonTransientConnectionException) {
                return true;
            }
            if (cause instanceof java.net.ConnectException
                    || cause instanceof java.net.UnknownHostException
                    || cause instanceof java.net.SocketTimeoutException) {
                return true;
            }
            if (cause == cause.getCause()) {
                break;
            }
        }
        return false;
    }

    /**
     * JDBC 参数守卫：只准传「无时区值」——{@code LocalDate} / {@code LocalDateTime} / {@code java.sql.Date}
     * / 数字 / 字符串。
     *
     * <p>把 {@code java.sql.Timestamp}、{@code java.util.Date}、{@code Instant} 送进 Trino JDBC 的
     * {@code setObject} 会被驱动用 {@code toLocalDateTime()}（JVM 默认时区）转成 SQL 字面量：在 +08:00
     * 的机器上 {@code 2026-12-11T00:00Z} 变成 {@code TIMESTAMP '2026-12-11 08:00:00'}，查询窗口整体
     * 平移 8 小时，而且换一台时区不同的机器结果就变。这类参数在调用点就该是 {@code LocalDateTime}，
     * 到这里说明上游搞错了，宁可报错也不要静默出错（{@code docs/TIME_SEMANTICS.md} 规则 4）。</p>
     */
    private static Object jdbcParam(Object param) {
        if (param instanceof Timestamp
                || param instanceof Instant
                || param instanceof java.util.Date && !(param instanceof java.sql.Date)) {
            throw new IllegalArgumentException(
                    "JDBC 参数不能是时刻类型（请传 LocalDate/LocalDateTime）: " + param.getClass().getName());
        }
        return param;
    }

    /** QueryStats 的字段随驱动版本变，只取 toString，避免绑死内部 API */
    private static String stats(ResultSet rs) {
        try {
            if (rs instanceof TrinoResultSet trinoResult) {
                Object stats = trinoResult.getStats();
                return stats == null ? null : stats.toString();
            }
        } catch (RuntimeException ignore) {
            // 统计信息拿不到不影响结果
        }
        return null;
    }

    private static String format(Object value) {
        switch (value) {
            case null -> {
                return null;
            }
            case BigDecimal decimal -> {
                return decimal.toPlainString();
            }
            case Timestamp timestamp -> {
                // 不能用 Timestamp.toString()：它按 JVM 默认时区渲染，会把 UTC 时刻显示成 +8
                return timestamp.toInstant().toString();
            }
            case LocalDateTime wallClock -> {
                // Trino 的 timestamp / timestamp(6) 列回来的是 LocalDateTime（无时区），值就是 UTC 墙钟
                // （服务端会话 timezone=UTC）。统一按 ISO-8601 UTC 输出，调用方不必猜口径
                return DateTimeFormatter.ISO_INSTANT.format(wallClock.toInstant(ZoneOffset.UTC));
            }
            case OffsetDateTime offset -> {
                return offset.toInstant().toString();
            }
            case ZonedDateTime zoned -> {
                return zoned.toInstant().toString();
            }
            default -> {
            }
        }
        if (value instanceof java.sql.Date || value instanceof java.sql.Time) {
            return value.toString();
        }
        if (value instanceof byte[] bytes) {
            return "<binary " + bytes.length + "B>";
        }
        return String.valueOf(value);
    }
}
