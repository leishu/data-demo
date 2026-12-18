package com.demo.lake.server.query.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.support.DbLocks;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.util.retry.Retry;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Savepoint;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 查询配额：全局并发上限 + 单账号 60 秒滑动窗口，状态放在 Postgres。
 *
 * <p>以前信号量和窗口都在 JVM 里，多开一个实例额度就翻一倍。现在两者都在状态库，多实例共享；
 * {@code acquire-timeout-ms} 内抢不到并发名额才返回 429。</p>
 *
 * <p><b>并发名额</b>：{@code query_counters} 把上限切成最多 {@value #SHARD_COUNT} 个分片，
 * 占位是一条条件更新 {@code UPDATE ... SET used=used+1 WHERE shard=? AND used<cap}：
 * 每个分片一行锁，没有全局互斥锁，也不需要 {@code COUNT(*)}。分片容量按配置均分，
 * 总和恰好等于上限；配置变更立即生效（已占名额在归还时自然回落）。</p>
 *
 * <p><b>崩溃回收</b>：租约行记录自己占用的分片。实例被 kill 时 {@code usingWhen} 的清理来不及跑，
 * 下一次 acquire 按数据库时钟（Postgres {@code clock_timestamp()}）回收过期租约，
 * 并只对该轮实际删掉的行减回计数，避免与正常归还重复扣减。</p>
 *
 * <p><b>单账号限流</b>：{@code query_windows} 一秒一个桶，一桶一行累加计数；60 个桶覆盖滑动窗口。
 * 相比「每次请求一行」，高频下的写入量从 O(请求数) 降到 O(秒数)。</p>
 *
 * <p><b>等名额</b>：Postgres 下用独立长连接 {@code LISTEN query_slot_free}，归还租约时发
 * {@code pg_notify}（与删除同事务，commit 后才投递）；一次通知按当前空位唤醒多个本地等待者。
 * 通知可能丢失（重连/重启），所以保留应用层 deadline 兜底；LISTEN 不可用时退化为低频轮询。</p>
 *
 * <p>配额由 {@link QueryService} 的 {@code *WithQuota} 方法获取/释放；内部调用不占用户额度；
 * {@code usingWhen} 保证正常完成、出错、客户端取消都会归还名额。本类是 {@link QueryService}
 * 的实现细节，包内可见，不对外暴露。</p>
 */
@Service
@Slf4j
class QueryQuotaService {

    private static final long WINDOW_MS = 60_000;
    /** 租约在查询超时之外再留的余量，覆盖结果集读取与调度延迟 */
    private static final long LEASE_SLACK_MS = 5_000;
    /** 分片数固定；上限小于它时只启用「上限」个分片，每片一个名额 */
    private static final int SHARD_COUNT = 32;
    private static final String LEASES = StateDbTables.QUERY_LEASES;
    private static final String WINDOWS = StateDbTables.QUERY_WINDOWS;
    private static final String COUNTERS = StateDbTables.QUERY_COUNTERS;
    /** 名额释放通知的频道；只有 Postgres 有 LISTEN/NOTIFY，H2 自动走兜底轮询 */
    private static final String NOTIFY_CHANNEL = "query_slot_free";

    private static final String FIND_SHARD_COLUMN = """
            SELECT 1 FROM information_schema.columns
            WHERE LOWER(table_schema)='lake_batch' AND LOWER(table_name)='query_leases'
            AND LOWER(column_name)=?
            """;
    private static final String INSERT_COUNTER = "INSERT INTO " + COUNTERS + " (shard, used) VALUES (?,0)";
    private static final String DB_NOW_POSTGRES = "SELECT clock_timestamp()";
    private static final String DB_NOW = "SELECT CURRENT_TIMESTAMP";
    private static final String FIND_EXPIRED = """
            SELECT shard, COUNT(*) FROM %s WHERE expires_ms <= ? GROUP BY shard
            """.formatted(LEASES);
    private static final String DELETE_EXPIRED = "DELETE FROM " + LEASES + " WHERE shard=? AND expires_ms<=?";
    private static final String DECREMENT = "UPDATE " + COUNTERS + " SET used=used-? WHERE shard=? AND used>=?";
    private static final String DELETE_OLD_WINDOWS = "DELETE FROM " + WINDOWS + " WHERE bucket_ms<?";
    private static final String BUMP_WINDOW = "UPDATE " + WINDOWS + " SET used=used+1 WHERE client=? AND bucket_ms=?";
    private static final String INSERT_WINDOW = "INSERT INTO " + WINDOWS + " (client, bucket_ms, used) VALUES (?,?,1)";
    private static final String COUNT_WINDOW = """
            SELECT COALESCE(SUM(used),0) FROM %s WHERE client=? AND bucket_ms>?
            """.formatted(WINDOWS);
    private static final String TAKE_SLOT = "UPDATE " + COUNTERS + " SET used=used+1 WHERE shard=? AND used<?";
    private static final String SUM_USED = "SELECT COALESCE(SUM(used),0) FROM " + COUNTERS;
    private static final String INSERT_LEASE = """
            INSERT INTO %s (permit_id, client, shard, acquired_ms, expires_ms)
            VALUES (?,?,?,?,?)
            """.formatted(LEASES);
    private static final String FIND_LEASE_SHARD = "SELECT shard FROM " + LEASES + " WHERE permit_id=?";
    private static final String DELETE_LEASE = "DELETE FROM " + LEASES + " WHERE permit_id=?";
    private static final String NOTIFY_SQL = "SELECT pg_notify('" + NOTIFY_CHANNEL + "', '')";
    /** Postgres 的等锁超时；只有它按「名额忙」重试，其他 SQL 错误照常上抛 */
    private static final String LOCK_TIMEOUT_STATE = "55P03";

    /** listener 在专用连接上等待通知的超时：有通知立即返回，没有才等到这个上限 */
    private static final long LISTEN_WAIT_MS = 100;
    /** LISTEN 连接断开后的重连退避 */
    private static final long LISTEN_RECONNECT_MS = 1_000;
    private static final Object WAKE = new Object();

    private final LakeProperties properties;
    private final Scheduler blocking;
    private final LakeMetrics metrics;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    /** 本地等待队列：一次通知按空位数唤醒队首若干个，避免惊群 */
    private final Queue<Waiter> waiters = new ConcurrentLinkedQueue<>();
    /** 每收到一次 LISTEN 通知就自增：用来发现「通知早于等待者入队」的丢失窗口 */
    private final AtomicLong notificationSeq = new AtomicLong();
    /** LISTEN 连接当前可用；不可用时 acquire 自动退回低频轮询 */
    private volatile boolean listening;
    private volatile boolean postgres;
    private volatile Connection listenConn;
    private volatile Thread listenThread;
    private final AtomicBoolean listenerRunning = new AtomicBoolean();

    QueryQuotaService(LakeProperties properties, Scheduler blocking, LakeMetrics metrics,
                 @Qualifier("stateJdbc")
                 JdbcTemplate jdbc,
                 @Qualifier("stateTx")
                 TransactionTemplate tx) {
        this.properties = properties;
        this.blocking = blocking;
        this.metrics = metrics;
        this.jdbc = jdbc;
        this.tx = tx;
    }

    @PostConstruct
    void init() {
        try {
            jdbc.execute(StateDbDdl.schemaBatch());
            jdbc.execute(StateDbDdl.queryLeases());
            jdbc.execute(StateDbDdl.queryEvents()); // 老数据保留，新逻辑不再写它
            jdbc.execute(StateDbDdl.queryWindows());
            jdbc.execute(StateDbDdl.queryCounters());
            try {
                for (String index : StateDbDdl.queryIndexes()) {
                    jdbc.execute(index);
                }
            } catch (DataAccessException ignored) {
                // 老版本 H2 可能不支持 IF NOT EXISTS；索引只是优化，缺了不影响正确性
            }
            ensureShardColumn();
            ensureCounters();
            DbLocks.ensure(jdbc.getDataSource(), DbLocks.QUERY_QUOTA); // 兼容老库；当前配额已不用这把锁
            log.info("查询配额已落库: {} / {} / {}", LEASES, WINDOWS, COUNTERS);
        } catch (DataAccessException e) {
            log.warn("查询配额表初始化失败（配额接口暂不可用）: {}", e.getMessage());
        }

        String product = "unknown";
        try {
            product = jdbc.execute((ConnectionCallback<String>) conn ->
                    conn.getMetaData().getDatabaseProductName());
        } catch (DataAccessException e) {
            log.warn("读取状态库类型失败，配额唤醒退化为轮询: {}", e.getMessage());
        }
        postgres = product != null && product.toLowerCase(Locale.ROOT).contains("postgres");
        if (!postgres) {
            log.info("状态库 {} 无 LISTEN/NOTIFY，配额唤醒使用 {}ms 兜底轮询",
                    product, properties.getQuery().getQuotaFallbackPollMs());
            return;
        }

        LakeProperties.Batch.State state = properties.getBatch().getState();
        listenerRunning.set(true);
        listenThread = Thread.ofPlatform().daemon(true).name("query-slot-listener")
                .unstarted(() -> listenLoop(state.getUrl(), state.getUser(), state.getPassword()));
        listenThread.start();
    }

    /** 老库升级：租约表补分片列，已有行归到 0 号分片 */
    private void ensureShardColumn() {
        List<Long> found = jdbc.query(FIND_SHARD_COLUMN, (rs, index) -> rs.getLong(1), new Object[]{"shard"});
        if (found.isEmpty()) {
            jdbc.execute("ALTER TABLE " + LEASES + " ADD COLUMN " + StateDbDdl.queryLeasesAddShard());
        }
    }

    /** 固定分片行：重复初始化时靠 savepoint 吞掉主键冲突，其他数据不动 */
    private void ensureCounters() {
        tx.execute(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
            for (int shard = 0; shard < SHARD_COUNT; shard++) {
                Savepoint savepoint = conn.setSavepoint();
                try (PreparedStatement statement = conn.prepareStatement(INSERT_COUNTER)) {
                    statement.setInt(1, shard);
                    statement.executeUpdate();
                } catch (SQLException duplicate) {
                    conn.rollback(savepoint);
                } finally {
                    conn.releaseSavepoint(savepoint);
                }
            }
            return null;
        }));
    }

    @PreDestroy
    void destroy() {
        listenerRunning.set(false);
        Thread listenerThread = listenThread;
        if (listenerThread != null) {
            listenerThread.interrupt();
        }
        Connection connection = listenConn;
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // 关闭阶段，异常无需外抛
            }
        }
    }

    /** 专用长连接上循环 LISTEN；不在任何请求线程上做 IO */
    private void listenLoop(
            String url,
            String user,
            String password) {
        while (listenerRunning.get()) {
            try (Connection conn = DriverManager.getConnection(url, user, password)) {
                PGConnection pg = conn.unwrap(PGConnection.class);
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("LISTEN " + NOTIFY_CHANNEL);
                    listenConn = conn;
                    listening = true;
                    log.info("查询名额通知已连接: LISTEN {}", NOTIFY_CHANNEL);
                    while (listenerRunning.get()) {
                        // pgjdbc 的 getNotifications(timeout) 会阻塞等待 socket 上的通知：有通知立即返回，
                        // 没有才等到超时；比「SELECT 1 + sleep」少一次 SQL，通知到达时也不必再等满一个周期
                        for (PGNotification notification : pg.getNotifications((int) LISTEN_WAIT_MS)) {
                            if (NOTIFY_CHANNEL.equals(notification.getName())) {
                                notificationSeq.incrementAndGet();
                                wakeUpTo(freeSlots());
                            }
                        }
                    }
                }
            } catch (SQLException e) {
                if (listenerRunning.get()) {
                    log.warn("查询名额通知连接异常: {}", e.getMessage());
                }
            } finally {
                listening = false;
                listenConn = null;
                // 断线期间的通知可能丢失：让现有等待者重查一次，并改用轮询兜底
                wakeAll();
            }
            if (listenerRunning.get()) {
                try {
                    Thread.sleep(LISTEN_RECONNECT_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /** 当前空出的名额数；读失败时至少放一个等待者去重试，避免通知丢失造成假死 */
    private int freeSlots() {
        try {
            int maxConcurrent = Math.max(1, properties.getQuery().getMaxConcurrentQueries());
            Long used = jdbc.queryForObject(SUM_USED, Long.class);
            return Math.max(1, maxConcurrent - (used == null ? 0 : used.intValue()));
        } catch (DataAccessException e) {
            return 1;
        }
    }

    /** 一次通知只放一个等待者，空队列时才丢弃；避免 N 个等待者同时重查打满状态库 */
    void wakeOne() {
        wakeUpTo(1);
    }

    /** 按当前空位数唤醒队首若干个等待者；每个被唤醒者仍会各自走一次原子占位 */
    void wakeUpTo(int count) {
        int remaining = Math.max(1, count);
        while (remaining > 0) {
            Waiter waiter = waiters.poll();
            if (waiter == null) {
                return;
            }
            if (waiter.wake()) {
                remaining--;
            }
        }
    }

    /** 连接断开/重连成功时让所有本地等待者重查一次 */
    void wakeAll() {
        Waiter waiter;
        while ((waiter = waiters.poll()) != null) {
            waiter.wake();
        }
    }

    /** 登记一个等待者；Mono 被取消（客户端断开）时 doFinally 自动出队 */
    Mono<Object> registerWaiter() {
        return registerWaiter(notificationSeq.get());
    }

    /**
     * 登记等待者，并处理「通知早于入队」的丢失窗口：
     * 如果在本轮尝试开始之后已经收到过通知，说明那次唤醒没找到我们，直接返回让调用方立刻重试，
     * 不用干等到 deadline（默认 3s）再报 429。
     */
    Mono<Object> registerWaiter(long observedSeq) {
        return Mono.defer(() -> {
            Waiter waiter = new Waiter();
            waiters.add(waiter);
            if (notificationSeq.get() != observedSeq) {
                waiters.remove(waiter);
                return Mono.just(WAKE);
            }
            return waiter.signal.then(Mono.just(WAKE))
                    .doFinally(sig -> waiters.remove(waiter));
        });
    }

    int pendingWaiters() {
        return waiters.size();
    }

    /** 切换唤醒方式：生产由 LISTEN 连接管理，单测用它模拟 Postgres 主路径 */
    void setListening() {
        this.listening = true;
    }

    /** 拿到名额才能执行查询；限流或超时都抛 {@link QueryQuotaExceededException} → 429 */
    Mono<Permit> acquire(String client) {
        String key = client == null || client.isBlank() ? "anonymous" : client;
        int maxRate = Math.max(1, properties.getQuery().getMaxQueriesPerMinute());
        int maxConcurrent = Math.max(1, properties.getQuery().getMaxConcurrentQueries());
        long leaseMs = Math.max(1, properties.getQuery().getTimeoutSeconds()) * 1000L + LEASE_SLACK_MS;
        long lockTimeoutMs = Math.max(1, properties.getQuery().getAcquireTimeoutMs());

        // deadline / permitId 必须在订阅时生成：Mono 可能先组装、后订阅，
        // 在组装时算 deadline 会让等待窗口被提前消耗，permitId 也可能被多个订阅共用
        return Mono.defer(() -> {
            long deadline = System.currentTimeMillis() + lockTimeoutMs;
            String permitId = UUID.randomUUID().toString();
            return Mono.defer(() -> {
                        // 先记下通知序号：本次尝试期间若有人归还名额，序号会变，
                        // 等待者入队时就能发现那次通知已经错过，立刻重试而不是干等 deadline
                        long observedSeq = notificationSeq.get();
                        return Mono.fromCallable(
                                        () -> new Attempt(tryOnce(key, maxRate, maxConcurrent, permitId, leaseMs, lockTimeoutMs)))
                                .subscribeOn(blocking)
                                .flatMap(attempt -> {
                                    String reason = attempt.reason();
                                    if (reason == null) {
                                        return Mono.just(new Permit(this, permitId));
                                    }
                                    if ("rate-limit".equals(reason)) {
                                        metrics.quotaRejected("rate-limit");
                                        return Mono.error(new QueryQuotaExceededException(
                                                "查询太频繁：每分钟最多 " + maxRate + " 次，请稍后再试"));
                                    }
                                    return Mono.error(new SlotBusy(observedSeq));
                                });
                    })
                    .retryWhen(Retry.withThrowable(errors -> errors.concatMap(failure -> {
                        if (!(failure instanceof SlotBusy busy)) {
                            return Mono.error(failure); // rate-limit 等错误立即透传
                        }
                        long remaining = deadline - System.currentTimeMillis();
                        if (remaining <= 0) {
                            metrics.quotaRejected("concurrency");
                            return Mono.error(concurrencyExceeded(maxConcurrent));
                        }

                        // 主路径：等通知；LISTEN 不可用时退化为低频轮询（只作兜底，不是主唤醒机制）
                        long pollMs = Math.max(1, properties.getQuery().getQuotaFallbackPollMs());
                        Mono<Object> awakened = listening
                                ? registerWaiter(busy.observedSeq())
                                : Mono.delay(Duration.ofMillis(Math.min(pollMs, remaining))).then(Mono.just(WAKE));
                        Mono<Object> timeout = Mono.delay(Duration.ofMillis(remaining))
                                .then(Mono.<Object>error(concurrencyExceeded(maxConcurrent)))
                                .doOnError(e -> metrics.quotaRejected("concurrency"));
                        return Mono.firstWithSignal(awakened, timeout);
                    })));
        });
    }

    private QueryQuotaExceededException concurrencyExceeded(int maxConcurrent) {
        return new QueryQuotaExceededException(
                "并发查询已满（上限 " + maxConcurrent + "），请稍后重试");
    }

    Mono<Void> release(Permit permit) {
        return Mono.<Void>fromRunnable(permit::close).subscribeOn(blocking);
    }

    /** @return null 表示拿到名额；否则是拒绝原因（rate-limit / concurrency） */
    private String tryOnce(String client, int maxRate, int maxConcurrent, String permitId,
                           long leaseMs, long lockTimeoutMs) {
        return tx.execute(status -> jdbc.execute((ConnectionCallback<String>) conn -> {
            try {
                DbLocks.setLockTimeout(conn, lockTimeoutMs);
                long now = dbNow(conn);
                // 已超限的快速拒绝：不跑 cleanup、不做 bump 写放大，也不触发事务回滚前的写日志；
                // 并发下先读可能偏小，所以下面 bump 后仍保留一次最终判定保证语义不变。
                if (countWindow(conn, client, now - WINDOW_MS) >= maxRate) {
                    status.setRollbackOnly();
                    return "rate-limit";
                }
                cleanup(conn, now);
                long bucket = now / 1_000L * 1_000L;
                bumpWindow(conn, client, bucket);
                // 先累加再判定：第 maxRate 次仍放行，第 maxRate+1 次才拒绝
                if (countWindow(conn, client, now - WINDOW_MS) > maxRate) {
                    status.setRollbackOnly();
                    return "rate-limit";
                }
                int activeShards = Math.min(SHARD_COUNT, maxConcurrent);
                int startShard = Math.floorMod(permitId.hashCode(), activeShards);
                int shard = takeSlot(conn, activeShards, maxConcurrent, startShard);
                if (shard < 0) {
                    status.setRollbackOnly();
                    return "concurrency";
                }
                insertLease(conn, permitId, client, shard, now, now + leaseMs);
                return null;
            } catch (SQLException e) {
                if (!LOCK_TIMEOUT_STATE.equals(e.getSQLState())) {
                    throw e; // 表缺失等真实故障照常上抛，不要伪装成 429
                }
                status.setRollbackOnly();
                return "concurrency";
            }
        }));
    }

    private void cleanup(Connection conn, long now) throws SQLException {
        List<Expired> expired = new ArrayList<>();
        try (PreparedStatement select = conn.prepareStatement(FIND_EXPIRED)) {
            select.setLong(1, now);
            try (ResultSet rs = select.executeQuery()) {
                while (rs.next()) {
                    expired.add(new Expired(rs.getInt(1), rs.getInt(2)));
                }
            }
        }
        for (Expired item : expired) {
            int removed;
            try (PreparedStatement delete = conn.prepareStatement(DELETE_EXPIRED)) {
                delete.setInt(1, item.shard());
                delete.setLong(2, now);
                removed = delete.executeUpdate();
            }
            if (removed > 0) {
                decrement(conn, item.shard(), removed);
            }
        }
        try (PreparedStatement delete = conn.prepareStatement(DELETE_OLD_WINDOWS)) {
            delete.setLong(1, now - WINDOW_MS - 1_000L);
            delete.executeUpdate();
        }
    }

    private void bumpWindow(
            Connection conn,
            String client,
            long bucket) throws SQLException {
        if (updateWindow(conn, client, bucket) > 0) {
            return;
        }
        // 同秒并发首次写入：抢占插入，失败就回退到更新（savepoint 避免 Postgres 事务被标记 aborted）
        Savepoint savepoint = conn.setSavepoint();
        try (PreparedStatement insert = conn.prepareStatement(INSERT_WINDOW)) {
            insert.setString(1, client);
            insert.setLong(2, bucket);
            insert.executeUpdate();
        } catch (SQLException duplicate) {
            conn.rollback(savepoint);
            updateWindow(conn, client, bucket);
        } finally {
            conn.releaseSavepoint(savepoint);
        }
    }

    private int updateWindow(
            Connection conn,
            String client,
            long bucket) throws SQLException {
        try (PreparedStatement update = conn.prepareStatement(BUMP_WINDOW)) {
            update.setString(1, client);
            update.setLong(2, bucket);
            return update.executeUpdate();
        }
    }

    private long countWindow(
            Connection conn,
            String client,
            long sinceMs) throws SQLException {
        try (PreparedStatement select = conn.prepareStatement(COUNT_WINDOW)) {
            select.setString(1, client);
            select.setLong(2, sinceMs);
            try (ResultSet rs = select.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /** 从起始分片轮转尝试；返回抢到的分片号，-1 表示所有分片都满 */
    private int takeSlot(Connection conn, int activeShards, int maxConcurrent, int startShard)
            throws SQLException {
        int base = maxConcurrent / activeShards;
        int remainder = maxConcurrent % activeShards;
        for (int offset = 0; offset < activeShards; offset++) {
            int shard = (startShard + offset) % activeShards;
            int capacity = base + (shard < remainder ? 1 : 0);
            try (PreparedStatement update = conn.prepareStatement(TAKE_SLOT)) {
                update.setInt(1, shard);
                update.setInt(2, capacity);
                if (update.executeUpdate() == 1) {
                    return shard;
                }
            }
        }
        return -1;
    }

    private void insertLease(Connection conn, String permitId, String client, int shard,
                             long acquiredMs, long expiresMs) throws SQLException {
        try (PreparedStatement insert = conn.prepareStatement(INSERT_LEASE)) {
            insert.setString(1, permitId);
            insert.setString(2, client);
            insert.setInt(3, shard);
            insert.setLong(4, acquiredMs);
            insert.setLong(5, expiresMs);
            insert.executeUpdate();
        }
    }

    private void releaseSlot(String permitId) {
        long lockTimeoutMs = Math.max(1, properties.getQuery().getAcquireTimeoutMs());
        try {
            tx.execute(status -> jdbc.execute((ConnectionCallback<Void>) conn -> {
                DbLocks.setLockTimeout(conn, lockTimeoutMs);
                int shard = findLeaseShard(conn, permitId);
                int deleted;
                try (PreparedStatement delete = conn.prepareStatement(DELETE_LEASE)) {
                    delete.setString(1, permitId);
                    deleted = delete.executeUpdate();
                }
                // 只有真正删掉行的那一方减计数：与过期回收并发时不会重复扣减
                if (deleted == 1 && shard >= 0) {
                    decrement(conn, shard, 1);
                }
                // pg_notify 是事务性的：随删除一起 commit 后才投递，等待者醒来一定能看见空出的名额。
                // 通知本身 best-effort，失败只回滚通知，不丢名额归还。
                if (postgres) {
                    Savepoint beforeNotify = conn.setSavepoint();
                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute(NOTIFY_SQL);
                    } catch (SQLException e) {
                        conn.rollback(beforeNotify);
                        log.warn("通知查询名额释放失败（等待者仍会超时兜底）: {}", e.getMessage());
                    } finally {
                        conn.releaseSavepoint(beforeNotify);
                    }
                }
                return null;
            }));
        } catch (DataAccessException e) {
            log.error("归还查询名额失败（租约到期后会被回收）: {}", e.getMessage());
        }
    }

    private int findLeaseShard(Connection conn, String permitId) throws SQLException {
        try (PreparedStatement select = conn.prepareStatement(FIND_LEASE_SHARD)) {
            select.setString(1, permitId);
            try (ResultSet rs = select.executeQuery()) {
                return rs.next() ? rs.getInt(1) : -1;
            }
        }
    }

    private void decrement(
            Connection conn,
            int shard,
            int amount) throws SQLException {
        try (PreparedStatement update = conn.prepareStatement(DECREMENT)) {
            update.setInt(1, amount);
            update.setInt(2, shard);
            update.setInt(3, amount);
            update.executeUpdate();
        }
    }

    /** 权威时钟：Postgres 用 clock_timestamp()，H2 用 CURRENT_TIMESTAMP，避免实例时钟漂移 */
    private long dbNow(Connection conn) throws SQLException {
        String sql = postgres ? DB_NOW_POSTGRES : DB_NOW;
        try (
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            rs.next();
            return rs.getTimestamp(1).getTime();
        }
    }

    private record Expired(int shard, int count) {
    }

    /** 一次查询的名额，close 多次只会归还一次 */
    static final class Permit implements AutoCloseable {
        private final QueryQuotaService owner;
        private final String permitId;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Permit(QueryQuotaService owner, String permitId) {
            this.owner = owner;
            this.permitId = permitId;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                owner.releaseSlot(permitId);
            }
        }
    }

    /** 本地等待者：Sinks.One 保证一次通知只唤醒一个订阅者 */
    private static final class Waiter {
        final Mono<Object> signal;
        private final Sinks.One<Object> sink = Sinks.one();

        Waiter() {
            this.signal = sink.asMono();
        }

        boolean wake() {
            return sink.tryEmitValue(WAKE).isSuccess();
        }
    }

    /** 包一层再交给 fromCallable：它把 null 当成 empty，会吞掉「拿到名额」的结果 */
    private record Attempt(String reason) {
    }

    /** 内部重试信号：只有并发名额不足才重试，限流错误立即透传 */
    private static final class SlotBusy extends RuntimeException {
        /** 本次尝试开始前看到的通知序号，用于识别「通知早于等待者入队」 */
        private final long observedSeq;

        private SlotBusy(long observedSeq) {
            super(null, null, false, false);
            this.observedSeq = observedSeq;
        }

        long observedSeq() {
            return observedSeq;
        }
    }
}
