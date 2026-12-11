package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.RunKind;
import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.RunsView;
import com.demo.lake.server.query.service.TrinoUnavailableException;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * 读湖表 {@code ops.batch_runs} 里的运行历史（由 BatchApp 在作业结束时写入）。
 *
 * <p>这是旁路数据源，三条降级规则：</p>
 * <ol>
 *   <li>表不存在（从没跑过 init）→ 空列表 + NOT_INITIALIZED，不去执行注定报错的查询；</li>
 *   <li>Trino 连不上 / 查询失败 → 空列表 + UNAVAILABLE/ERROR，只记 warn；</li>
 *   <li>探测结果缓存 {@value #PROBE_TTL_SECONDS}s：页面每 6s 刷一次列表，
 *       不能每次都去问 information_schema，也不能让「刚跑完 init」等太久。</li>
 * </ol>
 *
 * <p>读列表的结果本身也缓存 {@value #CACHE_TTL_SECONDS}s 并单飞：多开几个页面时，
 * 6s 的轮询会被放大成 N 倍，缓存把同一时间窗内的重复读合并成一次 Trino 查询。</p>
 *
 * <p>缓存过期后采用 stale-while-revalidate：先返回旧快照，后台虚拟线程再回源刷新，
 * 慢 Trino 不会把所有轮询请求挂在 ReentrantLock 上。只有完全没有缓存（或旧到超过
 * {@value #STALE_MAX_SECONDS}s）才同步回源；本实例的作业结束会 {@link #invalidate()}，
 * 所以刚跑完的记录不需要等 TTL。</p>
 *
 * <p>同步读方法都是阻塞 JDBC，调用方保证跑在 blocking 调度器上（{@link BatchJobService} 负责）；
 * 后台刷新自己起虚拟线程，不占请求线程。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class BatchHistoryService {

    private static final long PROBE_TTL_SECONDS = 15;
    private static final long PROBE_TTL_NANOS = TimeUnit.SECONDS.toNanos(PROBE_TTL_SECONDS);
    /**
     * 轮询缓存：略大于页面 6s 节拍，同一份结果能覆盖下一次轮询（约每 12s 回源一次）。
     * 本进程的作业一旦结束会 {@link #invalidate()}，所以不会让「刚跑完」的记录延迟出现。
     */
    private static final long CACHE_TTL_SECONDS = 10;
    private static final long CACHE_TTL_NANOS = TimeUnit.SECONDS.toNanos(CACHE_TTL_SECONDS);
    /** 陈旧超过这个年龄就同步回源，避免刷新一直失败时页面永远拿旧数据 */
    private static final long STALE_MAX_SECONDS = 300;
    private static final long STALE_MAX_NANOS = TimeUnit.SECONDS.toNanos(STALE_MAX_SECONDS);
    /** run id 来自路径变量，虽已走 {@code ?} 绑定，仍卡死字符集作为输入校验 */
    private static final Pattern RUN_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,79}");
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final int MAX_LIMIT = 100;

    private static final String SELECT_RUNS = """
            SELECT run_id, job, command, status, exit_code, started_ms, finished_ms,
            duration_ms, log_file, message, logical_date, run_kind, failure_class, run_seq FROM %s
            """;
    private static final String SELECT_RECENT = SELECT_RUNS + " ORDER BY started_ms DESC LIMIT %d";
    // 重排复用同一 run_id，归档里会有多次尝试；详情/对账必须取最新一次，不能被旧终态盖掉
    private static final String SELECT_BY_ID =
            SELECT_RUNS + " WHERE run_id = ? ORDER BY started_ms DESC LIMIT 1";
    private static final String TABLE_EXISTS = """
            SELECT COUNT(*) FROM %s.information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """;

    private final QueryService queryService;
    private final PlatformConfig platformConfig;

    /** 虚拟线程上用 ReentrantLock 而不是 synchronized：锁内是阻塞 JDBC，synchronized 会 pin 住 carrier */
    private final ReentrantLock cacheLock = new ReentrantLock();
    private final AtomicBoolean refreshing = new AtomicBoolean();
    private volatile Snapshot cached;
    /** 后台刷新期间若作业结束触发 invalidate，丢弃这次过期结果，别把刚结束的记录盖掉 */
    private volatile long invalidatedAtNanos;

    private volatile long probedAtNanos;
    private volatile boolean present;

    public record Result(List<BatchRun> runs, RunsView.History history) {
    }

    /** 最近一次读到的列表；limit 变了就重查（页面固定 20，实际只有一种） */
    private record Snapshot(long atNanos, int limit, Result result) {
    }

    /** 最近 limit 条历史；任何失败都降级成空列表 + 状态说明 */
    public Result recent(int limit) {
        int cappedLimit = Math.clamp(limit, 1, MAX_LIMIT);
        Result hit = fresh(cappedLimit);
        if (hit != null) {
            return hit;
        }
        // 有旧快照就先返回，后台单飞刷新；慢 Trino 不挡页面
        Snapshot stale = cached;
        if (stale != null && stale.limit() == cappedLimit
                && System.nanoTime() - stale.atNanos() < STALE_MAX_NANOS) {
            if (refreshing.compareAndSet(false, true)) {
                long requestedAt = System.nanoTime();
                Thread.ofVirtual().name("batch-history-refresh").start(() -> {
                    try {
                        Result loaded = load(cappedLimit);
                        if (invalidatedAtNanos <= requestedAt) {
                            cached = new Snapshot(System.nanoTime(), cappedLimit, loaded);
                        }
                    } finally {
                        refreshing.set(false);
                    }
                });
            }
            return stale.result();
        }

        // 没有可用快照：同步单飞回源，避免 N 个页面同时打 Trino
        cacheLock.lock();
        try {
            // 记下开始时刻：回源期间若有 invalidate()，这次结果已经过期，不能写回缓存
            long requestedAt = System.nanoTime();
            hit = fresh(cappedLimit);
            if (hit != null) {
                return hit;
            }
            Result loaded = load(cappedLimit);
            if (invalidatedAtNanos <= requestedAt) {
                cached = new Snapshot(System.nanoTime(), cappedLimit, loaded);
            }
            return loaded;
        } finally {
            cacheLock.unlock();
        }
    }

    private Result fresh(int limit) {
        Snapshot snapshot = cached;
        if (snapshot == null || snapshot.limit() != limit) {
            return null;
        }
        return System.nanoTime() - snapshot.atNanos() < CACHE_TTL_NANOS ? snapshot.result() : null;
    }

    private Result load(int cappedLimit) {
        String table = table();
        try {
            if (!present()) {
                return new Result(List.of(), new RunsView.History(RunsView.History.Status.NOT_INITIALIZED,
                        "运行历史表 " + table + " 还没建（先跑一次 init），当前只显示本进程的记录", table));
            }
            return new Result(latestAttempts(select(String.format(SELECT_RECENT, table(), cappedLimit))),
                    new RunsView.History(RunsView.History.Status.OK, null, table));
        } catch (TrinoUnavailableException e) {
            invalidateProbe();
            log.warn("读运行历史失败（Trino 不可用）: {}", e.getMessage());
            return new Result(List.of(), new RunsView.History(RunsView.History.Status.UNAVAILABLE,
                    "连不上 Trino，当前只显示本进程的运行记录", table));
        } catch (RuntimeException e) {
            invalidateProbe();
            log.warn("读运行历史失败: {}", e.getMessage());
            return new Result(List.of(), new RunsView.History(RunsView.History.Status.ERROR,
                    "读运行历史失败：" + e.getMessage(), table));
        }
    }

    /** 作业状态变化后调用：下次读列表立刻回源，也重新探测表在不在 */
    public void invalidate() {
        invalidatedAtNanos = System.nanoTime();
        cached = null;
        invalidateProbe();
    }

    /** 按 id 查湖表历史的结果：区分「确实没有」和「查询不可用」，对账不能把后者当失联。 */
    public enum LookupStatus {
        FOUND,
        NOT_FOUND,
        UNAVAILABLE
    }

    public record Lookup(BatchRun run, LookupStatus status) {
    }

    /** 服务重启后按 id 找回一条历史；找不到或读不到都返回 null，由调用方给 404 */
    public BatchRun find(String id) {
        return lookup(id).run();
    }

    /**
     * 带状态的查找：Trino 抖动返回 {@link LookupStatus#UNAVAILABLE}，
     * 对账据此跳过本轮，而不是把仍活着的 RUNNING 记成失联。
     */
    public Lookup lookup(String id) {
        if (id == null || !RUN_ID.matcher(id).matches()) {
            return new Lookup(null, LookupStatus.NOT_FOUND);
        }
        try {
            if (!present()) {
                return new Lookup(null, LookupStatus.NOT_FOUND);
            }
            List<BatchRun> hits = select(String.format(SELECT_BY_ID, table()), id);
            return hits.isEmpty()
                    ? new Lookup(null, LookupStatus.NOT_FOUND)
                    : new Lookup(hits.getFirst(), LookupStatus.FOUND);
        } catch (RuntimeException e) {
            invalidateProbe();
            log.warn("按 id 读运行历史失败 {}: {}", id, e.getMessage());
            return new Lookup(null, LookupStatus.UNAVAILABLE);
        }
    }

    /**
     * 同一 run_id 只保留最新一次尝试：重排复用 run_id，归档里会留下多条尝试记录。
     * SQL 已按 {@code started_ms DESC} 排序，所以先到的那条就是最新尝试。
     */
    private static List<BatchRun> latestAttempts(List<BatchRun> runs) {
        Map<String, BatchRun> byId = new LinkedHashMap<>();
        for (BatchRun run : runs) {
            if (run.id() != null) {
                byId.putIfAbsent(run.id(), run);
            }
        }
        return List.copyOf(byId.values());
    }

    private List<BatchRun> select(String sql, Object... params) {
        // 时间的权威列就是 epoch 毫秒：BatchApp 直接写入，InitJob 为老表回填。
        // 不再对 timestamp 做时区换算——绝对时刻编进 schema，而不是靠连接属性/约定。
        QueryResult result = queryService.executeQuiet(sql, null, params);
        List<BatchRun> runs = new ArrayList<>(result.rows().size());
        for (List<String> row : result.rows()) {
            runs.add(toRun(row));
        }
        return runs;
    }

    /** 表在不在：问 Trino 自己的系统表，不额外维护一份表清单 */
    private boolean present() {
        long now = System.nanoTime();
        long probedAt = probedAtNanos;
        if (probedAt != 0 && now - probedAt < PROBE_TTL_NANOS) {
            return present;
        }
        String sql = String.format(TABLE_EXISTS, catalog());
        QueryResult result = queryService.executeQuiet(sql, null, LakeTables.OPS_SCHEMA, LakeTables.BATCH_RUNS);
        boolean found = !result.rows().isEmpty() && !"0".equals(result.rows().getFirst().getFirst());
        present = found;
        probedAtNanos = now;
        return found;
    }

    private void invalidateProbe() {
        // 表可能被删了、Trino 可能刚重启：下次调用重新探测
        probedAtNanos = 0;
    }

    private String table() {
        return catalog() + "." + LakeTables.OPS_SCHEMA + "." + LakeTables.BATCH_RUNS;
    }

    private String catalog() {
        String catalog = platformConfig.catalogName();
        if (catalog == null || !IDENTIFIER.matcher(catalog).matches()) {
            throw new IllegalStateException("非法 catalog 名: " + catalog);
        }
        return catalog;
    }

    private static BatchRun toRun(List<String> row) {
        Integer exitCode = toInt(text(row, 4));
        Instant startedAt = toInstantMillis(text(row, 5));
        // 归档新列可能为空（老数据）：failure_class 缺失时按退出码重新分级，
        // 否则对账会把状态库里已经分好的 RETRYABLE/BLOCKING 覆盖成 NULL。
        FailureClass failureClass = toFailureClass(text(row, 12));
        if (failureClass == null) {
            failureClass = FailureClass.fromExitCode(exitCode);
        }
        return new BatchRun(
                text(row, 0),
                text(row, 1),
                text(row, 2),
                BatchRunStatus.from(text(row, 3)),
                exitCode,
                startedAt,
                toInstantMillis(text(row, 6)),
                toLong(text(row, 7)),
                text(row, 8),
                text(row, 9),
                startedAt,
                toLocalDate(text(row, 10)),
                toRunKind(text(row, 11)),
                failureClass,
                // 老归档没有这一列（V7 之前）：null 表示“不知道第几次”，页面按「—」展示
                toInt(text(row, 13)));
    }

    private static String text(List<String> row, int index) {
        return index < row.size() ? row.get(index) : null;
    }

    /** 入参是权威列 started_ms / finished_ms 的 epoch 毫秒，绝对时刻，不受任何时区设置影响 */
    private static Instant toInstantMillis(String text) {
        Long millis = toLong(text);
        return millis == null ? null : Instant.ofEpochMilli(millis);
    }

    private static Integer toInt(String text) {
        try {
            return text == null || text.isBlank() ? null : Integer.valueOf(text.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Long toLong(String text) {
        try {
            return text == null || text.isBlank() ? null : Long.valueOf(text.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static LocalDate toLocalDate(String text) {
        try {
            return text == null || text.isBlank() ? null : LocalDate.parse(text.trim());
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static RunKind toRunKind(String text) {
        try {
            return text == null || text.isBlank() ? null : RunKind.from(text);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static FailureClass toFailureClass(String text) {
        try {
            return text == null || text.isBlank() ? null : FailureClass.valueOf(text.trim());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
