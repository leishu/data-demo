package com.demo.lake.server.query.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 配额压测（可选工具，不在 Maven 源码树里，由 bin/load-test.sh 临时编译运行）。
 *
 * <p>放在与 {@link QueryQuotaService} 相同的包下，是为了直接调用包内可见的 acquire/release，
 * 不经过 HTTP/Trino，专门测「分片原子计数 + 桶化限流 + 状态库连接池」的吞吐与尾延迟。</p>
 *
 * <p>参数：threads ops maxConcurrent poolSize；连接信息走环境变量
 * {@code LAKE_LOAD_TEST_DB_URL / USER / PASSWORD}。默认会 TRUNCATE 配额两张表，
 * 设 {@code LAKE_LOAD_TEST_SKIP_TRUNCATE=1} 可跳过（例如状态库还有人在查询时）。</p>
 */
public final class QuotaLoadBench {

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("用法: QuotaLoadBench <threads> <ops-per-thread> <max-concurrent> <pool-size>");
            System.exit(2);
        }
        int threads = Integer.parseInt(args[0]);
        int opsPerThread = Integer.parseInt(args[1]);
        int maxConcurrent = Integer.parseInt(args[2]);
        int poolSize = Integer.parseInt(args[3]);
        String url = env("LAKE_LOAD_TEST_DB_URL", "jdbc:postgresql://127.0.0.1:5432/metastore");
        String user = env("LAKE_LOAD_TEST_DB_USER", "hive");
        String password = env("LAKE_LOAD_TEST_DB_PASSWORD", "hive");
        boolean truncate = !"1".equals(System.getenv("LAKE_LOAD_TEST_SKIP_TRUNCATE"));

        HikariConfig hikari = new HikariConfig();
        hikari.setPoolName("quota-load-bench");
        hikari.setJdbcUrl(url);
        hikari.setUsername(user);
        hikari.setPassword(password);
        hikari.setDriverClassName("org.postgresql.Driver");
        hikari.setMaximumPoolSize(poolSize);
        HikariDataSource ds = new HikariDataSource(hikari);

        LakeProperties properties = new LakeProperties();
        properties.getQuery().setMaxConcurrentQueries(maxConcurrent);
        properties.getQuery().setMaxQueriesPerMinute(Integer.MAX_VALUE);
        properties.getQuery().setAcquireTimeoutMs(5_000);
        properties.getQuery().setTimeoutSeconds(60);
        properties.getQuery().setQuotaFallbackPollMs(200);

        Scheduler blocking = Schedulers.fromExecutorService(
                Executors.newVirtualThreadPerTaskExecutor(), "quota-load-blocking");
        JdbcTemplate jdbc = new JdbcTemplate(ds);
        QueryQuotaService quotas = new QueryQuotaService(properties, blocking,
                new LakeMetrics(new SimpleMeterRegistry()), jdbc,
                new TransactionTemplate(new DataSourceTransactionManager(ds)));
        quotas.init();
        String product = jdbc.execute((ConnectionCallback<String>) conn ->
                conn.getMetaData().getDatabaseProductName());
        System.out.printf("[quota] db=%s pool=%d threads=%d ops=%d maxConcurrent=%d%n",
                product, poolSize, threads, opsPerThread, maxConcurrent);

        run(quotas, jdbc, truncate, threads, Math.max(20, opsPerThread / 5), false);
        Result result = run(quotas, jdbc, truncate, threads, opsPerThread, true);
        System.out.printf("[quota] success=%d rejected=%d error=%d elapsed=%.2fs throughput=%.0f/s "
                        + "p50=%dms p95=%dms p99=%dms max=%dms%n",
                result.success(), result.rejected(), result.error(), result.elapsedSeconds(),
                result.success() / result.elapsedSeconds(), result.p50(), result.p95(),
                result.p99(), result.max());
        quotas.destroy();
        blocking.dispose();
        ds.close();
    }

    private static Result run(QueryQuotaService quotas, JdbcTemplate jdbc, boolean truncate,
                              int threads, int ops, boolean collect) throws Exception {
        if (truncate) {
            jdbc.execute("TRUNCATE lake_batch.query_events, lake_batch.query_leases");
        }
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
        AtomicLong success = new AtomicLong();
        AtomicLong rejected = new AtomicLong();
        AtomicLong error = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        for (int threadIndex = 0; threadIndex < threads; threadIndex++) {
            final String client = "load-" + threadIndex;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < ops; i++) {
                        long begin = System.nanoTime();
                        try (QueryQuotaService.Permit permit = quotas.acquire(client).block()) {
                            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
                            if (collect) {
                                latencies.add(elapsedMs);
                            }
                            success.incrementAndGet();
                        } catch (QueryQuotaExceededException e) {
                            rejected.incrementAndGet();
                        } catch (RuntimeException e) {
                            error.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        long begin = System.nanoTime();
        start.countDown();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.MINUTES);
        double elapsed = (System.nanoTime() - begin) / 1_000_000_000.0;
        if (!collect) {
            return new Result(0, 0, 0, elapsed, 0, 0, 0, 0);
        }
        List<Long> sorted = new ArrayList<>(latencies);
        Collections.sort(sorted);
        return new Result(success.get(), rejected.get(), error.get(), elapsed,
                percentile(sorted, 0.50), percentile(sorted, 0.95),
                percentile(sorted, 0.99), sorted.isEmpty() ? 0 : sorted.getLast());
    }

    private static long percentile(List<Long> sorted, double fraction) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int index = (int) Math.min(sorted.size() - 1, Math.ceil(sorted.size() * fraction) - 1);
        return sorted.get(index);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private record Result(long success, long rejected, long error, double elapsedSeconds,
                          long p50, long p95, long p99, long max) {
    }
}
