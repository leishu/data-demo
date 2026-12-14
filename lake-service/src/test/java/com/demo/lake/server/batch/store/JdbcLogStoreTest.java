package com.demo.lake.server.batch.store;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** H2 验证共享日志表的追加、增量读取、尾部截断与过期清理 */
class JdbcLogStoreTest {

    private JdbcLogStore store;

    @BeforeEach
    void setUp() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:logs-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new JdbcLogStore(new JdbcTemplate(ds),
                new TransactionTemplate(new DataSourceTransactionManager(ds)));
        store.init();
    }

    @Test
    void 追加tail与增量读取() {
        store.append("r1", List.of("line-1", "line-2"));
        assertEquals(List.of("line-1", "line-2"), texts(store.tail("r1", 10)));
        assertEquals(List.of(), texts(store.since("r1", 2, 10)));

        store.append("r1", List.of("line-3"));
        assertEquals(List.of("line-3"), texts(store.since("r1", 2, 10)));
        assertEquals(List.of("line-2", "line-3"), texts(store.tail("r1", 2)));
    }

    @Test
    void 只保留最近两千行() {
        List<String> many = IntStream.range(0, 2010).mapToObj(i -> "L" + i).toList();
        store.append("r2", many);

        List<LogStore.LogLine> tail = store.tail("r2", 5000);
        assertEquals(2000, tail.size());
        assertEquals("L10", tail.getFirst().text());
        assertEquals("L2009", tail.get(tail.size() - 1).text());
    }

    @Test
    void 不同run并发追加各自序号连续() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<?> first = pool.submit(() -> {
                start.await();
                store.append(
                        "parallel-1",
                        IntStream.range(0, 100)
                                .mapToObj(index -> "a" + index)
                                .toList());
                return null;
            });
            Future<?> second = pool.submit(() -> {
                start.await();
                store.append(
                        "parallel-2",
                        IntStream.range(0, 100)
                                .mapToObj(index -> "b" + index)
                                .toList());
                return null;
            });
            start.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertEquals(100, store.tail("parallel-1", 1000).size());
        assertEquals(100, store.tail("parallel-2", 1000).size());
        assertEquals("a0", texts(store.tail("parallel-1", 1000)).getFirst());
        assertEquals("b0", texts(store.tail("parallel-2", 1000)).getFirst());
    }

    @Test
    void 按时间清理过期日志() {
        store.append("r3", List.of("old"));
        assertEquals(0, store.purge(Instant.now().minus(1, ChronoUnit.DAYS)));
        assertEquals(1, store.purge(Instant.now().plus(1, ChronoUnit.DAYS)));
        assertEquals(List.of(), store.tail("r3", 10));
    }

    /** 状态库不可用时读要返回空，否则 BatchWatcher / BatchJobService 的本地文件兜底永远走不到 */
    @Test
    void 状态库不可用读日志返回空列表() {
        JdbcDataSource bad = new JdbcDataSource();
        bad.setURL("jdbc:h2:mem:no-table-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        // 故意不 init：表不存在，查询会抛 DataAccessException
        JdbcLogStore broken = new JdbcLogStore(new JdbcTemplate(bad),
                new TransactionTemplate(new DataSourceTransactionManager(bad)));
        assertEquals(List.of(), broken.tail("r1", 10));
        assertEquals(List.of(), broken.since("r1", 0, 10));
    }

    private static List<String> texts(List<LogStore.LogLine> lines) {
        return lines.stream().map(LogStore.LogLine::text).toList();
    }
}
