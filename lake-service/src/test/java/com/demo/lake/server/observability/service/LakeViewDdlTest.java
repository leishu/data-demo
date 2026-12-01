package com.demo.lake.server.observability.service;

import com.demo.lake.common.catalog.LakeViews;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LakeViewDdlTest {

    @Test
    void 视图全建成后后台线程立即退出() throws Exception {
        PlatformConfig platformConfig = platformConfig();
        JdbcTemplate jdbc = new JdbcTemplate() {
            @Override
            public void execute(String sql) {
                // 全部成功
            }
        };
        LakeViewDdl ddl = new LakeViewDdl(jdbc, platformConfig, fastRetry());
        ddl.start();
        awaitStopped(ddl);
        assertFalse(ddl.isRetrying(), "视图都建好后不该继续占线程/连接");
        ddl.stop();
    }

    @Test
    void 启动调用不等Trino建视图() throws Exception {
        PlatformConfig platformConfig = platformConfig();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        JdbcTemplate jdbc = new JdbcTemplate() {
            @Override
            public void execute(String sql) {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        LakeViewDdl ddl = new LakeViewDdl(jdbc, platformConfig, fastRetry());
        AtomicBoolean returned = new AtomicBoolean();
        Thread starter = Thread.ofVirtual().name("test-start").start(() -> {
            ddl.start();
            returned.set(true);
        });
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS), "后台线程应开始建视图");
            assertTrue(returned.get(), "start() 不能等 DDL 执行完才返回");
            assertTrue(ddl.isRetrying());
        } finally {
            release.countDown();
            ddl.stop();
            starter.interrupt();
        }
    }

    @Test
    void Trino晚就绪时后台退避补建全部视图() throws Exception {
        PlatformConfig platformConfig = platformConfig();
        int viewCount = LakeViews.all(platformConfig).size();
        assertTrue(viewCount > 0);

        CountDownLatch created = new CountDownLatch(viewCount);
        AtomicInteger failuresLeft = new AtomicInteger(viewCount);
        AtomicInteger successes = new AtomicInteger();
        JdbcTemplate jdbc = new JdbcTemplate() {
            @Override
            public void execute(String sql) {
                if (failuresLeft.getAndDecrement() > 0) {
                    throw new DataAccessResourceFailureException("trino 未就绪");
                }
                successes.incrementAndGet();
                created.countDown();
            }
        };
        LakeViewDdl ddl = new LakeViewDdl(jdbc, platformConfig, fastRetry());
        try {
            ddl.start();
            assertTrue(created.await(5, TimeUnit.SECONDS), "Trino 就绪后应自动补建全部视图");
        } finally {
            ddl.stop();
        }
        assertFalse(ddl.isRetrying(), "视图补齐后后台线程应退出");
        assertEquals(viewCount, successes.get());
    }

    @Test
    void 一直失败也持续重试且停机能中断() throws Exception {
        PlatformConfig platformConfig = platformConfig();
        int viewCount = LakeViews.all(platformConfig).size();
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch retried = new CountDownLatch(1);
        JdbcTemplate jdbc = new JdbcTemplate() {
            @Override
            public void execute(String sql) {
                if (attempts.incrementAndGet() > viewCount) {
                    retried.countDown();
                }
                throw new DataAccessResourceFailureException("基础表还没建");
            }
        };
        LakeViewDdl ddl = new LakeViewDdl(jdbc, platformConfig, fastRetry());
        ddl.start();
        assertTrue(retried.await(5, TimeUnit.SECONDS), "失败后应继续重试，而不是只试一次");
        assertTrue(attempts.get() > viewCount);

        ddl.stop();
        assertFalse(ddl.isRetrying(), "停机后补建线程必须退出");
        int attemptsAtStop = attempts.get();
        ddl.stop();
        assertEquals(attemptsAtStop, attempts.get(), "停机后不应再连 Trino");
    }

    private static void awaitStopped(LakeViewDdl ddl) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (ddl.isRetrying() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }

    private static LakeProperties fastRetry() {
        LakeProperties properties = new LakeProperties();
        properties.getViews().setRetryInitialDelayMs(10);
        properties.getViews().setRetryMaxDelayMs(20);
        return properties;
    }

    private static PlatformConfig platformConfig() {
        System.setProperty("platform.catalog.type", "hadoop");
        System.setProperty("platform.database", "lake_views_test");
        return PlatformConfig.load();
    }
}
