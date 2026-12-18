package com.demo.lake.server.batch.service;

import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchEvent;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import reactor.core.Disposable;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** SSE 首帧共享日志为空时，后续出现的日志必须能被推给客户端（跨实例场景） */
class BatchWatcherTest {

    @Test
    void 首帧无共享日志后续出现时切换过去() throws Exception {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        // 前两次 tail 都当空：一次是建立流时的首帧，一次是第一次轮询；之后才「出现」日志
        AtomicInteger tails = new AtomicInteger();
        BatchJobServiceTest.InMemoryLogStore lateStore = new BatchJobServiceTest.InMemoryLogStore() {
            @Override
            public List<LogLine> tail(String runId, int limit) {
                return tails.incrementAndGet() <= 2 ? List.of() : super.tail(runId, limit);
            }
        };
        lateStore.append("watch-1", List.of("late-line"));

        BatchRun run = new BatchRun("watch-1", "init", "--job init", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, null, "执行中"); // logFile=null：模拟请求落到非执行实例
        store.insert(run, "svc-a");

        BatchJobService jobs = new BatchJobService(properties, null, store, lateStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, lateStore, Schedulers.boundedElastic());

        List<BatchEvent> events = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch gotLog = new CountDownLatch(1);
        Disposable subscription = watcher.watch("watch-1", 40).subscribe(event -> {
            events.add(event);
            if (event instanceof BatchEvent.Log) {
                gotLog.countDown();
            }
        });
        try {
            assertTrue(gotLog.await(5, TimeUnit.SECONDS), "5s 内没有推来日志事件");
            assertTrue(events.stream().anyMatch(event -> event instanceof BatchEvent.Log log
                    && log.lines().contains("late-line")), "应该切换到共享日志并推出晚到的行");
        } finally {
            subscription.dispose();
        }
    }

    @Test
    void 同一作业多个订阅共用一条轮询源() throws Exception {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        logStore.append("watch-shared", List.of("shared-line"));
        BatchRun run = new BatchRun("watch-shared", "init", "--job init", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, null, "执行中");
        store.insert(run, "svc-a");

        // 卡住 get()：共享源只会被订阅一次；若每条订阅独立轮询则会有两次 get 同时进来
        AtomicInteger gets = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        BatchJobService jobs = new BatchJobService(properties, null, store, logStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic()) {
            @Override
            public BatchRun get(String id) {
                gets.incrementAndGet();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.get(id);
            }
        };
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        Disposable first = watcher.watch("watch-shared", 40).subscribe();
        Disposable second = watcher.watch("watch-shared", 40).subscribe();
        try {
            Thread.sleep(200);
            assertEquals(1, gets.get(), "同一 runId 的两个订阅应共用源流，只查一次库");
        } finally {
            release.countDown();
            first.dispose();
            second.dispose();
        }
    }

    @Test
    void 后加入的订阅者立即收到最新状态() throws Exception {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        logStore.append("watch-late", List.of("line-1"));
        BatchRun run = new BatchRun("watch-late", "init", "--job init", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, null, "执行中");
        store.insert(run, "svc-a");

        BatchJobService jobs = new BatchJobService(properties, null, store, logStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        CountDownLatch firstStatus = new CountDownLatch(1);
        Disposable first = watcher.watch("watch-late", 40).subscribe(event -> {
            if (event instanceof BatchEvent.Status) {
                firstStatus.countDown();
            }
        });
        Disposable late = null;
        try {
            assertTrue(firstStatus.await(5, TimeUnit.SECONDS), "首订阅者应收到初始状态");
            // 共享源已经发过 Status：第二个订阅（模拟后开的标签页）必须靠缓存补首帧，
            // 否则要等下一次状态变化或 10s 心跳才会收到东西
            CountDownLatch lateStatus = new CountDownLatch(1);
            late = watcher.watch("watch-late", 40).subscribe(event -> {
                if (event instanceof BatchEvent.Status) {
                    lateStatus.countDown();
                }
            });
            assertTrue(lateStatus.await(2, TimeUnit.SECONDS), "后加入的订阅者应立刻收到缓存的最新状态");
        } finally {
            first.dispose();
            if (late != null) {
                late.dispose();
            }
        }
    }

    @Test
    void 只组装不订阅不会泄漏共享源缓存条目() throws Exception {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        BatchJobService jobs = new BatchJobService(properties, null, store, logStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        watcher.watch("watch-lazy", 40);

        java.lang.reflect.Field shared = BatchWatcher.class.getDeclaredField("shared");
        shared.setAccessible(true);
        assertTrue(((java.util.Map<?, ?>) shared.get(watcher)).isEmpty(),
                "watch() 组装阶段不能预先创建 shared 条目，否则未订阅时 doFinally 永不触发");
    }

    @Test
    void 终态前循环读空超过两批的日志() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        // 首帧只回放一行，剩下的 899 行要靠终态前循环抽干（每批 200）
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore() {
            @Override
            public List<LogLine> tail(String runId, int limit) {
                List<LogLine> all = super.tail(runId, Integer.MAX_VALUE);
                return all.isEmpty() ? List.of() : List.of(all.getFirst());
            }
        };
        List<String> expected = IntStream.range(0, 900).mapToObj(index -> "line-" + index).toList();
        logStore.append("watch-drain", expected);
        BatchRun run = new BatchRun("watch-drain", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                Instant.now(), Instant.now(), 100L, null, "完成");
        store.insert(run, "svc-a");

        BatchJobService jobs = new BatchJobService(new LakeProperties(), null, store, logStore,
                new BatchIdentity(), new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        List<BatchEvent> events = watcher.watch("watch-drain", 40)
                .collectList().block(Duration.ofSeconds(5));
        List<String> received = events.stream()
                .filter(event -> event instanceof BatchEvent.Log)
                .flatMap(event -> ((BatchEvent.Log) event).lines().stream())
                .toList();
        assertEquals(expected, received, "终态前必须循环读空，不能只抽两批 200 行");
    }

    @Test
    void 运行不存在时以404错误结束流() {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        BatchJobService jobs = new BatchJobService(properties, null, store, logStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        ApiException error = assertThrows(ApiException.class,
                () -> watcher.watch("missing", 40).collectList().block(Duration.ofSeconds(5)));
        assertEquals(ErrorCode.BATCH_RUN_NOT_FOUND, error.code());
    }

    @Test
    void 终态运行时发出End并结束流() {
        LakeProperties properties = new LakeProperties();
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        logStore.append("watch-2", List.of("last-line"));
        BatchRun run = new BatchRun("watch-2", "init", "--job init", BatchRunStatus.SUCCEEDED, 0,
                Instant.now(), Instant.now(), 100L, null, "完成");
        store.insert(run, "svc-a");

        BatchJobService jobs = new BatchJobService(properties, null, store, logStore, new BatchIdentity(),
                new RunningRunRegistry(), null, null, null, null, Schedulers.boundedElastic());
        BatchWatcher watcher = new BatchWatcher(jobs, logStore, Schedulers.boundedElastic());

        List<BatchEvent> events = watcher.watch("watch-2", 40)
                .collectList().block(Duration.ofSeconds(5));

        assertNotNull(events, "终态流应在 5s 内结束");
        assertTrue(
                events.stream().anyMatch(e -> e instanceof BatchEvent.Status),
                "应发出状态事件");
        assertTrue(events.stream().anyMatch(e -> e instanceof BatchEvent.Log log
                && log.lines().contains("last-line")), "应发出日志事件");
        assertTrue(
                events.stream().anyMatch(e -> e instanceof BatchEvent.End),
                "应发出 End 并结束");
    }
}
