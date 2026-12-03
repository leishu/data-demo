package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 本地执行器搬运子进程日志：短时突发也不能在 500ms 节拍里丢行 */
class LocalProcessJobExecutorTest {

    @Test
    void 突发五千行日志全部搬进共享日志() throws Exception {
        Path script = Files.createTempFile("lake-burst", ".sh");
        Files.writeString(script, "i=1\nwhile [ $i -le 5000 ]; do echo line-$i; i=$((i+1)); done\n");
        assertTrue(script.toFile().setExecutable(true));

        Path logFile = Files.createTempFile("lake-burst", ".log");
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        LocalProcessJobExecutor executor = new LocalProcessJobExecutor(new LakeProperties(), logStore);
        BatchRun run = new BatchRun("burst-run", "show", "/bin/sh " + script, BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, logFile.toString(), "执行中");

        CountDownLatch done = new CountDownLatch(1);
        executor.start(run, (ignoredRun, status, exitCode, elapsedMs, message) -> done.countDown());
        assertTrue(done.await(15, TimeUnit.SECONDS), "突发日志不能把作业等待线程卡死");

        List<LogStore.LogLine> all = logStore.tail("burst-run", 10_000);
        assertEquals(5_000, all.size(), "5000 行突发日志必须全部搬进共享日志");
        assertEquals("line-1", all.getFirst().text());
        assertEquals("line-5000", all.getLast().text());
    }

    @Test
    void 退出后循环读空超过4MB的积压日志() throws Exception {
        Path script = Files.createTempFile("lake-huge", ".sh");
        Files.writeString(script, "awk 'BEGIN { for (i=1; i<=80000; i++) "
                + "printf \"line-%06d abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz\\n\", i }'\n");
        assertTrue(script.toFile().setExecutable(true));
        Path logFile = Files.createTempFile("lake-huge", ".log");
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        LocalProcessJobExecutor executor = new LocalProcessJobExecutor(new LakeProperties(), logStore);
        BatchRun run = new BatchRun("huge-run", "show", "/bin/sh " + script, BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, logFile.toString(), "执行中");

        CountDownLatch done = new CountDownLatch(1);
        executor.start(run, (ignoredRun, status, exitCode, elapsedMs, message) -> done.countDown());
        assertTrue(done.await(30, TimeUnit.SECONDS), "80k 行日志不能在退出时丢掉");

        List<LogStore.LogLine> all = logStore.tail("huge-run", 100_000);
        assertEquals(80_000, all.size(), "超过 4MB 的积压也必须在最后一次 flush 里读完");
        assertTrue(all.getFirst().text().startsWith("line-000001 "));
        assertTrue(all.getLast().text().startsWith("line-080000 "));
    }

    @Test
    void 用户取消先落ABORTED再杀进程且只回调一次() throws Exception {
        Path script = Files.createTempFile("lake-cancel", ".sh");
        Files.writeString(script, "sleep 30\n");
        Path logFile = Files.createTempFile("lake-cancel", ".log");
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        LocalProcessJobExecutor executor = new LocalProcessJobExecutor(new LakeProperties(), logStore);
        BatchRun run = new BatchRun("cancel-run", "show", "/bin/sh " + script, BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, logFile.toString(), "执行中");

        AtomicInteger callbacks = new AtomicInteger();
        AtomicReference<BatchRunStatus> status = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        JobOutcomeListener listener = (ignoredRun, resultStatus, exitCode, elapsedMs, message) -> {
            callbacks.incrementAndGet();
            status.set(resultStatus);
            done.countDown();
        };
        executor.start(run, listener);
        Thread.sleep(200);

        executor.cancel(run, null, listener);
        assertTrue(done.await(5, TimeUnit.SECONDS), "取消应立即落终态");
        assertEquals(BatchRunStatus.ABORTED, status.get());
        Thread.sleep(300);
        assertEquals(1, callbacks.get(), "等待线程不能把取消覆盖成 FAILED");
    }

    @Test
    void 非本实例的本地作业取消返回false() {
        LocalProcessJobExecutor executor = new LocalProcessJobExecutor(new LakeProperties(),
                new BatchJobServiceTest.InMemoryLogStore());
        BatchRun run = new BatchRun("remote-run", "show", "/bin/sh -c 'sleep 30'", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, "pid:999999", "执行中");
        AtomicInteger callbacks = new AtomicInteger();

        boolean accepted = executor.cancel(run, "pid:999999",
                (ignoredRun, status, exitCode, elapsedMs, message) -> callbacks.incrementAndGet());

        assertFalse(accepted, "拿不到本实例进程时必须拒绝，不能写假状态");
        assertEquals(0, callbacks.get());
    }

    @Test
    void 停机先把运行中作业标为已中止再杀进程() throws Exception {
        Path script = Files.createTempFile("lake-shutdown", ".sh");
        Files.writeString(script, "sleep 30\n");
        Path logFile = Files.createTempFile("lake-shutdown", ".log");
        BatchJobServiceTest.InMemoryLogStore logStore = new BatchJobServiceTest.InMemoryLogStore();
        LocalProcessJobExecutor executor = new LocalProcessJobExecutor(new LakeProperties(), logStore);
        BatchRun run = new BatchRun("shutdown-run", "show", "/bin/sh " + script, BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, logFile.toString(), "执行中");

        AtomicInteger callbacks = new AtomicInteger();
        AtomicReference<BatchRunStatus> status = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        executor.start(run, (ignoredRun, resultStatus, exitCode, elapsedMs, message) -> {
            callbacks.incrementAndGet();
            status.set(resultStatus);
            done.countDown();
        });
        Thread.sleep(300);

        executor.shutdown();
        assertTrue(done.await(5, TimeUnit.SECONDS), "停机应立即落终态，不等作业自己退出");
        assertEquals(BatchRunStatus.ABORTED, status.get());
        Thread.sleep(700); // 进程被杀后等待线程也会醒来：终态回调不能重复
        assertEquals(1, callbacks.get(), "停机回调与等待线程回调只能生效一次");
    }
}
