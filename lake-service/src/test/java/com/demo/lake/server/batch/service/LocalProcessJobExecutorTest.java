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
