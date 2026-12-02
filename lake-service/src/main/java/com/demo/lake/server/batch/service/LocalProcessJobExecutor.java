package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.config.LakeProperties;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 本地执行器：用子进程跑 command-template（开发/演示默认）。
 *
 * <p>和以前的区别是它不再由提交线程直接等：Dispatcher 认领后才 start，
 * start 立即返回，等待/超时/回调都在虚拟线程里做，事件循环和调度循环都不被阻塞。</p>
 */
@Component("local")
@Slf4j
@RequiredArgsConstructor
public class LocalProcessJobExecutor implements JobExecutor {

    private final LakeProperties properties;
    private final LogStore logStore;
    private final Map<String, ActiveJob> active = new ConcurrentHashMap<>();

    /**
     * 一次本地执行所需的全部上下文。completed 是一次性闸门：
     * 停机回调和等待线程可能同时看到进程退出，终态只能写一次（否则指标/审计会重复记）。
     */
    private record ActiveJob(Process process, BatchRun run, JobOutcomeListener listener,
                             long startedMs, AtomicBoolean completed) {
        void complete(
                BatchRunStatus status,
                Integer exitCode,
                String message) {
            if (completed.compareAndSet(false, true)) {
                listener.completed(run, status, exitCode, System.currentTimeMillis() - startedMs, message);
            }
        }
    }

    @Override
    public String start(BatchRun run, JobOutcomeListener listener) {
        long start = System.currentTimeMillis();
        Process process;
        try {
            ProcessBuilder pb = new ProcessBuilder(BatchJobService.tokenize(run.command()))
                    .directory(new File(properties.getBatch().getWorkDir()).getAbsoluteFile())
                    .redirectErrorStream(true);
            if (run.logFile() != null && !run.logFile().isBlank()) {
                pb.redirectOutput(ProcessBuilder.Redirect.to(new File(run.logFile())));
            } else {
                pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
            }
            pb.environment().put(BatchJobService.ENV_RUN_ID, run.id());
            if (run.logFile() != null) {
                pb.environment().put(BatchJobService.ENV_RUN_LOG, run.logFile());
            }
            process = pb.start();
        } catch (Exception e) {
            log.error("批作业 {} 启动失败", run.id(), e);
            listener.completed(run, BatchRunStatus.FAILED, null, System.currentTimeMillis() - start,
                    "启动失败: " + e.getMessage());
            return "failed";
        }

        ActiveJob job = new ActiveJob(process, run, listener, start, new AtomicBoolean());
        active.put(run.id(), job);
        Thread.ofVirtual().name("job-" + run.id()).start(() -> {
            LogTailCursor cursor = new LogTailCursor();
            Path logFile = run.logFile() == null || run.logFile().isBlank()
                    ? null : Path.of(run.logFile());
            int timeout = properties.getBatch().getTimeoutSeconds();
            boolean interrupted = false;
            try {
                for (;;) {
                    // 边等边搬运日志：500ms 一次，SSE 和 tail 从状态库读，不再依赖本机磁盘
                    boolean finished = process.waitFor(500, TimeUnit.MILLISECONDS);
                    flush(logFile, cursor, run.id());
                    long elapsed = System.currentTimeMillis() - start;
                    if (finished) {
                        int exit = process.exitValue();
                        job.complete(exit == 0 ? BatchRunStatus.SUCCEEDED : BatchRunStatus.FAILED, exit,
                                exit == 0 ? "完成" : "退出码 " + exit + "，看日志尾部");
                        break;
                    }
                    if (elapsed >= timeout * 1000L) {
                        process.destroyForcibly();
                        job.complete(BatchRunStatus.TIMEOUT, null, "超过 " + timeout + "s 未结束，已强制结束");
                        break;
                    }
                }
            } catch (InterruptedException e) {
                interrupted = true;
                job.complete(BatchRunStatus.FAILED, null, "被中断");
            } finally {
                // 进程退出后可能还有几行没捞到，最后补一次；补日志也要在恢复中断标志之前做
                flush(logFile, cursor, run.id());
                active.remove(run.id());
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        return "pid:" + process.pid();
    }

    /** 每拍最多搬运的 64KB 块数：突发日志分几拍追完，但不能让等待线程卡在搬日志上 */
    private static final int MAX_CHUNKS_PER_FLUSH = 64;

    private void flush(
            Path logFile,
            LogTailCursor cursor,
            String runId) {
        if (logFile == null) {
            return;
        }
        try {
            // poll(...MAX_VALUE) 会把一个 64KB 块里的行全吐出来且不做 backlog 裁剪；
            // 连续读到空为止，Spark 启动 / shuffle 阶段的突发日志不会在搬运环节丢行。
            for (int chunk = 0; chunk < MAX_CHUNKS_PER_FLUSH; chunk++) {
                List<String> lines = cursor.poll(logFile, Integer.MAX_VALUE);
                if (lines.isEmpty()) {
                    return;
                }
                logStore.append(runId, lines);
            }
            log.debug("作业 run={} 本拍日志搬运达到 {} 块上限，下拍继续", runId, MAX_CHUNKS_PER_FLUSH);
        } catch (IOException e) {
            log.debug("读取作业日志失败 run={}: {}", runId, e.getMessage());
        }
    }

    @Override
    public void cancel(String handle) {
        if (handle == null || !handle.startsWith("pid:")) {
            return;
        }
        try {
            long pid = Long.parseLong(handle.substring(4));
            active.values().stream().map(ActiveJob::process)
                    .filter(p -> p.pid() == pid).forEach(Process::destroyForcibly);
        } catch (NumberFormatException e) {
            log.warn("非法本地进程句柄: {}", handle);
        }
    }

    @PreDestroy
    void shutdown() {
        active.forEach((runId, job) -> {
            log.warn("服务关闭，中止作业 run={} pid={}", runId, job.process().pid());
            try {
                // 先把终态写进去，再杀进程：等待线程随后看到的退出码不会再覆盖成 FAILED。
                job.complete(BatchRunStatus.ABORTED, null, "服务停机，作业被强制中止");
            } catch (RuntimeException e) {
                log.error("记录作业中止状态失败 run={}", runId, e);
            }
            job.process().destroyForcibly();
        });
    }
}
