package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchIdentity;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** 取消入口的状态语义：排队中可直接取消，本地跨实例取消必须明确拒绝 */
class JobDispatcherTest {

    @Test
    void 排队中取消直接落ABORTED() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        JobDispatcher dispatcher = newDispatcher(store, liveRuns, Map.of());
        BatchRun queued = new BatchRun("queued-1", LakeJobs.INIT, "--job init", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队");
        store.insert(queued, "svc-a");

        BatchRun canceled = dispatcher.cancel("queued-1");

        assertEquals(BatchRunStatus.ABORTED, canceled.status());
        assertEquals(BatchRunStatus.ABORTED, store.find("queued-1").orElseThrow().status());
    }

    @Test
    void 本地执行器跨实例取消返回409且不改状态() {
        BatchJobServiceTest.InMemoryRunStateStore store = new BatchJobServiceTest.InMemoryRunStateStore();
        RunningRunRegistry liveRuns = new RunningRunRegistry();
        JobExecutor remote = new JobExecutor() {
            @Override
            public String start(
                    BatchRun run,
                    JobOutcomeListener listener) {
                throw new UnsupportedOperationException("测试替身不启动作业");
            }

            @Override
            public boolean cancel(
                    BatchRun run,
                    String handle,
                    JobOutcomeListener listener) {
                return false;
            }
        };
        JobDispatcher dispatcher = newDispatcher(store, liveRuns, Map.of("local", remote));
        BatchRun running = new BatchRun("running-1", LakeJobs.INIT, "--job init", BatchRunStatus.RUNNING, null,
                Instant.now(), null, null, "pid:123", "执行中");
        store.insert(running, "svc-b");

        ResponseStatusException thrown = assertThrows(ResponseStatusException.class,
                () -> dispatcher.cancel("running-1"));

        assertEquals(HttpStatus.CONFLICT, thrown.getStatusCode());
        assertEquals(BatchRunStatus.RUNNING, store.find("running-1").orElseThrow().status(),
                "拒绝取消时不能写「已中止」的假状态");
    }

    private static JobDispatcher newDispatcher(
            BatchJobServiceTest.InMemoryRunStateStore store,
            RunningRunRegistry liveRuns,
            Map<String, JobExecutor> executors) {
        JobCompletionService completion = new JobCompletionService(store, liveRuns, null, null, null) {
            @Override
            public void completed(
                    BatchRun run,
                    BatchRunStatus status,
                    Integer exitCode,
                    long elapsedMs,
                    String message) {
                store.finish(run.finished(status, exitCode, message, elapsedMs));
            }
        };
        return new JobDispatcher(store, executors, completion, new BatchIdentity(), liveRuns, null,
                new LakeProperties(), Schedulers.immediate());
    }
}
