package com.demo.lake.server.batch.service;

import com.demo.lake.server.batch.store.RunningRunRegistry;
import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.governance.service.QualityNotificationService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.pipeline.service.PipelineCalendarService;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** 把执行器回调统一落成运行态终态，并让湖表历史缓存失效 */
@Component
@Slf4j
@RequiredArgsConstructor
public class JobCompletionService implements JobOutcomeListener {

    private final RunStateStore state;
    private final RunningRunRegistry liveRuns;
    private final BatchHistoryService history;
    private final AuditService auditService;
    private final LakeMetrics metrics;
    private final PipelineCalendarService pipelineCalendarService;
    /** 质量失败通知（P1）：单测不注入时跳过 */
    private QualityNotificationService qualityNotificationService;

    @Autowired(required = false)
    void setQualityNotificationService(QualityNotificationService qualityNotificationService) {
        this.qualityNotificationService = qualityNotificationService;
    }

    /** 生产装配 fail-fast：单测直接 new 时跳过，Spring 容器里通知组件必须存在。 */
    @PostConstruct
    void verifyCollaborators() {
        if (qualityNotificationService == null) {
            throw new IllegalStateException("QualityNotificationService 未注入");
        }
    }

    @Override
    public void untrack(BatchRun run) {
        liveRuns.remove(run.id());
    }

    @Override
    public void completed(
            BatchRun run,
            BatchRunStatus status,
            Integer exitCode,
            long elapsedMs,
            String message) {
        // 先摘心跳：终态写库失败时也要让对账接管，而不是留下永久 RUNNING
        liveRuns.remove(run.id());
        BatchRun done = run.finished(status, exitCode, message, elapsedMs);
        try {
            state.finish(done);
        } catch (RuntimeException e) {
            // 心跳对账兜底：终态写不进去也不能让作业一直挂在 RUNNING
            log.error("运行态终态写入失败 {}", run.id(), e);
        }
        history.invalidate();
        if (pipelineCalendarService != null) {
            pipelineCalendarService.invalidate();
        }
        metrics.batchCompleted(status, elapsedMs);
        auditService.record("batch.completed", "batch-service", java.util.Map.of(
                "run_id", run.id(), "job", run.job(), "status", status.name(),
                "duration_ms", String.valueOf(elapsedMs)));
        if (qualityNotificationService != null
                && (LakeJobs.QUALITY.equals(run.job()) || LakeJobs.ALL.equals(run.job()))
                && status == BatchRunStatus.FAILED) {
            // 通知在独立虚拟线程执行：Trino 查询 + 逐项 webhook 不拖慢作业终态回调；异常不改变终态
            Thread.ofVirtual().name("quality-notify-" + run.id()).start(() -> {
                try {
                    qualityNotificationService.notifyFailedRun(run.id());
                } catch (RuntimeException e) {
                    log.warn("质量失败通知异常 run_id={}: {}", run.id(), e.getMessage());
                }
            });
        }
        log.info("批作业 {} {} -> {}（{}）({}ms)", run.job(), run.id(), status, status.description(), elapsedMs);
    }
}
