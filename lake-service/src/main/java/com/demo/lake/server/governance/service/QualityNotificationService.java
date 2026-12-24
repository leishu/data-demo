package com.demo.lake.server.governance.service;

import com.demo.lake.server.governance.model.DqResultView;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.pipeline.service.PipelineAlertNotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 质量检查失败的责任人通知（P1）。
 *
 * <p>触发点：{@code quality} 或 {@code all} 作业以 FAILED 结束时由 {@code JobCompletionService} 调用
 * （{@code all} 只有在该 run_id 下确实写了失败结果行时才发通知）。
 * 读该次运行写入 {@code ops.dq_results} 的失败行，按 {@link QualityOwnerService}
 * （检查项表名 → {@code GovernanceCatalog} 责任人）逐项路由，走与管道告警同一个 webhook 出口；
 * 未配置 webhook 时只记日志（status=LOGGED）。每次通知都写审计事件
 * {@code dq.failed.notified}（含 check / owner / observed / threshold / run_id / outcome）。</p>
 *
 * <p>通知失败不影响运行终态与审计已写入的失败事实：只记审计 outcome=FAILED 并打日志。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class QualityNotificationService {

    private static final Duration LOAD_TIMEOUT = Duration.ofSeconds(5);

    private final DqResultService dqResultService;
    private final QualityOwnerService ownerService;
    private final PipelineAlertNotificationService notificationService;
    private final AuditService auditService;

    /** 对一次失败的 quality 运行逐项通知；返回汇总，便于日志与单测断言。 */
    public Outcome notifyFailedRun(String runId) {
        List<DqResultView> failed;
        try {
            failed = dqResultService.failedOfRun(runId).block(LOAD_TIMEOUT);
        } catch (RuntimeException e) {
            log.warn("质量失败通知读取 ops.dq_results 失败 run_id={}: {}", runId, e.getMessage());
            return new Outcome(0, 0, 0, 0);
        }
        if (failed == null || failed.isEmpty()) {
            return new Outcome(0, 0, 0, 0);
        }
        int sent = 0;
        int logged = 0;
        int failedCount = 0;
        for (DqResultView row : failed) {
            String owner = ownerService.ownerOf(row.check());
            String message = "质量检查失败：" + row.check()
                    + " observed=" + row.observed() + " > threshold=" + row.threshold();
            PipelineAlertNotificationService.NotifyOutcome notifyOutcome = notificationService
                    .notifyQualityFailure(row.check(), owner, message, row.detail(), runId);
            switch (notifyOutcome.status()) {
                case "SENT" -> sent++;
                case "LOGGED" -> logged++;
                default -> failedCount++;
            }
            Map<String, Object> fields = new LinkedHashMap<>();
            fields.put("check", row.check());
            fields.put("severity", row.severity());
            fields.put("owner", owner);
            fields.put("observed", String.valueOf(row.observed()));
            fields.put("threshold", String.valueOf(row.threshold()));
            fields.put("run_id", runId);
            fields.put("notify_status", notifyOutcome.status());
            if (notifyOutcome.error() != null) {
                fields.put("notify_error", notifyOutcome.error());
            }
            auditService.record("dq.failed.notified", "quality-notifier", fields, AuditContext.system());
        }
        log.info("质量失败通知完成 run_id={} 共 {} 项（SENT {} / LOGGED {} / FAILED {}）",
                runId, failed.size(), sent, logged, failedCount);
        return new Outcome(failed.size(), sent, logged, failedCount);
    }

    /** 通知汇总：总数 + 各结果计数。 */
    public record Outcome(
            int total,
            int sent,
            int logged,
            int failed) {
    }
}
