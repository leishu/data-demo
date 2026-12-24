package com.demo.lake.server.governance.service;

import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqThresholdUpdateRequest;
import com.demo.lake.server.governance.model.DqThresholdView;
import com.demo.lake.server.governance.store.JdbcDqThresholdStore;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 质量检查阈值配置（P1）：注册表默认阈值 + 状态库覆盖值合并成生效口径。
 *
 * <p>修改阈值必须带理由，恢复默认的理由可选（缺省写「恢复默认阈值」）；两者都写高价值审计
 * 事件 {@code dq.threshold.update}（含 check / old / threshold / reason / reset），审计不会因异步队列满被丢弃。
 * 阈值下发到 {@code quality} 作业由 {@code BatchJobService} 拼到提交命令的
 * {@code --dq-thresholds name=value,...} 参数里，作业侧按参数渲染 SQL。</p>
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class DqThresholdService {

    private final JdbcDqThresholdStore store;
    private final QualityOwnerService ownerService;
    private final AuditService auditService;
    private final Scheduler blocking;

    /** 12 项检查的默认阈值 + 当前覆盖记录合并结果。 */
    public Mono<List<DqThresholdView>> thresholds() {
        return Mono.fromCallable(this::loadViews).subscribeOn(blocking);
    }

    /** 修改某项检查的阈值；写覆盖表并留审计。 */
    public Mono<DqThresholdView> update(
            String checkName,
            DqThresholdUpdateRequest request,
            String actor,
            AuditContext context) {
        // 锁必须在 fromCallable 内部拿：外面 synchronized 只包住 Mono 构造，订阅后才执行写库
        return Mono.fromCallable(() -> doUpdate(checkName, request, actor, context)).subscribeOn(blocking);
    }

    private synchronized DqThresholdView doUpdate(
            String checkName,
            DqThresholdUpdateRequest request,
            String actor,
            AuditContext context) {
        QualityCheck check = requireCheck(checkName);
        if (request == null || request.threshold() == null) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "阈值不能为空");
        }
        double threshold = request.threshold();
        if (Double.isNaN(threshold) || Double.isInfinite(threshold) || threshold < 0) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "阈值必须是非负有限数: " + threshold);
        }
        String reason = request.reason() == null ? "" : request.reason().trim();
        if (reason.isEmpty()) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "修改阈值必须填写理由（用于审计留痕）");
        }
        if (reason.length() > 500) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "理由过长（最多 500 字符）");
        }
        double oldThreshold = effectiveOf(checkName, check.threshold());
        long nowMs = System.currentTimeMillis();
        store.upsert(check.name(), threshold, reason, actor, nowMs);
        auditService.record("dq.threshold.update", actor, Map.of(
                "check", check.name(),
                "old_threshold", oldThreshold,
                "threshold", threshold,
                "reason", reason,
                "reset", "false",
                "outcome", "success"), context);
        log.info("质量阈值已更新 {}: {} -> {}（actor={}，reason={}）",
                check.name(), oldThreshold, threshold, actor, reason);
        // 直接用本次写入值构造返回值：不二次读库，避免读失败降级后返回旧阈值
        return viewOf(check, new JdbcDqThresholdStore.ThresholdOverride(
                check.name(), threshold, reason, actor, nowMs));
    }

    /** 删除覆盖、恢复注册表默认阈值；同样留审计。 */
    public Mono<DqThresholdView> reset(
            String checkName,
            String reason,
            String actor,
            AuditContext context) {
        return Mono.fromCallable(() -> doReset(checkName, reason, actor, context)).subscribeOn(blocking);
    }

    private synchronized DqThresholdView doReset(
            String checkName,
            String reason,
            String actor,
            AuditContext context) {
        QualityCheck check = requireCheck(checkName);
        String cleanReason = reason == null ? "" : reason.trim();
        if (cleanReason.length() > 500) {
            throw new ApiException(ErrorCode.CLIENT_BAD_REQUEST, "理由过长（最多 500 字符）");
        }
        double oldThreshold = effectiveOf(checkName, check.threshold());
        store.delete(check.name());
        auditService.record("dq.threshold.update", actor, Map.of(
                "check", check.name(),
                "old_threshold", oldThreshold,
                "threshold", check.threshold(),
                "reason", cleanReason.isEmpty() ? "恢复默认阈值" : cleanReason,
                "reset", "true",
                "outcome", "success"), context);
        log.info("质量阈值已恢复默认 {}: {} -> {}（actor={}）",
                check.name(), oldThreshold, check.threshold(), actor);
        return viewOf(check, null);
    }

    /**
     * 生效覆盖表（只含被改过的项），给 {@code quality} 作业拼接启动参数用。
     *
     * <p>状态库读失败时 {@link JdbcDqThresholdStore#findAll()} 已回落空表（注册表默认阈值），
     * 不阻断作业提交。</p>
     */
    public Map<String, Double> effectiveOverrides() {
        Map<String, Double> overrides = new HashMap<>();
        store.findAll().forEach((name, override) -> overrides.put(name, override.threshold()));
        return overrides;
    }

    private List<DqThresholdView> loadViews() {
        Map<String, JdbcDqThresholdStore.ThresholdOverride> overrides = store.findAll();
        List<DqThresholdView> views = new ArrayList<>();
        for (QualityCheck check : QualityChecks.ALL) {
            views.add(viewOf(check, overrides.get(check.name())));
        }
        return views;
    }

    private double effectiveOf(
            String checkName,
            double defaultThreshold) {
        JdbcDqThresholdStore.ThresholdOverride override = store.findAll().get(checkName);
        return override == null ? defaultThreshold : override.threshold();
    }

    private DqThresholdView viewOf(
            QualityCheck check,
            JdbcDqThresholdStore.ThresholdOverride override) {
        boolean overridden = override != null;
        return new DqThresholdView(
                check.name(),
                check.label(),
                check.severity().name(),
                check.scope().name(),
                check.table(),
                ownerService.ownerOf(check.name()),
                check.threshold(),
                overridden ? override.threshold() : check.threshold(),
                overridden,
                overridden ? override.reason() : null,
                overridden ? override.updatedBy() : null,
                overridden ? override.updatedMs() : null);
    }

    private static QualityCheck requireCheck(String checkName) {
        QualityCheck check = checkName == null ? null : QualityChecks.get(checkName);
        if (check == null) {
            throw new ApiException(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN, "未知质量检查项: " + checkName);
        }
        return check;
    }
}
