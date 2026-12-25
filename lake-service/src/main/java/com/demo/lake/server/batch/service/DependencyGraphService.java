package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.JobMeta;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.DependencyGraphView;
import com.demo.lake.server.batch.model.PipelineLease;
import com.demo.lake.server.batch.store.PipelineLeaseStore;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 调度依赖图的只读聚合：配置（作业白名单/依赖/就绪/质量闸门）叠加状态库里该逻辑日的运行记录。
 *
 * <p>只读、不触发任何提交；依赖拓扑按 {@code lake.batch.dependencies} 展开，与
 * {@link BackfillBatchService#expandPipeline} 同口径（前置在前、目标在后）。依赖判定复用
 * {@link RunStateStore#resolveDependency}，与提交侧依赖门共用同一套老记录兼容判据。</p>
 */
@Service
@RequiredArgsConstructor
public class DependencyGraphService {

    private final LakeProperties properties;
    private final RunStateStore state;
    private final PipelineLeaseStore leaseStore;

    /** 构建指定逻辑日的依赖图；逻辑日为空时按 UTC 今天。 */
    public DependencyGraphView graph(LocalDate logicalDateRaw) {
        LocalDate logicalDate = logicalDateRaw == null
                ? LocalDate.now(ZoneOffset.UTC) : logicalDateRaw;
        LakeProperties.Batch conf = properties.getBatch();
        List<JobMeta> visibleMetas = LakeJobs.visible(conf.getAllowedJobs());
        Map<String, JobMeta> metaByName = new LinkedHashMap<>();
        for (JobMeta meta : visibleMetas) {
            metaByName.put(meta.name(), meta);
        }
        Set<String> visibleNames = metaByName.keySet();
        Map<String, List<String>> upstreamsByName = new LinkedHashMap<>();
        Map<String, List<String>> downstreamsByName = new LinkedHashMap<>();
        for (String jobName : visibleNames) {
            downstreamsByName.put(jobName, new ArrayList<>());
        }
        List<DependencyGraphView.EdgeView> edges = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        Map<String, String> dependencies = conf.getDependencies();
        for (String jobName : visibleNames) {
            LinkedHashSet<String> upstreamSet = new LinkedHashSet<>();
            String raw = dependencies.get(jobName);
            if (raw != null && !raw.isBlank()) {
                for (String part : raw.split(",")) {
                    String upstream = part.trim();
                    if (upstream.isEmpty()) {
                        continue;
                    }
                    if (!visibleNames.contains(upstream)) {
                        warnings.add("依赖 " + upstream + "（" + jobName + " 的前置）不在可见作业白名单内，已忽略");
                        continue;
                    }
                    if (upstreamSet.add(upstream)) {
                        downstreamsByName.get(upstream).add(jobName);
                        edges.add(new DependencyGraphView.EdgeView(upstream, jobName));
                    }
                }
            }
            upstreamsByName.put(jobName, List.copyOf(upstreamSet));
        }

        List<String> configuredReadinessJobs = conf.getReadinessJobs() == null
                ? List.of() : conf.getReadinessJobs();
        List<String> readinessJobNames = configuredReadinessJobs.stream()
                .filter(visibleNames::contains)
                .toList();
        Map<String, String> readinessSources = conf.getReadinessSources();
        List<String> qualityGateJobNames = conf.getQualityGateJobs() == null
                ? List.of() : conf.getQualityGateJobs();

        boolean stateUnavailable = false;
        Map<String, Boolean> succeededByJob = new LinkedHashMap<>();
        Map<String, BatchRun> latestRunByJob = new LinkedHashMap<>();
        for (String jobName : visibleNames) {
            boolean succeeded = false;
            BatchRun latestRun = null;
            try {
                RunStateStore.DependencyState dependencyState = state.resolveDependency(jobName, logicalDate);
                succeeded = dependencyState.succeeded();
                latestRun = dependencyState.latestRun();
            } catch (RuntimeException e) {
                if (!stateUnavailable) {
                    stateUnavailable = true;
                    warnings.add("状态库不可读，依赖判定按未满足处理：" + e.getMessage());
                }
            }
            succeededByJob.put(jobName, succeeded);
            latestRunByJob.put(jobName, latestRun);
        }

        List<DependencyGraphView.NodeView> nodes = new ArrayList<>(visibleMetas.size());
        List<String> blockedJobNames = new ArrayList<>();
        for (JobMeta meta : visibleMetas) {
            String jobName = meta.name();
            List<String> upstreams = upstreamsByName.getOrDefault(jobName, List.of());
            List<String> blockedReasons = new ArrayList<>();
            for (String upstream : upstreams) {
                if (!Boolean.TRUE.equals(succeededByJob.get(upstream))) {
                    blockedReasons.add(stateUnavailable
                            ? "前置作业状态不可读: " + upstream
                            : "前置作业未成功: " + upstream + "（date=" + logicalDate + "）");
                }
            }
            if (!blockedReasons.isEmpty()) {
                blockedJobNames.add(jobName);
            }
            String readinessSource = readinessSources == null ? null : readinessSources.get(jobName);
            nodes.add(new DependencyGraphView.NodeView(
                    jobName,
                    meta.title(),
                    meta.group(),
                    meta.cliOnly(),
                    meta.featured(),
                    meta.semantics().name(),
                    meta.semantics().allowsRepeatRuns(),
                    upstreams,
                    List.copyOf(downstreamsByName.getOrDefault(jobName, List.of())),
                    LakeJobs.lockKeyOf(jobName),
                    blockedReasons.isEmpty(),
                    List.copyOf(blockedReasons),
                    Boolean.TRUE.equals(succeededByJob.get(jobName)),
                    latestRunByJob.get(jobName),
                    readinessJobNames.contains(jobName),
                    readinessSource,
                    qualityGateJobNames.contains(jobName)));
        }

        boolean enabled = conf.isEnabled();
        List<DependencyGraphView.GateView> gates = new ArrayList<>();
        gates.add(new DependencyGraphView.GateView(
                "whitelist", "① 白名单",
                !enabled ? "OFF" : visibleMetas.isEmpty() ? "BLOCKED" : "OK",
                !enabled
                        ? "批作业编排已关闭（lake.batch.enabled=false）"
                        : visibleMetas.isEmpty()
                                ? "可见作业 0 个（检查 lake.batch.allowed-jobs）"
                                : "可见作业 " + visibleMetas.size() + " 个（allowed-jobs）"));
        gates.add(new DependencyGraphView.GateView(
                "idempotency", "② 幂等/运行语义（配置摘要）",
                enabled && !visibleMetas.isEmpty() ? "OK" : "OFF",
                "配置摘要（非实判）：业务写入同日单条；只读/审计类可多次"));
        gates.add(new DependencyGraphView.GateView(
                "dependency", "③ 依赖门",
                stateUnavailable ? "UNKNOWN" : blockedJobNames.isEmpty() ? "OK" : "BLOCKED",
                stateUnavailable
                        ? "状态库不可读，依赖状态未知"
                        : blockedJobNames.isEmpty()
                                ? "同逻辑日前置均已成功或无需前置"
                                : "阻塞作业：" + String.join("、", blockedJobNames)));
        gates.add(new DependencyGraphView.GateView(
                "readiness", "④ 就绪门",
                readinessJobNames.isEmpty() ? "OFF" : "CONFIGURED",
                readinessJobNames.isEmpty()
                        ? "lake.batch.readiness-jobs 未配置"
                        : "就绪作业：" + String.join("、", readinessJobNames)));
        gates.add(new DependencyGraphView.GateView(
                "quality_gate", "发布质量闸门",
                qualityGateJobNames.isEmpty() ? "OFF" : "CONFIGURED",
                qualityGateJobNames.isEmpty()
                        ? "lake.batch.quality-gate-jobs 为空"
                        : "需同逻辑日无 ERROR 级质量失败：" + String.join("、", qualityGateJobNames)));
        gates.add(leaseGate(warnings));

        return new DependencyGraphView(
                logicalDate,
                chainOf(visibleMetas, upstreamsByName, downstreamsByName),
                List.copyOf(nodes),
                List.copyOf(edges),
                List.copyOf(gates),
                List.copyOf(warnings));
    }

    /** 参与依赖的可见作业按拓扑序（前置在前）；只统计已归一化（可见、去重）的依赖边。 */
    private static List<String> chainOf(
            List<JobMeta> visibleMetas,
            Map<String, List<String>> upstreamsByName,
            Map<String, List<String>> downstreamsByName) {
        Set<String> participating = new LinkedHashSet<>();
        for (JobMeta meta : visibleMetas) {
            boolean hasUpstream = !upstreamsByName.getOrDefault(meta.name(), List.of()).isEmpty();
            boolean hasDownstream = !downstreamsByName.getOrDefault(meta.name(), List.of()).isEmpty();
            if (hasUpstream || hasDownstream) {
                participating.add(meta.name());
            }
        }
        LinkedHashSet<String> order = new LinkedHashSet<>();
        Set<String> visiting = new LinkedHashSet<>();
        for (JobMeta meta : visibleMetas) {
            if (participating.contains(meta.name())) {
                appendChain(meta.name(), upstreamsByName, visiting, order);
            }
        }
        return List.copyOf(order);
    }

    private static void appendChain(
            String jobName,
            Map<String, List<String>> upstreamsByName,
            Set<String> visiting,
            LinkedHashSet<String> order) {
        if (order.contains(jobName) || !visiting.add(jobName)) {
            return;
        }
        for (String upstream : upstreamsByName.getOrDefault(jobName, List.of())) {
            appendChain(upstream, upstreamsByName, visiting, order);
        }
        visiting.remove(jobName);
        order.add(jobName);
    }

    private DependencyGraphView.GateView leaseGate(List<String> warnings) {
        if (leaseStore == null) {
            return new DependencyGraphView.GateView(
                    "lease", "管道租约 " + LakeJobs.ORDERS_PIPELINE, "UNKNOWN", "未配置租约存储");
        }
        try {
            Optional<PipelineLease> lease = leaseStore.find(LakeJobs.ORDERS_PIPELINE);
            if (lease.isEmpty() || lease.get().ownerRunId() == null) {
                return new DependencyGraphView.GateView(
                        "lease", "管道租约 " + LakeJobs.ORDERS_PIPELINE, "IDLE", "当前空闲");
            }
            String ownerRunId = lease.get().ownerRunId();
            BatchRun ownerRun = state.find(ownerRunId).orElse(null);
            boolean alive = ownerRun != null && ownerRun.status() == BatchRunStatus.RUNNING;
            if (alive) {
                Instant staleBefore = Instant.now().minusSeconds(
                        properties.getBatch().getState().getStaleAfterSeconds());
                boolean stale = state.staleRunning(staleBefore).stream()
                        .anyMatch(run -> ownerRunId.equals(run.id()));
                alive = !stale;
            }
            return new DependencyGraphView.GateView(
                    "lease", "管道租约 " + LakeJobs.ORDERS_PIPELINE,
                    alive ? "BUSY" : "STALE",
                    alive
                            ? "持有者 run_id=" + ownerRunId
                            : "租约指向 run_id=" + ownerRunId + "（无活跃心跳或已非 RUNNING，待调度器接管）");
        } catch (RuntimeException e) {
            warnings.add("租约状态不可读：" + e.getMessage());
            return new DependencyGraphView.GateView(
                    "lease", "管道租约 " + LakeJobs.ORDERS_PIPELINE, "UNKNOWN", "租约状态不可读");
        }
    }
}
