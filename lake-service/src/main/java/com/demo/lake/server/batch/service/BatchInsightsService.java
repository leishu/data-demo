package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.common.batch.FailureClass;
import com.demo.lake.common.batch.JobMeta;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.batch.model.BatchInsightsView;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.RunStateStore;
import com.demo.lake.server.config.LakeProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 作业耗时与成功率看板：按 UTC 逻辑日闭区间窗口聚合状态库里的终态运行。
 *
 * <p>只读旁路：状态库不可读时返回空聚合 + warnings，不把页面打成 500；
 * 统计口径与 Prometheus 的 {@code lake.batch.*} 指标一致（见 docs/OBSERVABILITY.md）。</p>
 */
@Service
@RequiredArgsConstructor
public class BatchInsightsService {

    static final int DEFAULT_WINDOW_DAYS = 7;
    static final int MAX_WINDOW_DAYS = 90;
    static final int MAX_RUNS = 5_000;

    private final RunStateStore state;
    private final LakeProperties properties;

    /** 近 N 天的作业耗时/成功率聚合；days 缺省 7，夹到 1..90。 */
    public BatchInsightsView insights(Integer daysRaw) {
        int windowDays = daysRaw == null ? DEFAULT_WINDOW_DAYS
                : Math.clamp(daysRaw, 1, MAX_WINDOW_DAYS);
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate from = today.minusDays(windowDays - 1L);
        List<String> warnings = new ArrayList<>();
        List<BatchRun> runs = List.of();
        try {
            List<BatchRun> loaded = state.recentByLogicalDate(from, today, MAX_RUNS + 1);
            if (loaded.size() > MAX_RUNS) {
                warnings.add("窗口内运行超过 " + MAX_RUNS + " 条，仅统计最近 " + MAX_RUNS + " 条");
                runs = loaded.subList(0, MAX_RUNS);
            } else {
                runs = loaded;
            }
        } catch (RuntimeException e) {
            warnings.add("状态库不可读，统计基于空数据：" + e.getMessage());
        }
        int runningCount = 0;
        int queuedCount = 0;
        try {
            runningCount = state.runningCount();
            queuedCount = state.queuedCount();
        } catch (RuntimeException e) {
            warnings.add("运行态计数不可读：" + e.getMessage());
        }

        Map<String, JobAccumulator> accumulatorsByName = new LinkedHashMap<>();
        List<JobMeta> visibleMetas = LakeJobs.visible(properties.getBatch().getAllowedJobs());
        Map<String, String> titleByJob = new LinkedHashMap<>();
        for (JobMeta meta : visibleMetas) {
            titleByJob.put(meta.name(), meta.title());
            accumulatorsByName.put(meta.name(), new JobAccumulator(meta.name(), meta.title()));
        }
        for (BatchRun run : runs) {
            if (!isTerminal(run.status()) || run.job() == null || run.job().isBlank()) {
                continue;
            }
            String title = titleByJob.getOrDefault(run.job(), run.job());
            accumulatorsByName.computeIfAbsent(run.job(), key -> new JobAccumulator(key, title))
                    .add(run);
        }

        long totalRuns = 0;
        long succeededRuns = 0;
        long failedRuns = 0;
        long retryableFailures = 0;
        long manualFailures = 0;
        long blockingFailures = 0;
        List<Long> allDurations = new ArrayList<>();
        for (BatchRun run : runs) {
            if (!isTerminal(run.status()) || run.job() == null || run.job().isBlank()) {
                continue;
            }
            totalRuns++;
            if (run.status() == BatchRunStatus.SUCCEEDED) {
                succeededRuns++;
            } else {
                failedRuns++;
                if (run.failureClass() == FailureClass.RETRYABLE) {
                    retryableFailures++;
                } else if (run.failureClass() == FailureClass.BLOCKING) {
                    blockingFailures++;
                } else if (run.failureClass() == FailureClass.MANUAL) {
                    manualFailures++;
                }
            }
            if (run.durationMs() != null) {
                allDurations.add(run.durationMs());
            }
        }

        List<BatchInsightsView.JobInsightView> jobViews = new ArrayList<>();
        for (JobAccumulator accumulator : accumulatorsByName.values()) {
            if (accumulator.totalRuns == 0) {
                continue;
            }
            jobViews.add(accumulator.toView());
        }
        return new BatchInsightsView(
                windowDays,
                from,
                today,
                Instant.now(),
                totalRuns,
                succeededRuns,
                failedRuns,
                rate(succeededRuns, totalRuns),
                averageMs(allDurations),
                p95Ms(allDurations),
                retryableFailures,
                manualFailures,
                blockingFailures,
                runningCount,
                queuedCount,
                List.copyOf(jobViews),
                List.copyOf(warnings));
    }

    private static boolean isTerminal(BatchRunStatus status) {
        return status == BatchRunStatus.SUCCEEDED
                || status == BatchRunStatus.FAILED
                || status == BatchRunStatus.TIMEOUT
                || status == BatchRunStatus.ABORTED;
    }

    private static Double rate(
            long succeeded,
            long total) {
        return total == 0 ? null : (double) succeeded / total;
    }

    private static Long averageMs(List<Long> durations) {
        if (durations.isEmpty()) {
            return null;
        }
        long sum = 0;
        for (long duration : durations) {
            sum += duration;
        }
        return Math.round((double) sum / durations.size());
    }

    private static Long p95Ms(List<Long> durations) {
        if (durations.isEmpty()) {
            return null;
        }
        List<Long> sorted = new ArrayList<>(durations);
        sorted.sort(Comparator.naturalOrder());
        int index = (int) Math.ceil(sorted.size() * 0.95) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }

    /** 单个作业的聚合累加器。 */
    private static final class JobAccumulator {

        private final String job;
        private final String title;
        private long totalRuns;
        private long succeededRuns;
        private long failedRuns;
        private final List<Long> durations = new ArrayList<>();

        private JobAccumulator(
                String job,
                String title) {
            this.job = job;
            this.title = title;
        }

        private void add(BatchRun run) {
            totalRuns++;
            if (run.status() == BatchRunStatus.SUCCEEDED) {
                succeededRuns++;
            } else {
                failedRuns++;
            }
            if (run.durationMs() != null) {
                durations.add(run.durationMs());
            }
        }

        private BatchInsightsView.JobInsightView toView() {
            return new BatchInsightsView.JobInsightView(
                    job, title, totalRuns, succeededRuns, failedRuns,
                    rate(succeededRuns, totalRuns),
                    averageMs(durations),
                    p95Ms(durations));
        }
    }
}
