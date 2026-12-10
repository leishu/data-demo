package com.demo.lake.server.batch.service;

import com.demo.lake.server.config.LakeProperties;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 依赖门配置守卫：启动时拒绝明显配错的 {@code lake.batch.dependencies}。
 *
 * <p>依赖门是「绕过调度器直接 POST」的最后一道拦截，配错的后果是静默失效，等第一次提交才发现：
 * 作业名写错（typo）→ 那条前置永远等不到 SUCCEEDED，下游被永久 409；
 * 依赖成环 → 整条链互相等，谁都提交不了；依赖写成空串 → 等价于没配，门直接失效。</p>
 *
 * <p>第三类校验针对「DAG 顺序 ↔ {@code dependencies} 两处人工对齐」这个长期隐患：
 * 若 {@code work-dir} 下能找到 {@code scheduler/airflow/dag_lakehouse_daily.py}，
 * 就解析 {@code a >> b >> c} 这条链，要求<b>配置必须包含 DAG 的直接前置</b>。
 * 文件不存在（容器里只有 jar）或解析不出来时只跳过，不阻断启动。</p>
 *
 * <p>校验不通过抛 {@link IllegalStateException}，与 {@code PlatformConfig} 的配置错误同一风格。</p>
 */
@Slf4j
public final class BatchDependencyGuard {

    /** DAG 链定义位置（相对 {@code work-dir}）；容器镜像里通常没有仓库，找不到就跳过顺序校验 */
    private static final String DAG_FILE = "scheduler/airflow/dag_lakehouse_daily.py";

    /** 链式声明整行：{@code readiness_publish >> readiness >> ingest >> transform} */
    private static final Pattern CHAIN_LINE = Pattern.compile("^\\s*\\w+(\\s*>>\\s*\\w+)+\\s*$");

    /** BashOperator 的 {@code task_id="publish"} */
    private static final Pattern TASK_ID = Pattern.compile("task_id=\"([\\w-]+)\"");

    /** DAG 里 task 与作业名的绑定：{@code LAKE_CMD % "show"}（publish 跑的是 show） */
    private static final Pattern TASK_JOB = Pattern.compile("LAKE_CMD\\s*%\\s*\"([\\w-]+)\"");

    private final LakeProperties.Batch conf;
    private final List<String> allowedJobs;
    private final Map<String, List<String>> edges = new LinkedHashMap<>();
    private final List<String> problems = new ArrayList<>();
    private final Set<String> visiting = new HashSet<>();
    private final Set<String> finished = new HashSet<>();
    private final Deque<String> path = new ArrayDeque<>();

    public BatchDependencyGuard(LakeProperties.Batch conf) {
        this.conf = conf;
        this.allowedJobs = conf.getAllowedJobs() == null ? List.of() : conf.getAllowedJobs();
    }

    /** 校验一遍配置：问题全部收集完再抛，避免改一条报一条。 */
    public void check() {
        if (!conf.isEnabled()) {
            log.info("批作业编排已关闭（lake.batch.enabled=false），跳过依赖门校验");
            return;
        }
        collectEdges();
        for (String job : edges.keySet()) {
            detectCycle(job);
        }
        checkReadiness();
        checkDagOrder();
        if (!problems.isEmpty()) {
            throw new IllegalStateException("依赖门配置非法: " + String.join("；", problems));
        }
        log.info("依赖门已校验: {}（就绪门={} ttl={}min）",
                edges, conf.getReadinessJobs(), conf.getReadinessTtlMinutes());
    }

    /** 把 {@code dependencies} 拆成 job -> 前置列表，同时校验作业名合法性与自依赖。 */
    private void collectEdges() {
        Map<String, String> dependencies = conf.getDependencies();
        if (dependencies == null || dependencies.isEmpty()) {
            log.info("未配置 lake.batch.dependencies，提交时不做运行依赖校验");
            return;
        }
        for (Map.Entry<String, String> entry : dependencies.entrySet()) {
            String job = entry.getKey() == null ? "" : entry.getKey().trim();
            if (job.isEmpty()) {
                problems.add("dependencies 存在空作业名");
                continue;
            }
            if (!allowedJobs.contains(job)) {
                problems.add("作业不在白名单: " + job);
            }
            List<String> depJobs = new ArrayList<>();
            for (String raw : String.valueOf(entry.getValue()).split(",")) {
                String depJob = raw.trim();
                if (depJob.isEmpty()) {
                    continue;
                }
                if (!allowedJobs.contains(depJob)) {
                    problems.add(job + " 的前置作业不在白名单: " + depJob);
                }
                if (depJob.equals(job)) {
                    problems.add(job + " 不能依赖自己");
                }
                depJobs.add(depJob);
            }
            if (depJobs.isEmpty()) {
                problems.add(job + " 的依赖为空，请删掉这条配置");
            }
            edges.put(job, depJobs);
        }
    }

    /** 深度优先找环：{@code finished} 剪掉重复分支，{@code visiting} 命中说明回到当前路径上。 */
    private void detectCycle(String job) {
        if (finished.contains(job)) {
            return;
        }
        if (!visiting.add(job)) {
            problems.add("依赖成环: " + String.join(" -> ", path) + " -> " + job);
            return;
        }
        path.addLast(job);
        for (String depJob : edges.getOrDefault(job, List.of())) {
            detectCycle(depJob);
        }
        path.removeLast();
        visiting.remove(job);
        finished.add(job);
    }

    /** 就绪门：作业名要在白名单里，TTL 必须为正；source 映射指向未启用的作业只提示不拦。 */
    private void checkReadiness() {
        if (conf.getReadinessTtlMinutes() <= 0) {
            problems.add("readiness-ttl-minutes 必须为正数: " + conf.getReadinessTtlMinutes());
        }
        for (String job : conf.getReadinessJobs()) {
            if (!allowedJobs.contains(job)) {
                problems.add("就绪门作业不在白名单: " + job);
            }
        }
        for (Map.Entry<String, String> entry : conf.getReadinessSources().entrySet()) {
            if (!conf.getReadinessJobs().contains(entry.getKey())) {
                log.warn("就绪源映射是死配置（{} 不在 readiness-jobs 里），不会生效: {}",
                        entry.getKey(), entry.getValue());
            }
        }
    }

    /** 解析 DAG 链并与 {@code dependencies} 对账；找不到文件或解析不出链时跳过。 */
    private void checkDagOrder() {
        Path dagFile = Path.of(conf.getWorkDir() == null ? "." : conf.getWorkDir(), DAG_FILE);
        if (!Files.isReadable(dagFile)) {
            log.info("未找到 DAG 文件，跳过顺序校验: {}", dagFile.toAbsolutePath());
            return;
        }
        List<String> chain;
        try {
            chain = readChain(Files.readString(dagFile));
        } catch (IOException | RuntimeException e) {
            log.warn("解析 DAG 失败，跳过顺序校验: {}", e.getMessage());
            return;
        }
        if (chain.isEmpty()) {
            log.info("DAG 里没有找到 >> 链，跳过顺序校验: {}", dagFile.toAbsolutePath());
            return;
        }
        compareWithChain(chain);
    }

    /** 读出链上的作业名序列：先把 task_id 映射成作业名（publish -> show），再按 >> 顺序返回。 */
    private List<String> readChain(String source) {
        Map<String, String> taskJobs = new LinkedHashMap<>();
        String currentTask = null;
        List<String> tasks = null;
        for (String line : source.split("\n")) {
            var taskMatcher = TASK_ID.matcher(line);
            if (taskMatcher.find()) {
                currentTask = taskMatcher.group(1);
            }
            var jobMatcher = TASK_JOB.matcher(line);
            if (jobMatcher.find() && currentTask != null) {
                taskJobs.put(currentTask, jobMatcher.group(1));
                currentTask = null;
            }
            if (tasks == null && CHAIN_LINE.matcher(line).matches()) {
                tasks = new ArrayList<>();
                for (String task : line.split(">>")) {
                    String trimmed = task.trim();
                    if (!trimmed.isEmpty()) {
                        tasks.add(trimmed);
                    }
                }
            }
        }
        if (tasks == null) {
            return List.of();
        }
        List<String> chain = new ArrayList<>();
        for (String task : tasks) {
            chain.add(taskJobs.getOrDefault(task, task));
        }
        return chain;
    }

    /** 配置里声明的每个作业，DAG 上的直接前置必须出现在它的依赖列表里。 */
    private void compareWithChain(List<String> chain) {
        for (int i = 1; i < chain.size(); i++) {
            String upstreamJob = chain.get(i - 1);
            String job = chain.get(i);
            if (!allowedJobs.contains(upstreamJob) || !edges.containsKey(job)) {
                continue;
            }
            if (!edges.get(job).contains(upstreamJob)) {
                problems.add(job + " 在 DAG 里的直接前置是 " + upstreamJob
                        + "，但 lake.batch.dependencies 没配这条");
            }
        }
    }
}
