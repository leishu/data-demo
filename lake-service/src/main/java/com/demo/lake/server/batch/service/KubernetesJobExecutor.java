package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.config.LakeProperties;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Kubernetes 执行器：把一次批作业提交成 batch/v1 Job，用 K8s Watch API 推送终态，并把 Pod 日志搬进 {@link LogStore}。
 *
 * <p>直接用 JDK HttpClient 调 API，不引入 fabric8：只需要 create/get-watch/delete、列 Pod watch、读 Pod 日志，
 * 少一个重型依赖也更容易在离线环境构建。ServiceAccount token 从 in-cluster 固定路径读取；
 * 本地调试可把 api-url 指到 HTTP 代理。TLS 证书需要按集群 CA 配 JVM truststore。</p>
 *
 * <p>状态不再按固定间隔轮询：对 Job 和 Pod 各开一条 {@code watch=true} 长连接，K8s 把
 * status/phase 变化推成 NDJSON 事件，毫秒级就能发现终态，也省掉了「隔几秒打一次 API」的空轮询。
 * 服务端按 timeoutSeconds 关流后带 resourceVersion 续接，410 Gone 则丢掉版本重新建连。</p>
 *
 * <p>日志搬运和本地执行器走同一个 {@link LogStore}：tail / SSE 从状态库读，不依赖 Pod 是否还在，
 * 也不要求请求落到提交 Job 的那台实例。先 watch Pod 到容器启动再读日志；
 * 作业结束/超时/取消时先把流读到 EOF，再强制关连接，避免虚拟线程挂在 watch / follow 长连接上。</p>
 */
@Component("kubernetes")
@Slf4j
@RequiredArgsConstructor
public class KubernetesJobExecutor implements JobExecutor {

    private static final Path TOKEN = Path.of("/var/run/secrets/kubernetes.io/serviceaccount/token");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int LOG_BATCH_LINES = 100;
    private static final long LOG_FLUSH_MILLIS = 1000;
    /** 作业结束后给日志流留一点时间把尾部读完，再强制关连接 */
    private static final long LOG_DRAIN_MILLIS = 2000;
    /** watch 长连接的服务端超时（秒），到期后带 resourceVersion 续接；不是业务的作业超时 */
    private static final int WATCH_TIMEOUT_SECONDS = 300;
    /** 只在建连失败 / 日志接口竞态时退避；正常流结束靠服务端 timeoutSeconds 自然收口 */
    private static final long RETRY_MILLIS = 300;
    /** DELETE 返回 2xx 只代表请求被接受，必须轮询确认 Job 消失（Pod 已停） */
    private static final long DELETE_CONFIRM_TIMEOUT_MS = 30_000L;
    private static final long DELETE_CONFIRM_POLL_MS = 200L;
    /** 调度器/对账路径只做短确认，避免单个卡住的 Job 长时间占住串行调度循环 */
    private static final long QUICK_DELETE_CONFIRM_MS = 1_500L;
    /** 删除失败/未确认后的重试冷却，避免每个调度 tick 重复打 API 和阻塞等待 */
    private static final long DELETE_RETRY_COOLDOWN_MS = 30_000L;
    /** 停机时所有活跃 Job 的删除确认共享总预算，避免 N 个 Job 串行等成 N × 30s */
    private static final long SHUTDOWN_DELETE_BUDGET_MS = 30_000L;

    private final LakeProperties properties;
    private final LogStore logStore;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    /** Job 名 → 正在盯它的上下文；取消/停机先在这里落终态，再关 watch 和删除 Job */
    private final Map<String, ActiveK8sJob> active = new ConcurrentHashMap<>();
    /** 删除确认放到后台虚拟线程执行：调度器只等短预算，不让卡死的 Job 拖住整条调度循环 */
    private final ExecutorService deleteExecutor = Executors.newVirtualThreadPerTaskExecutor();
    /** Job 名 → 正在进行的删除确认；失败后按 retryAtMs 退避 */
    private final Map<String, DeleteState> deletes = new ConcurrentHashMap<>();

    private static final class DeleteState {
        final CompletableFuture<Boolean> outcome;
        volatile long retryAtMs;

        DeleteState(CompletableFuture<Boolean> outcome) {
            this.outcome = outcome;
        }
    }

    /**
     * 一次 K8s 执行的上下文。completed 是一次性闸门：watch 线程、取消、停机可能同时看到终态，
     * 只有第一个能通过 listener 写库，避免指标/审计重复记。
     */
    private record ActiveK8sJob(
            BatchRun run,
            JobOutcomeListener listener,
            long startedMs,
            LogStream stream,
            AtomicBoolean completed) {

        void complete(
                BatchRunStatus status,
                Integer exitCode,
                String message) {
            if (completed.compareAndSet(false, true)) {
                listener.completed(run, status, exitCode, System.currentTimeMillis() - startedMs, message);
            }
        }

        /** 删除 Job 未确认时：不落终态，只让调用方摘掉本实例心跳，交对账继续尝试删除。 */
        void untrack() {
            listener.untrack(run);
        }
    }

    @Override
    public String start(BatchRun run, JobOutcomeListener listener) {
        LakeProperties.Batch.Kubernetes conf = properties.getBatch().getKubernetes();
        String name = jobName(run.id());
        String base = trimSlash(conf.getApiUrl()) + "/apis/batch/v1/namespaces/" + conf.getNamespace() + "/jobs";

        long start = System.currentTimeMillis();
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(base))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + token())
                    .POST(HttpRequest.BodyPublishers.ofString(jobJson(run, name, conf), StandardCharsets.UTF_8))
                    .timeout(Duration.ofSeconds(15))
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException("K8s 拒绝创建 Job: " + response.statusCode() + " " + response.body());
            }
        } catch (InterruptedException e) {
            // 先写终态再恢复中断标志：listener 会走 JDBC，中断标志会让连接池直接拒绝取连接
            try {
                listener.completed(run, BatchRunStatus.FAILED, null, elapsed(start), "提交 K8s Job 被中断");
            } finally {
                Thread.currentThread().interrupt();
            }
            return "failed";
        } catch (Exception e) {
            log.error("提交 K8s Job 失败 {}", run.id(), e);
            listener.completed(run, BatchRunStatus.FAILED, null, elapsed(start),
                    "提交 K8s Job 失败: " + e.getMessage());
            return "failed";
        }

        String statusUrl = base + "/" + name;
        long deadline = System.currentTimeMillis() + Math.max(1, conf.getTimeoutSeconds()) * 1000L;
        LogStream stream = new LogStream();
        ActiveK8sJob activeJob = new ActiveK8sJob(run, listener, start, stream, new AtomicBoolean());
        active.put(name, activeJob);
        stream.thread = Thread.ofVirtual().name("k8s-logs-" + name)
                .start(() -> shipLogs(run, name, conf, stream, deadline));
        Thread.ofVirtual().name("k8s-job-" + name).start(() -> {
            try {
                watchJob(name, statusUrl, conf, activeJob, deadline);
            } finally {
                stream.stopAndJoin();
                active.remove(name, activeJob);
            }
        });
        return name;
    }

    private static String jobName(String runId) {
        return "lake-" + runId.replaceAll("[^a-z0-9-]", "").toLowerCase();
    }

    /**
     * watch Job 资源直到出现终态，取代按固定间隔 GET 状态：
     * K8s 把 status 变化推成 NDJSON 事件流，通常毫秒级就能拿到 SUCCEEDED/FAILED。
     * 服务端按 timeoutSeconds 关流后带 resourceVersion 续接，410 Gone 则丢掉版本重新建连。
     */
    private void watchJob(
            String name,
            String statusUrl,
            LakeProperties.Batch.Kubernetes conf,
            ActiveK8sJob activeJob,
            long deadline) {
        BatchRun run = activeJob.run();
        long start = activeJob.startedMs();
        LogStream stream = activeJob.stream();
        String resourceVersion = "";
        boolean terminal = false;
        try {
            while (System.currentTimeMillis() < deadline && !stream.stop.get()) {
                String url = statusUrl + "?watch=true&allowWatchBookmarks=true&timeoutSeconds="
                        + WATCH_TIMEOUT_SECONDS
                        + (resourceVersion.isEmpty() ? "" : "&resourceVersion=" + enc(resourceVersion));
                HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                        .header("Authorization", "Bearer " + token())
                        .header("Accept", "application/json")
                        .GET().timeout(Duration.ofSeconds(10)).build();
                try {
                    HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
                    int code = response.statusCode();
                    if (code == 404) {
                        response.body().close();
                        terminal = true;
                        activeJob.complete(BatchRunStatus.FAILED, 1, "K8s Job 不存在");
                        return;
                    }
                    if (code == 410) {
                        response.body().close(); // 不关会让 HTTP 连接/FD 悬着，410 在续接时并不罕见
                        resourceVersion = ""; // 版本过期，丢掉续接点重新 watch
                        continue;
                    }
                    if (code / 100 != 2) {
                        response.body().close();
                        log.debug("watch K8s Job {} 失败: HTTP {}", name, code);
                        sleepBeforeRetry(stream);
                        continue;
                    }
                    try (InputStream in = response.body();
                         BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                        stream.jobWatch = in;
                        String line;
                        while (!stream.stop.get() && (line = reader.readLine()) != null) {
                            if (System.currentTimeMillis() >= deadline) {
                                break;
                            }
                            WatchEvent event = parseEvent(line);
                            if (event == null) {
                                continue;
                            }
                            if (!event.resourceVersion().isEmpty()) {
                                resourceVersion = event.resourceVersion();
                            }
                            if ("ERROR".equals(event.type())) {
                                log.debug("K8s Job {} watch 返回错误事件: {}", name, line);
                                resourceVersion = "";
                                break; // 丢掉续接点重连
                            }
                            if (event.succeeded()) {
                                terminal = true;
                                // 先等日志线程读到 EOF 并 flush，再写终态；否则 SSE 可能在最后一批日志前收到 End
                                awaitLogDrain(stream);
                                activeJob.complete(BatchRunStatus.SUCCEEDED, 0, "K8s Job 成功");
                                return;
                            }
                            if (event.failed()) {
                                terminal = true;
                                awaitLogDrain(stream);
                                // Job 状态里没有容器退出码，回查 Pod 才能保住 3/4 的失败分级
                                Integer exitCode = podExitCode(name, conf);
                                activeJob.complete(BatchRunStatus.FAILED,
                                        exitCode == null ? 1 : exitCode,
                                        exitCode == null ? "K8s Job 失败" : "K8s Job 失败，退出码 " + exitCode);
                                return;
                            }
                        }
                    } finally {
                        stream.jobWatch = null;
                    }
                } catch (IOException e) {
                    if (stream.stop.get()) {
                        return;
                    }
                    log.debug("watch K8s Job {} 中断: {}", name, e.getMessage());
                    sleepBeforeRetry(stream);
                }
            }
        } catch (InterruptedException e) {
            // 先写终态再恢复中断标志：listener 会走 JDBC，中断标志会让连接池直接拒绝取连接
            try {
                activeJob.complete(BatchRunStatus.FAILED, 1, "K8s Job 状态监听被中断");
            } finally {
                Thread.currentThread().interrupt();
            }
            return;
        } catch (Exception e) {
            log.debug("watch K8s Job {} 异常: {}", name, e.getMessage());
        }
        if (terminal || stream.stop.get()) {
            return; // 终态已回调（或回调本身抛错），或外部取消：不再重复报终态
        }
        // 先确认 Job 真的删掉了再落 TIMEOUT：DELETE 失败时旧 Pod 可能仍在写表，
        // 提前落终态会经 finish 释放租约，调度器就会派发同管道下一个作业形成双写。
        if (!deleteJob(name, DELETE_CONFIRM_TIMEOUT_MS, false)) {
            log.warn("K8s Job {} 等待超时且删除失败，保留 RUNNING 并停止心跳交对账接管", name);
            activeJob.untrack();
            return;
        }
        activeJob.complete(BatchRunStatus.TIMEOUT, null, "K8s Job 等待超时");
    }

    /**
     * 找到本 Job 的 Pod 且容器已离开 Pending。
     *
     * <p>K8s 的 watch 不回放已存在的对象，所以先 list 一次捞出现有 Pod，再用 list 的
     * resourceVersion 建 watch 接增量。否则 Pod 若在 watch 建连前就跑到 Running，
     * 要等它结束才有下一个事件，而那时 stopAndJoin 很可能已经把日志流关掉，整段日志都会丢。</p>
     */
    private String awaitPod(String jobName, LakeProperties.Batch.Kubernetes conf,
                            LogStream stream, long deadline) throws InterruptedException {
        String base = trimSlash(conf.getApiUrl()) + "/api/v1/namespaces/" + conf.getNamespace() + "/pods";
        String label = enc("lake-job=" + jobName);
        String resourceVersion = "";
        String pod = null;

        // 1) 先 list：捞已存在的 Pod，并拿到续接版本；失败就退化为原来的纯 watch
        PodList listed = listPods(base + "?labelSelector=" + label);
        if (listed != null) {
            resourceVersion = listed.resourceVersion();
            for (WatchEvent event : listed.pods()) {
                pod = trackPod(pod, event);
                if (isReadyPod(event)) {
                    return event.name();
                }
            }
        }

        // 2) 再 watch 增量
        String watchUrl = base + "?watch=true&allowWatchBookmarks=true&timeoutSeconds=" + WATCH_TIMEOUT_SECONDS
                + "&labelSelector=" + label;
        while (!stream.stop.get() && System.currentTimeMillis() < deadline) {
            String url = watchUrl + (resourceVersion.isEmpty() ? "" : "&resourceVersion=" + enc(resourceVersion));
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .header("Authorization", "Bearer " + token())
                    .header("Accept", "application/json")
                    .GET().timeout(Duration.ofSeconds(10)).build();
            try {
                HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
                int code = response.statusCode();
                if (code == 410) {
                    response.body().close();
                    resourceVersion = "";
                    continue;
                }
                if (code / 100 != 2) {
                    response.body().close();
                    sleepBeforeRetry(stream);
                    continue;
                }
                try (InputStream in = response.body();
                     BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                    stream.podWatch = in;
                    String line;
                    while (!stream.stop.get() && (line = reader.readLine()) != null) {
                        if (System.currentTimeMillis() >= deadline) {
                            break;
                        }
                        WatchEvent event = parseEvent(line);
                        if (event == null || event.name().isEmpty()) {
                            continue;
                        }
                        if (!event.resourceVersion().isEmpty()) {
                            resourceVersion = event.resourceVersion();
                        }
                        if ("ERROR".equals(event.type())) {
                            resourceVersion = "";
                            break;
                        }
                        pod = trackPod(pod, event);
                        // Pending 阶段容器还没起，日志接口会 4xx；等 phase 推进再返回
                        if (isReadyPod(event)) {
                            return pod;
                        }
                    }
                } finally {
                    stream.podWatch = null;
                }
            } catch (IOException e) {
                if (stream.stop.get()) {
                    break;
                }
                log.debug("watch K8s Job {} 的 Pod 中断: {}", jobName, e.getMessage());
                sleepBeforeRetry(stream);
            }
        }
        return pod; // 超时/取消时若已看到 Pod 名也返回，让日志线程再试一次
    }

    /**
     * 从 Job 的 Pod 容器终态里取真实退出码；取不到返回 null，由调用方退回 1。
     *
     * <p>Job 的 {@code status} 只告诉成功/失败，不保留容器退出码；而 3（RETRYABLE）/
     * 4（BLOCKING）是调度器重试策略的唯一依据，丢了这个分级等于把 K8s 模式降级成
     * 「全部 MANUAL」。这里只做一次尽力而为的查询，失败不影响终态落库。</p>
     */
    private Integer podExitCode(String jobName, LakeProperties.Batch.Kubernetes conf) {
        String url = trimSlash(conf.getApiUrl()) + "/api/v1/namespaces/" + conf.getNamespace()
                + "/pods?labelSelector=" + enc("lake-job=" + jobName);
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer " + token())
                .header("Accept", "application/json")
                .GET().timeout(Duration.ofSeconds(10)).build();
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                return null;
            }
            JsonNode items = JSON.readTree(response.body()).path("items");
            if (!items.isArray()) {
                return null;
            }
            for (JsonNode item : items) {
                JsonNode statuses = item.path("status").path("containerStatuses");
                if (!statuses.isArray()) {
                    continue;
                }
                for (JsonNode status : statuses) {
                    JsonNode terminated = status.path("state").path("terminated");
                    if (!terminated.isMissingNode() && terminated.has("exitCode")) {
                        return terminated.path("exitCode").asInt(1);
                    }
                }
            }
            return null;
        } catch (Exception e) {
            log.debug("读取 K8s Job {} 的容器退出码失败: {}", jobName, e.getMessage());
            return null;
        }
    }

    /** list 失败返回 null，调用方退化为纯 watch；假集群/老版本 API 都可能不支持 list */
    private PodList listPods(String url) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer " + token())
                .header("Accept", "application/json")
                .GET().timeout(Duration.ofSeconds(10)).build();
        try {
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                return null;
            }
            JsonNode root = JSON.readTree(response.body());
            if (root == null || !root.isObject()) {
                return null;
            }
            String resourceVersion = root.path("metadata").path("resourceVersion").asString("");
            List<WatchEvent> pods = new ArrayList<>();
            JsonNode items = root.path("items");
            if (items.isArray()) {
                for (JsonNode item : items) {
                    String itemRv = item.path("metadata").path("resourceVersion").asString("");
                    pods.add(new WatchEvent("ADDED", itemRv.isEmpty() ? resourceVersion : itemRv,
                            item.path("metadata").path("name").asString(""),
                            item.path("status").path("phase").asString(""), false, false));
                }
            }
            return new PodList(resourceVersion, pods);
        } catch (InterruptedException e) {
            throw e; // 交给 awaitPod 的调用方：只有它知道该退避还是随作业取消退出
        } catch (Exception e) {
            log.debug("列 K8s Pod 失败: {}", e.getMessage());
            return null;
        }
    }

    /** DELETED 只清掉同名 Pod，其余事件更新当前 Pod 名（Pending 也记下来等 phase 推进） */
    private static String trackPod(String current, WatchEvent event) {
        if (event == null || event.name().isEmpty()) {
            return current;
        }
        if ("DELETED".equals(event.type())) {
            return event.name().equals(current) ? null : current;
        }
        return event.name();
    }

    /** 容器已启动：日志接口不会再 4xx；phase 缺失也先当作没就绪 */
    private static boolean isReadyPod(WatchEvent event) {
        return event != null && !event.name().isEmpty()
                && !"DELETED".equals(event.type())
                && !event.phase().isEmpty()
                && !"Pending".equalsIgnoreCase(event.phase());
    }

    private record PodList(String resourceVersion, List<WatchEvent> pods) {
    }

    /**
     * 找到 Job 创建的 Pod 并持续读它的 stdout/stderr，按批写进 LogStore。
     *
     * <p>Pod 名不自己拼：Job 控制器会加后缀，且创建有延迟。先 watch Pod 的 labelSelector，
     * 拿到名字且容器启动后再用 follow=true 读日志。日志接口偶发 4xx（容器刚起的竞态）才短退避重试。</p>
     */
    private void shipLogs(BatchRun run, String jobName, LakeProperties.Batch.Kubernetes conf,
                          LogStream stream, long deadline) {
        try {
            String pod = awaitPod(jobName, conf, stream, deadline);
            if (pod == null) {
                log.debug("K8s Job {} 没有找到 Pod，跳过日志搬运", jobName);
                return;
            }
            String url = trimSlash(conf.getApiUrl()) + "/api/v1/namespaces/" + conf.getNamespace()
                    + "/pods/" + pod + "/log?follow=true&timestamps=false";
            while (!stream.stop.get() && System.currentTimeMillis() < deadline) {
                HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                        .header("Authorization", "Bearer " + token())
                        .header("Accept", "text/plain")
                        .GET().timeout(Duration.ofSeconds(10)).build();
                HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
                if (response.statusCode() / 100 != 2) {
                    response.body().close();
                    log.debug("K8s Pod {} 日志暂不可读: HTTP {}", pod, response.statusCode());
                    sleepBeforeRetry(stream);
                    continue;
                }
                try (InputStream body = response.body()) {
                    stream.body = body;
                    streamLines(run.id(), body, stream);
                } finally {
                    stream.body = null;
                }
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // 作业结束/取消时主动关流会抛 IOException，不算错误
            if (!stream.stop.get()) {
                log.debug("搬运 K8s Job {} 日志失败: {}", jobName, e.getMessage());
            }
        } finally {
            stream.logsDone.countDown();
        }
    }

    private void streamLines(
            String runId,
            InputStream body,
            LogStream stream) throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8));
        List<String> batch = new ArrayList<>(LOG_BATCH_LINES);
        long lastFlush = System.currentTimeMillis();
        try {
            String line;
            while (!stream.stop.get() && (line = reader.readLine()) != null) {
                batch.add(line);
                long now = System.currentTimeMillis();
                if (batch.size() >= LOG_BATCH_LINES || now - lastFlush >= LOG_FLUSH_MILLIS) {
                    flush(runId, batch);
                    lastFlush = now;
                }
            }
        } finally {
            flush(runId, batch);
        }
    }

    private void flush(String runId, List<String> batch) {
        if (batch.isEmpty()) {
            return;
        }
        logStore.append(runId, List.copyOf(batch));
        batch.clear();
    }

    @Override
    public boolean cancel(
            BatchRun run,
            String handle,
            JobOutcomeListener listener) {
        // 用户取消/显式重试：等完整确认预算，拿到确定结果再返回
        return doCancel(run, handle, listener, DELETE_CONFIRM_TIMEOUT_MS, false);
    }

    @Override
    public boolean cancelQuick(
            BatchRun run,
            String handle,
            JobOutcomeListener listener) {
        // 调度器/对账路径：最多短暂等待，未确认就返回 false 保留租约与 quarantine，
        // 后台继续确认，下一轮 tick 再收结果，不能把串行调度循环卡住 30s
        return doCancel(run, handle, listener, QUICK_DELETE_CONFIRM_MS, true);
    }

    private boolean doCancel(
            BatchRun run,
            String handle,
            JobOutcomeListener listener,
            long confirmBudgetMs,
            boolean quick) {
        String name = handle == null || handle.equals("failed") ? jobName(run.id()) : handle;
        // 先确认 Job 真的删掉了再落终态：DELETE 失败时旧 Pod 可能仍在写表，提前写 ABORTED
        // 会通过 finish 释放租约，调度器就会派发同管道下一个作业形成双写。
        if (!deleteJob(name, confirmBudgetMs, quick)) {
            return false;
        }
        ActiveK8sJob activeJob = active.get(name);
        if (activeJob != null) {
            // 先落 ABORTED：watch 线程随后看到 stop 标志不会再报自己的终态
            activeJob.complete(BatchRunStatus.ABORTED, null, "用户取消作业");
            activeJob.stream().stopAndJoin();
        } else {
            // Job 名由 runId 确定性生成，跨实例/重启后也能删掉真实 Job
            listener.completed(run, BatchRunStatus.ABORTED, null,
                    System.currentTimeMillis() - run.startedAt().toEpochMilli(), "用户取消作业");
        }
        return true;
    }

    private String jobUrl(String name) {
        LakeProperties.Batch.Kubernetes conf = properties.getBatch().getKubernetes();
        return trimSlash(conf.getApiUrl()) + "/apis/batch/v1/namespaces/" + conf.getNamespace() + "/jobs/" + name;
    }

    /**
     * 删除并确认 Job 消失；确认过程在后台虚拟线程执行，本方法只在给定预算内等待结果。
     *
     * @param quick true=调度器路径：已有后台确认在进行时立即返回 false；失败后按冷却时间退避，
     *              冷却期内不再重复发起；false=用户取消/超时路径：显式重试时不受冷却限制
     */
    private boolean deleteJob(
            String name,
            long waitBudgetMs,
            boolean quick) {
        DeleteState state = deletes.get(name);
        boolean reuse = false;
        if (state != null) {
            Boolean done = state.outcome.getNow(null);
            if (Boolean.TRUE.equals(done)) {
                deletes.remove(name, state);
                return true;
            }
            if (done == null) {
                if (quick) {
                    return false;
                }
                reuse = true;
            } else {
                if (quick && System.currentTimeMillis() < state.retryAtMs) {
                    return false;
                }
                deletes.remove(name, state);
            }
        }
        if (!reuse) {
            state = startDelete(name);
            deletes.put(name, state);
        }
        if (waitBudgetMs <= 0) {
            return false;
        }
        try {
            boolean deleted = state.outcome.get(waitBudgetMs, TimeUnit.MILLISECONDS);
            if (deleted) {
                deletes.remove(name, state);
            }
            return deleted;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("确认 K8s Job {} 删除状态被中断", name);
            return false;
        } catch (Exception e) {
            log.warn("确认 K8s Job {} 删除状态失败: {}", name, e.getMessage());
            return false;
        }
    }

    private DeleteState startDelete(String name) {
        String url = jobUrl(name);
        CompletableFuture<Boolean> outcome = new CompletableFuture<>();
        DeleteState state = new DeleteState(outcome);
        deleteExecutor.execute(() -> {
            boolean deleted = false;
            try {
                deleted = deleteAndConfirm(name, url, DELETE_CONFIRM_TIMEOUT_MS);
            } catch (RuntimeException e) {
                log.warn("删除 K8s Job {} 失败: {}", name, e.getMessage());
            } finally {
                if (!deleted) {
                    state.retryAtMs = System.currentTimeMillis() + DELETE_RETRY_COOLDOWN_MS;
                }
                outcome.complete(deleted);
            }
        });
        return state;
    }

    /** 显式发起一次删除确认（停机时并发启动所有 Job 的删除，不等退避） */
    private DeleteState triggerDelete(String name) {
        DeleteState existing = deletes.get(name);
        if (existing != null) {
            Boolean done = existing.outcome.getNow(null);
            if (done == null) {
                return existing;
            }
            deletes.remove(name, existing);
            if (Boolean.TRUE.equals(done)) {
                return existing;
            }
        }
        DeleteState fresh = startDelete(name);
        deletes.put(name, fresh);
        return fresh;
    }

    /**
     * 删除 K8s Job 并等待其真正消失：Foreground 传播策略先终止 Pod 再删 Job；
     * DELETE 的 2xx 只代表请求被接受，必须轮询 GET 直到 404，否则旧 Pod 仍可能写表。
     */
    private boolean deleteAndConfirm(
            String name,
            String url,
            long confirmTimeoutMs) {
        try {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(
                            URI.create(url + "?propagationPolicy=Foreground"))
                    .header("Authorization", "Bearer " + token())
                    .DELETE().timeout(Duration.ofSeconds(10)).build(),
                    HttpResponse.BodyHandlers.ofString());
            int code = response.statusCode();
            if (code == 404) {
                return true;
            }
            if (code / 100 != 2) {
                log.warn("删除 K8s Job {} 失败: HTTP {} {}", name, code, response.body());
                return false;
            }
            return awaitJobGone(name, url, confirmTimeoutMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("删除 K8s Job {} 被中断", name);
            return false;
        } catch (Exception e) {
            log.warn("删除 K8s Job {} 失败: {}", name, e.getMessage());
            return false;
        }
    }

    /** 轮询确认 Job 已消失（GET 404）；仍在或查询失败都不算停掉。 */
    private boolean awaitJobGone(
            String name,
            String jobUrl,
            long confirmTimeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + confirmTimeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try {
                HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(jobUrl))
                                .header("Authorization", "Bearer " + token())
                                .GET().timeout(Duration.ofSeconds(5)).build(),
                        HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 404) {
                    return true;
                }
                if (response.statusCode() / 100 != 2) {
                    log.warn("确认 K8s Job {} 删除状态失败: HTTP {} {}", name,
                            response.statusCode(), response.body());
                    return false;
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                log.debug("确认 K8s Job {} 删除状态异常，继续重试: {}", name, e.getMessage());
            }
            long remaining = deadline - System.currentTimeMillis();
            if (remaining > 0) {
                Thread.sleep(Math.min(DELETE_CONFIRM_POLL_MS, remaining));
            }
        }
        log.warn("删除 K8s Job {} 超时未确认消失（Pod 可能仍在写）", name);
        return false;
    }

    /**
     * 停机时先确认每个还在盯的 Job 已删除，再落 ABORTED 并关 watch；
     * 删除失败必须保留 RUNNING 与租约，交对账接管，避免旧 Pod 与新作业双写。
     */
    @PreDestroy
    void shutdown() {
        // 并发发起删除，再按共享总预算等待结果：多个卡住的 Job 不会把停机时间叠成 N × 30s
        Map<String, DeleteState> pending = new LinkedHashMap<>();
        active.keySet().forEach(name -> pending.put(name, triggerDelete(name)));
        long deadline = System.currentTimeMillis() + SHUTDOWN_DELETE_BUDGET_MS;
        try {
            for (Map.Entry<String, ActiveK8sJob> entry : active.entrySet()) {
                String name = entry.getKey();
                ActiveK8sJob activeJob = entry.getValue();
                log.warn("服务关闭，中止 K8s 作业 run={} job={}", activeJob.run().id(), name);
                boolean deleted = awaitShutdownDelete(name, pending.get(name), deadline);
                if (!deleted) {
                    activeJob.stream().stopAndJoin();
                    activeJob.untrack();
                    log.error("服务关闭时删除 K8s Job {} 失败，保留 RUNNING 与租约等待对账", name);
                    continue;
                }
                try {
                    activeJob.complete(BatchRunStatus.ABORTED, null, "服务停机，作业被强制中止");
                } catch (RuntimeException e) {
                    log.error("记录 K8s 作业中止状态失败 run={}", activeJob.run().id(), e);
                }
                activeJob.stream().stopAndJoin();
            }
        } finally {
            deleteExecutor.shutdownNow();
        }
    }

    private boolean awaitShutdownDelete(
            String name,
            DeleteState state,
            long deadline) {
        if (state == null) {
            return false;
        }
        Boolean now = state.outcome.getNow(null);
        if (Boolean.TRUE.equals(now)) {
            deletes.remove(name, state);
            return true;
        }
        if (Boolean.FALSE.equals(now)) {
            return false;
        }
        long remaining = deadline - System.currentTimeMillis();
        if (remaining <= 0) {
            return false;
        }
        try {
            boolean deleted = state.outcome.get(remaining, TimeUnit.MILLISECONDS);
            if (deleted) {
                deletes.remove(name, state);
            }
            return deleted;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            log.warn("确认 K8s Job {} 停机删除状态失败: {}", name, e.getMessage());
            return false;
        }
    }

    /** watch NDJSON 事件流里只关心这几列：事件类型、续接版本、Pod 名/相位、Job 终态 */
    private record WatchEvent(String type, String resourceVersion, String name, String phase,
                              boolean succeeded, boolean failed) {
    }

    private static WatchEvent parseEvent(String line) {
        if (line == null || line.isBlank()) {
            return null;
        }
        try {
            JsonNode node = JSON.readTree(line);
            String type = node.path("type").asString("");
            JsonNode object = node.get("object");
            if (object == null || object.isNull()) {
                return new WatchEvent(type, "", "", "", false, false);
            }
            String resourceVersion = object.path("metadata").path("resourceVersion").asString("");
            String name = object.path("metadata").path("name").asString("");
            String phase = object.path("status").path("phase").asString("");
            long succeeded = object.path("status").path("succeeded").asLong(0);
            long failed = object.path("status").path("failed").asLong(0);
            JsonNode conditions = object.path("status").path("conditions");
            if (conditions.isArray()) {
                for (JsonNode condition : conditions) {
                    if ("Failed".equals(condition.path("type").asString())
                            && "True".equalsIgnoreCase(condition.path("status").asString())) {
                        failed = Math.max(failed, 1);
                        break;
                    }
                }
            }
            return new WatchEvent(type, resourceVersion, name, phase, succeeded > 0, failed > 0);
        } catch (Exception e) {
            log.debug("解析 K8s watch 事件失败: {}", e.getMessage());
            return null;
        }
    }

    /** 一条 Job 的日志流句柄：终态/取消时先等日志读到 EOF，再强制关掉所有长连接 */
    private static final class LogStream {
        private final AtomicBoolean stop = new AtomicBoolean();
        /** 日志线程读到 EOF（或异常退出）时倒数，取代固定 join 时间 */
        private final CountDownLatch logsDone = new CountDownLatch(1);
        private volatile InputStream body;
        private volatile InputStream jobWatch;
        private volatile InputStream podWatch;
        private volatile Thread thread;

        /** 终态写库前用：等日志线程读到 EOF 并 flush，超时放弃（不能为了日志把终态无限推迟） */
        boolean awaitDrained(long millis) throws InterruptedException {
            return logsDone.await(millis, TimeUnit.MILLISECONDS);
        }

        void stopAndJoin() {
            Thread current = thread;
            if (current != null) {
                try {
                    logsDone.await(LOG_DRAIN_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            stop.set(true);
            close(body);
            body = null;
            close(jobWatch);
            jobWatch = null;
            close(podWatch);
            podWatch = null;
        }

        private static void close(InputStream in) {
            if (in != null) {
                try {
                    in.close();
                } catch (IOException ignored) {
                    // 关流失败没有补救动作
                }
            }
        }
    }

    /**
     * 终态写库前先让日志线程读到 EOF：否则 BatchWatcher 可能先看到终态、发 End，
     * 最后一批日志只能进状态库、进不了 SSE。取消/停机路径已关流，不再等待。
     */
    private static void awaitLogDrain(LogStream stream) throws InterruptedException {
        if (!stream.stop.get()) {
            stream.awaitDrained(LOG_DRAIN_MILLIS);
        }
    }

    /** 失败重试前的短退避；作业已结束/取消时跳过，停机不必再等满一个退避窗口 */
    private static void sleepBeforeRetry(LogStream stream) throws InterruptedException {
        if (!stream.stop.get()) {
            Thread.sleep(RETRY_MILLIS);
        }
    }

    private static long elapsed(long start) {
        return System.currentTimeMillis() - start;
    }

    private static String enc(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private String token() {
        try {
            return Files.isReadable(TOKEN) ? Files.readString(TOKEN).trim() : "";
        } catch (Exception e) {
            return "";
        }
    }

    private static String trimSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    /** 只拼固定字段；字符串统一转义，避免 command 里的引号破坏 JSON */
    static String jobJson(
            BatchRun run,
            String name,
            LakeProperties.Batch.Kubernetes conf) {
        // Pod 打上 lake-job 标签，日志搬运时用它精确定位本 Job 的 Pod（不依赖旧的 job-name 标签）
        String labels = "{\"lake-job\":" + q(name) + "}";
        return "{\"apiVersion\":\"batch/v1\",\"kind\":\"Job\",\"metadata\":{\"name\":" + q(name)
                + ",\"namespace\":" + q(conf.getNamespace()) + ",\"labels\":" + labels + "},"
                + "\"spec\":{\"backoffLimit\":0,\"template\":{\"metadata\":{\"labels\":" + labels + "},\"spec\":{"
                + "\"restartPolicy\":\"Never\",\"serviceAccountName\":" + q(conf.getServiceAccount()) + ","
                + "\"containers\":[{\"name\":\"batch\",\"image\":" + q(conf.getImage())
                + ",\"command\":[" + q("/bin/sh") + "," + q("-c") + "," + q(run.command()) + "],"
                + "\"env\":[{\"name\":\"BATCH_RUN_ID\",\"value\":" + q(run.id()) + "},"
                + "{\"name\":\"BATCH_RUN_LOG\",\"value\":" + q(String.valueOf(run.logFile())) + "},"
                + "{\"name\":\"BATCH_LOGICAL_DATE\",\"value\":"
                + q(run.logicalDate() == null ? "" : run.logicalDate().toString()) + "},"
                + "{\"name\":\"BATCH_RUN_KIND\",\"value\":"
                + q(run.runKind() == null ? "" : run.runKind().name()) + "},"
                + "{\"name\":\"BATCH_RUN_SEQ\",\"value\":"
                + q(run.runSeq() == null ? "" : String.valueOf(run.runSeq())) + "}]}]}}}}";
    }

    private static String q(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }
}
