package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import com.demo.lake.server.config.LakeProperties;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 用 JDK 自带的 HttpServer 假扮 K8s API，验证提交、watch 终态与 Pod 日志搬运，不依赖真实集群 */
class KubernetesJobExecutorTest {

    @Test
    void 创建Job并watch到成功后回调() throws Exception {
        AtomicReference<String> created = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            created.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext(prefix + "/lake-run-k8s1", exchange -> sendNdjson(exchange,
                "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s1\",\"resourceVersion\":\"1\"},\"status\":{}}}",
                "{\"type\":\"MODIFIED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s1\",\"resourceVersion\":\"2\"},\"status\":{\"succeeded\":1}}}"));
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s1-abcde\",\"resourceVersion\":\"1\"},\"status\":{\"phase\":\"Running\"}}}"));
        server.createContext("/api/v1/namespaces/default/pods/lake-run-k8s1-abcde/log", exchange -> {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, new RecordingLogStore());

            BatchRun run = new BatchRun("run-k8s1", "init", "--job init", BatchRunStatus.QUEUED, null,
                    Instant.now(), null, null, "/tmp/run-k8s1.log", "已排队");
            CompletableFuture<String> result = new CompletableFuture<>();
            String handle = executor.start(run, (r, status, code, elapsed, message) ->
                    result.complete(status + ":" + message));

            assertEquals("lake-run-k8s1", handle);
            assertEquals("SUCCEEDED:K8s Job 成功", result.get(10, TimeUnit.SECONDS));
            assertTrue(created.get().contains("run-k8s1"));
            assertTrue(created.get().contains("BATCH_RUN_ID"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void Pod日志会搬运到LogStore() throws Exception {
        AtomicReference<String> created = new AtomicReference<>();
        CountDownLatch logsServed = new CountDownLatch(1);
        String pod = "lake-run-k8s2-abcde";
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            created.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        // 状态 watch 要等日志接口先写完，否则作业可能在日志线程读之前就结束
        server.createContext(prefix + "/lake-run-k8s2", exchange -> {
            try {
                logsServed.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            sendNdjson(exchange,
                    "{\"type\":\"MODIFIED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s2\",\"resourceVersion\":\"2\"},\"status\":{\"succeeded\":1}}}");
        });
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"" + pod + "\",\"resourceVersion\":\"1\"},\"status\":{\"phase\":\"Pending\"}}}",
                "{\"type\":\"MODIFIED\",\"object\":{\"metadata\":{\"name\":\"" + pod + "\",\"resourceVersion\":\"2\"},\"status\":{\"phase\":\"Running\"}}}"));
        server.createContext("/api/v1/namespaces/default/pods/" + pod + "/log", exchange -> {
            byte[] body = "hello from pod\nsecond line\n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
            logsServed.countDown();
        });
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            RecordingLogStore store = new RecordingLogStore();
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, store);

            BatchRun run = new BatchRun("run-k8s2", "show", "--job show", BatchRunStatus.QUEUED, null,
                    Instant.now(), null, null, null, "已排队");
            CompletableFuture<String> result = new CompletableFuture<>();
            executor.start(run, (r, status, code, elapsed, message) ->
                    result.complete(status + ":" + message));

            assertEquals("SUCCEEDED:K8s Job 成功", result.get(10, TimeUnit.SECONDS));
            awaitLine(store, "hello from pod");
            awaitLine(store, "second line");
            assertTrue(created.get().contains("run-k8s2"));
        } finally {
            server.stop(0);
        }
    }

    /** Pod 在 watch 建连前就已 Running：watch 不回放已有对象，必须靠先 list 才捞得到 */
    @Test
    void 已存在的Pod靠list捞出即使watch没有事件() throws Exception {
        String pod = "lake-run-k8s3-abcde";
        CountDownLatch logsServed = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext(prefix + "/lake-run-k8s3", exchange -> {
            try {
                logsServed.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            sendNdjson(exchange,
                    "{\"type\":\"MODIFIED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s3\",\"resourceVersion\":\"2\"},\"status\":{\"succeeded\":1}}}");
        });
        // 只返回 PodList（没有 watch 事件）：老实现只 watch 会一直等不到 Pod
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"metadata\":{\"resourceVersion\":\"7\"},\"items\":["
                        + "{\"metadata\":{\"name\":\"" + pod + "\",\"resourceVersion\":\"6\"},"
                        + "\"status\":{\"phase\":\"Running\"}}]}"));
        server.createContext("/api/v1/namespaces/default/pods/" + pod + "/log", exchange -> {
            byte[] body = "from list\n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
            logsServed.countDown();
        });
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(10);
            RecordingLogStore store = new RecordingLogStore();
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, store);
            BatchRun run = new BatchRun("run-k8s3", "show", "--job show", BatchRunStatus.QUEUED, null,
                    Instant.now(), null, null, null, "已排队");
            CompletableFuture<String> result = new CompletableFuture<>();
            executor.start(run, (r, status, code, elapsed, message) -> result.complete(status.name()));

            assertEquals("SUCCEEDED", result.get(10, TimeUnit.SECONDS));
            awaitLine(store, "from list");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 终态回调前先等Pod日志落库() throws Exception {
        String pod = "lake-run-k8s5-abcde";
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        // 终态立即下发，不等日志接口：验证终态写库会等日志线程读完
        server.createContext(prefix + "/lake-run-k8s5", exchange -> sendNdjson(exchange,
                "{\"type\":\"MODIFIED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s5\",\"resourceVersion\":\"2\"},\"status\":{\"succeeded\":1}}}"));
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"metadata\":{\"resourceVersion\":\"7\"},\"items\":["
                        + "{\"metadata\":{\"name\":\"" + pod + "\",\"resourceVersion\":\"6\"},"
                        + "\"status\":{\"phase\":\"Running\"}}]}"));
        server.createContext("/api/v1/namespaces/default/pods/" + pod + "/log", exchange -> {
            // chunked 响应：写完一行后停 300ms 再 EOF，模拟终态先到、最后一批日志稍后落库
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write("final line\n".getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            RecordingLogStore store = new RecordingLogStore();
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, store);
            BatchRun run = new BatchRun("run-k8s5", "show", "--job show", BatchRunStatus.QUEUED, null,
                    Instant.now(), null, null, null, "已排队");
            CompletableFuture<List<String>> atCallback = new CompletableFuture<>();
            executor.start(run, (r, status, code, elapsed, message) ->
                    atCallback.complete(List.copyOf(store.lines)));

            List<String> lines = atCallback.get(10, TimeUnit.SECONDS);
            assertTrue(lines.contains("final line"), "终态回调前日志必须先落库，实际: " + lines);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 停机时给仍在watch的Job落ABORTED() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        // 不给终态事件：模拟服务重启时 K8s Job 还在跑；DELETE 后普通 GET 返回 404 表示已消失
        server.createContext(prefix + "/lake-run-k8s4", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            String query = exchange.getRequestURI().getQuery();
            if (query == null || !query.contains("watch=true")) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            sendNdjson(exchange,
                    "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s4\",\"resourceVersion\":\"1\"},\"status\":{}}}");
        });
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"metadata\":{\"resourceVersion\":\"1\"},\"items\":[]}"));
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, new RecordingLogStore());
            BatchRun run = new BatchRun("run-k8s4", "show", "--job show", BatchRunStatus.RUNNING, null,
                    Instant.now(), null, null, null, "执行中");
            AtomicInteger callbacks = new AtomicInteger();
            AtomicReference<BatchRunStatus> status = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);
            executor.start(run, (ignoredRun, resultStatus, exitCode, elapsed, message) -> {
                callbacks.incrementAndGet();
                status.set(resultStatus);
                done.countDown();
            });
            Thread.sleep(300);

            executor.shutdown();
            assertTrue(done.await(5, TimeUnit.SECONDS), "停机必须立即落终态，不等对账");
            assertEquals(BatchRunStatus.ABORTED, status.get());
            Thread.sleep(400);
            assertEquals(1, callbacks.get(), "watch 线程不能重复回调");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void cancel删除Job失败必须返回false且不落终态() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        AtomicInteger deleteStatus = new AtomicInteger(500);
        server.createContext(prefix, exchange -> {
            int code = "DELETE".equals(exchange.getRequestMethod()) ? deleteStatus.get() : 201;
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        // DELETE 成功后轮询确认 Job 已消失：GET 返回 404
        server.createContext(prefix + "/lake-run-k8s6", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                int code = deleteStatus.get();
                byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(code, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, new RecordingLogStore());
            BatchRun run = new BatchRun("run-k8s6", "show", "--job show", BatchRunStatus.RUNNING, null,
                    Instant.now().minusSeconds(5), null, null, null, "执行中");
            AtomicInteger callbacks = new AtomicInteger();
            JobOutcomeListener listener = (ignoredRun, status, code, elapsed, message) -> callbacks.incrementAndGet();

            assertFalse(executor.cancel(run, "lake-run-k8s6", listener), "DELETE 失败不能返回已停");
            assertEquals(0, callbacks.get(), "删除失败不能落 ABORTED 假终态");

            deleteStatus.set(200);
            assertTrue(executor.cancel(run, "lake-run-k8s6", listener), "2xx 视为已删除");
            assertEquals(1, callbacks.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 停机时删除Job失败不落ABORTED且保留RUNNING() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext(prefix + "/lake-run-k8s7", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                byte[] body = "{\"message\":\"boom\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(500, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            sendNdjson(exchange,
                    "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s7\",\"resourceVersion\":\"1\"},\"status\":{}}}");
        });
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"metadata\":{\"resourceVersion\":\"1\"},\"items\":[]}"));
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, new RecordingLogStore());
            BatchRun run = new BatchRun("run-k8s7", "show", "--job show", BatchRunStatus.RUNNING, null,
                    Instant.now(), null, null, null, "执行中");
            AtomicInteger callbacks = new AtomicInteger();
            executor.start(run, (ignoredRun, resultStatus, exitCode, elapsed, message) -> callbacks.incrementAndGet());
            Thread.sleep(300);

            executor.shutdown();
            Thread.sleep(400);
            assertEquals(0, callbacks.get(), "删除 Job 失败不能落 ABORTED 假终态");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 等待超时且删除Job失败保留RUNNING并停止心跳() throws Exception {
        AtomicInteger deletes = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix, exchange -> {
            String method = exchange.getRequestMethod();
            if ("DELETE".equals(method)) {
                deletes.incrementAndGet();
                byte[] body = "{\"message\":\"boom\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(500, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            if ("POST".equals(method) && prefix.equals(exchange.getRequestURI().getPath())) {
                byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(201, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            sendNdjson(exchange,
                    "{\"type\":\"ADDED\",\"object\":{\"metadata\":{\"name\":\"lake-run-k8s8\",\"resourceVersion\":\"1\"},\"status\":{}}}");
        });
        server.createContext("/api/v1/namespaces/default/pods", exchange -> sendNdjson(exchange,
                "{\"metadata\":{\"resourceVersion\":\"1\"},\"items\":[]}"));
        server.start();
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(1);
            KubernetesJobExecutor executor = new KubernetesJobExecutor(properties, new RecordingLogStore());
            BatchRun run = new BatchRun("run-k8s8", "show", "--job show", BatchRunStatus.RUNNING, null,
                    Instant.now(), null, null, null, "执行中");
            AtomicInteger callbacks = new AtomicInteger();
            CountDownLatch untracked = new CountDownLatch(1);
            executor.start(run, new JobOutcomeListener() {
                @Override
                public void completed(BatchRun ignoredRun, BatchRunStatus status, Integer exitCode,
                                      long elapsedMs, String message) {
                    callbacks.incrementAndGet();
                }

                @Override
                public void untrack(BatchRun ignoredRun) {
                    untracked.countDown();
                }
            });

            assertTrue(untracked.await(5, TimeUnit.SECONDS),
                    "超时且删除失败必须停止心跳交对账接管，而不是落 TIMEOUT 终态");
            assertTrue(deletes.get() > 0, "超时后应先尝试删除 K8s Job");
            assertEquals(0, callbacks.get(), "删除失败不能落 TIMEOUT 终态释放租约");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 快速取消遇到卡死删除时不阻塞调度器() throws Exception {
        AtomicInteger deletes = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String prefix = "/apis/batch/v1/namespaces/default/jobs";
        server.createContext(prefix + "/lake-run-k8s9", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                deletes.incrementAndGet();
                byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
                return;
            }
            // DELETE 返回 2xx 但 GET 永远 200：模拟 finalizer 卡住、Job 一直不消失
            byte[] body = "{\"kind\":\"Job\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        KubernetesJobExecutor executor = null;
        try {
            LakeProperties properties = new LakeProperties();
            properties.getBatch().getKubernetes().setApiUrl("http://127.0.0.1:" + server.getAddress().getPort());
            properties.getBatch().getKubernetes().setTimeoutSeconds(30);
            executor = new KubernetesJobExecutor(properties, new RecordingLogStore());
            BatchRun run = new BatchRun("run-k8s9", "show", "--job show", BatchRunStatus.RUNNING, null,
                    Instant.now().minusSeconds(5), null, null, null, "执行中");
            AtomicInteger callbacks = new AtomicInteger();
            JobOutcomeListener listener = (ignoredRun, status, code, elapsed, message) -> callbacks.incrementAndGet();

            long firstStart = System.nanoTime();
            assertFalse(executor.cancelQuick(run, "lake-run-k8s9", listener),
                    "Job 未确认消失不能返回已停");
            long firstMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - firstStart);
            assertTrue(firstMs < 5_000, "调度路径快速取消不能同步等满 30s，实际 " + firstMs + "ms");

            long secondStart = System.nanoTime();
            assertFalse(executor.cancelQuick(run, "lake-run-k8s9", listener));
            long secondMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - secondStart);
            assertTrue(secondMs < 1_000, "后台确认未完成时再次快速取消应立即返回，实际 " + secondMs + "ms");
            assertTrue(deletes.get() >= 1, "应已发起过删除");
            assertEquals(0, callbacks.get(), "未确认消失不能落 ABORTED 终态");
        } finally {
            if (executor != null) {
                executor.shutdown();
            }
            server.stop(0);
        }
    }

    @Test
    void jobJson会转义命令里的引号() {
        LakeProperties.Batch.Kubernetes conf = new LakeProperties().getBatch().getKubernetes();
        BatchRun run = new BatchRun("run-x", "init", "/bin/sh -c \"echo \\\"hi\\\"\"", BatchRunStatus.QUEUED, null,
                Instant.now(), null, null, null, "已排队");
        String json = KubernetesJobExecutor.jobJson(run, "lake-run-x", conf);
        // 命令里的引号被转义，不会破坏 JSON 结构
        assertTrue(json.contains("\"backoffLimit\":0"));
        assertTrue(json.contains("BATCH_RUN_ID"));
        assertTrue(json.contains("\"lake-job\":\"lake-run-x\""), json);
        assertTrue(!json.contains("echo \"hi\""), json);
    }

    /** 假 K8s watch 接口：按行返回 NDJSON 事件，读到流结束即为本次 watch 结束 */
    private static void sendNdjson(HttpExchange exchange, String... lines) throws IOException {
        byte[] body = (String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private static void awaitLine(RecordingLogStore store, String expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            if (store.lines.contains(expected)) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("没有收到日志行: " + expected + "，实际: " + store.lines);
    }

    /** 只记录日志行，够验证搬运是否发生 */
    private static final class RecordingLogStore implements LogStore {
        private final List<String> lines = new CopyOnWriteArrayList<>();

        @Override
        public void append(String runId, List<String> batch) {
            lines.addAll(batch);
        }

        @Override
        public List<LogLine> tail(String runId, int lines) {
            return List.of();
        }

        @Override
        public List<LogLine> since(
                String runId,
                long afterSeq,
                int limit) {
            return List.of();
        }

        @Override
        public int purge(Instant before) {
            return 0;
        }
    }
}
