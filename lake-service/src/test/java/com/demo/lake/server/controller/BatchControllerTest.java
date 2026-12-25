package com.demo.lake.server.controller;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.BatchInsightsView;
import com.demo.lake.server.batch.model.DependencyGraphView;
import com.demo.lake.server.batch.model.RunsView;
import com.demo.lake.server.batch.service.BatchInsightsService;
import com.demo.lake.server.batch.service.DependencyGraphService;
import com.demo.lake.server.exception.ApiExceptionHandler;
import com.demo.lake.server.batch.service.BatchJobService;
import com.demo.lake.server.batch.service.JobDispatcher;
import com.demo.lake.server.observability.model.AuditContext;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.scheduler.Schedulers;

import java.security.Principal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchControllerTest {

    private static final RunsView VIEW = new RunsView(List.of(),
            new RunsView.History(RunsView.History.Status.OK, null, "ops.batch_runs"));

    @Test
    void IfNoneMatch按标准比较实体标签() {
        String etag = "\"" + BatchJobService.version(VIEW) + "\"";
        assertTrue(BatchController.isNotModified(etag, etag));
        assertTrue(BatchController.isNotModified("\"other\", " + etag, etag));
        assertTrue(BatchController.isNotModified(" \t" + etag + " , \"other\"", etag));
        assertTrue(BatchController.isNotModified("*", etag));
        assertTrue(BatchController.isNotModified("W/\"other\", " + etag, etag));

        // 弱标签必须强比较不命中；子串、空值和畸形头都不能误判成 304
        assertFalse(BatchController.isNotModified("W/" + etag, etag));
        assertFalse(BatchController.isNotModified("\"abcdef\"", "\"abc\""));
        assertFalse(BatchController.isNotModified("\"other\"", etag));
        assertFalse(BatchController.isNotModified("garbage " + etag, etag));
        assertFalse(BatchController.isNotModified("\"unclosed", etag));
        assertFalse(BatchController.isNotModified("", etag));
        assertFalse(BatchController.isNotModified(null, etag));
    }

    @Test
    void 运行列表命中才返回304且带上当前ETag() {
        String etag = "\"" + BatchJobService.version(VIEW) + "\"";
        // 只覆盖 list()：其余依赖与本用例无关，传 null 即可
        BatchJobService service = new BatchJobService(null, null, null, null, null, null, null, null, null, null,
                Schedulers.immediate()) {
            @Override
            public RunsView list(int limit, LocalDate logicalDate) {
                return VIEW;
            }
        };
        BatchController controller = new BatchController(service, null, null, null, null, null, null, Schedulers.immediate());

        ResponseEntity<RunsView> notModified = controller.runs(
                new BatchController.RunsRequest(20, null), etag).block();
        assertEquals(HttpStatus.NOT_MODIFIED, notModified.getStatusCode());
        assertEquals(etag, notModified.getHeaders().getETag());
        assertNull(notModified.getBody(), "304 不能带旧列表，否则缓存会拿到过期数据");

        ResponseEntity<RunsView> ok = controller.runs(
                new BatchController.RunsRequest(20, null), "W/" + etag).block();
        assertEquals(HttpStatus.OK, ok.getStatusCode());
        assertEquals(VIEW, ok.getBody());
    }

    @Test
    void 运行列表把逻辑日透传给服务层() {
        AtomicReference<LocalDate> askedDate = new AtomicReference<>();
        BatchJobService service = new BatchJobService(null, null, null, null, null, null, null, null, null, null,
                Schedulers.immediate()) {
            @Override
            public RunsView list(int limit, LocalDate logicalDate) {
                askedDate.set(logicalDate);
                return VIEW;
            }
        };
        BatchController controller = new BatchController(service, null, null, null, null, null, null, Schedulers.immediate());

        controller.runs(new BatchController.RunsRequest(20, LocalDate.parse("2026-12-08")), null).block();
        assertEquals(LocalDate.parse("2026-12-08"), askedDate.get(), "date 查询参数必须交给服务层过滤，不能被控制器吞掉");
    }

    @Test
    void 取消接口把runId与操作者交给调度器并返回终态() {
        BatchRun aborted = new BatchRun("run-1", "init", "--job init", BatchRunStatus.ABORTED, null,
                Instant.now(), Instant.now(), 100L, null, "用户取消作业");
        JobDispatcher dispatcher = new JobDispatcher(null, null, null, null, null, null, null, null, null, null) {
            @Override
            public BatchRun cancel(
                    String id,
                    String actor,
                    AuditContext auditContext) {
                assertEquals("run-1", id);
                assertEquals("alice", actor);
                return aborted;
            }
        };
        BatchController controller = new BatchController(null, null, null, null, null, dispatcher, null, Schedulers.immediate());
        Principal principal = () -> "alice";
        ResponseEntity<BatchRun> response = controller.cancel("run-1", principal, null).block();
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(aborted, response.getBody());
    }

    @Test
    void 提交接口把操作者与审计上下文透传给服务层() {
        AtomicReference<String> askedActor = new AtomicReference<>();
        BatchJobService service = new BatchJobService(null, null, null, null, null, null, null, null, null, null,
                Schedulers.immediate()) {
            @Override
            public BatchRun submit(
                    String job,
                    String idempotencyKey,
                    LocalDate logicalDateRaw,
                    String runKindHeader,
                    String actor,
                    AuditContext auditContext) {
                askedActor.set(actor);
                return new BatchRun("run-2", job, "--job " + job, BatchRunStatus.QUEUED, null,
                        Instant.now(), null, null, null, "已排队");
            }
        };
        BatchController controller = new BatchController(service, null, null, null, null, null, null, Schedulers.immediate());
        Principal principal = () -> "alice";
        controller.submit("init", new BatchController.SubmitRequest(null, null, null), principal, null).block();
        assertEquals("alice", askedActor.get(), "提交作业的审计 actor 必须是真实用户，不是 batch-service");
    }

    @Test
    void 看板days非整数返回CLIENT_BAD_REQUEST而非法日期返回BATCH_KEY_INVALID() {
        BatchController controller = new BatchController(null, null, null, null, null, null, null,
                Schedulers.immediate());
        WebTestClient client = WebTestClient.bindToController(controller)
                .controllerAdvice(new ApiExceptionHandler())
                .build();

        client.get().uri("/api/batch/insights?days=abc")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(java.util.Map.class)
                .consumeWith(result -> assertEquals("CLIENT_BAD_REQUEST",
                        result.getResponseBody().get("code")));

        client.get().uri("/api/batch/dependency-graph?date=2026-13-99")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(java.util.Map.class)
                .consumeWith(result -> assertEquals("BATCH_KEY_INVALID",
                        result.getResponseBody().get("code")));
    }

    @Test
    void 依赖图接口把逻辑日透传给服务层() {
        AtomicReference<LocalDate> askedDate = new AtomicReference<>();
        DependencyGraphService graphService = new DependencyGraphService(null, null, null) {
            @Override
            public DependencyGraphView graph(LocalDate logicalDateRaw) {
                askedDate.set(logicalDateRaw);
                return new DependencyGraphView(logicalDateRaw, List.of(), List.of(), List.of(), List.of(), List.of());
            }
        };
        BatchController controller = new BatchController(null, null, graphService, null, null, null, null,
                Schedulers.immediate());
        LocalDate date = LocalDate.parse("2026-12-24");
        DependencyGraphView view = controller.dependencyGraph(date).block();
        assertEquals(date, askedDate.get());
        assertEquals(date, view.logicalDate());
    }

    @Test
    void 看板接口把窗口天数透传给服务层() {
        AtomicReference<Integer> askedDays = new AtomicReference<>();
        BatchInsightsService insightsService = new BatchInsightsService(null, null) {
            @Override
            public BatchInsightsView insights(Integer daysRaw) {
                askedDays.set(daysRaw);
                return new BatchInsightsView(7, LocalDate.parse("2026-12-18"), LocalDate.parse("2026-12-24"),
                        Instant.now(), 0, 0, 0, null, null, null, 0, 0, 0, 0, 0, List.of(), List.of());
            }
        };
        BatchController controller = new BatchController(null, null, null, insightsService, null, null, null,
                Schedulers.immediate());
        controller.insights(30).block();
        assertEquals(30, askedDays.get());
    }
}
