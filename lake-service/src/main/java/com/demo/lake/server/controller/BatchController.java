package com.demo.lake.server.controller;

import com.demo.lake.server.batch.model.BackfillBatchView;
import com.demo.lake.server.batch.model.BatchInsightsView;
import com.demo.lake.server.batch.model.DependencyGraphView;
import com.demo.lake.server.batch.model.BatchEvent;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.model.ReadinessView;
import com.demo.lake.server.batch.model.RunsView;
import com.demo.lake.server.batch.service.BackfillBatchService;
import com.demo.lake.server.batch.service.BatchInsightsService;
import com.demo.lake.server.batch.service.BatchJobService;
import com.demo.lake.server.batch.service.DependencyGraphService;
import com.demo.lake.server.batch.service.BatchWatcher;
import com.demo.lake.server.batch.service.JobDispatcher;
import com.demo.lake.server.batch.service.ReadinessService;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.Principal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;

/** 批作业编排接口 */
@RestController
@RequestMapping("/api/batch")
@RequiredArgsConstructor
@Tag(name = "批作业编排", description = "触发 Spark 批作业、查看运行记录与日志。查看需 QUERY，触发需 BATCH 角色")
public class BatchController {

    private final BatchJobService jobService;
    private final BackfillBatchService backfillBatchService;
    private final DependencyGraphService dependencyGraphService;
    private final BatchInsightsService insightsService;
    private final BatchWatcher watcher;
    private final JobDispatcher dispatcher;
    private final ReadinessService readinessService;
    private final Scheduler blocking;

    public record RunDetailView(
            @Schema(description = "运行记录（状态、时间、耗时、日志路径等）")
            BatchRun run,
            @Schema(description = "日志尾部若干行")
            List<String> tail) {
    }

    /** 提交批作业的请求体：业务参数收拢到一处，与路径参数 job 分开。 */
    public record SubmitRequest(
            @Schema(description = "幂等键；重复提交同一键返回同一条运行记录")
            String idempotencyKey,
            @Schema(description = "逻辑日 YYYY-MM-DD，默认 UTC 今天")
            LocalDate logicalDate,
            @Schema(description = "运行类型 daily（默认）/ backfill")
            String runKind) {
    }

    /** 运行列表查询的请求体；If-None-Match 是协议头，不属于业务参数，仍走 @RequestHeader。 */
    public record RunsRequest(
            @Schema(description = "最多返回多少条，默认 20")
            Integer limit,
            @Schema(description = "只看该逻辑日的运行，YYYY-MM-DD；不传返回最近的所有运行")
            LocalDate date) {
    }

    /** 回填批次请求体：作业 + 逻辑日区间 + 可选批次键。 */
    public record BackfillBatchRequest(
            @Schema(description = "作业名（白名单且非 cliOnly）")
            String job,
            @Schema(description = "起始逻辑日 YYYY-MM-DD")
            LocalDate from,
            @Schema(description = "结束逻辑日 YYYY-MM-DD，跨度与监控窗口同为最多 92 天")
            LocalDate to,
            @Schema(description = "批次键，可省略；省略按 job/from/to 生成")
            String batchKey) {
    }

    /** runs 请求体缺省值：limit 默认 20，date 可为 null。 */
    private static RunsRequest runsRequestOrDefault(RunsRequest request) {
        return request == null ? new RunsRequest(null, null) : request;
    }

    @Operation(summary = "触发批作业", description = """
            202 表示作业已排队；进度看 /api/batch/runs/{id}/events（SSE）或 /api/batch/runs/{id}。
            job 必须在白名单内。
            同一逻辑日能跑几次由作业的运行语义决定：只读/审计类（show、quality 等）可以重复提交，
            每次都新增一条运行记录；业务写入类（ingest、transform 等）同一天只有一条，
            重复提交返回原记录，失败时原地重排。
            请求体带 logicalDate（逻辑日，默认 UTC 今天）与 runKind（daily/backfill），可省略。
            需要 BATCH 角色。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "202", description = "作业已接受并排队，返回体含 runId"),
            @ApiResponse(responseCode = "400", description = "BATCH_JOB_UNKNOWN / BATCH_KEY_INVALID：作业名或幂等键不合法"),
            @ApiResponse(responseCode = "403", description = "BATCH_DISABLED：批作业编排已关闭"),
            @ApiResponse(responseCode = "409", description = "BATCH_NOT_READY：前置条件未满足"),
            @ApiResponse(responseCode = "429", description = "BATCH_QUEUE_FULL：排队作业已达上限"),
            @ApiResponse(responseCode = "503", description = "BATCH_STATE_DB_UNAVAILABLE：运行状态库不可用")
    })
    @PostMapping("/{job}")
    public Mono<ResponseEntity<BatchRun>> submit(
            @Parameter(description = "作业名（白名单：init / ingest / transform / maintain / show 等）", example = "ingest")
            @PathVariable
            String job,
            @Parameter(description = "提交参数：幂等键、逻辑日与运行类型；可省略，省略等同各字段为 null")
            @RequestBody(required = false)
            SubmitRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        SubmitRequest body = request == null ? new SubmitRequest(null, null, null) : request;
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        // 建日志目录 + 写运行状态都是阻塞动作，扔到 blocking 调度器上
        return Mono.fromCallable(() -> jobService.submit(job, body.idempotencyKey(), body.logicalDate(),
                        body.runKind(), actor, auditContext))
                .subscribeOn(blocking)
                .map(run -> ResponseEntity.status(HttpStatus.ACCEPTED).body(run));
    }

    @Operation(summary = "创建回填批次", description = """
            按 lake.batch.dependencies 把目标作业的前置依赖展开成完整作业链（如选 quality 会连带
            ingest、transform），再按逻辑日为主序、DAG 拓扑序为内序逐日逐作业提交 runKind=backfill。
            某一天/某一步被拒记录在批次明细的 REJECTED 行，不阻断其他日期与作业。需要 BATCH 角色。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "回填批次已创建并逐日提交，返回批次进度"),
            @ApiResponse(responseCode = "400", description = "BATCH_JOB_UNKNOWN / BATCH_KEY_INVALID"),
            @ApiResponse(responseCode = "403", description = "BATCH_DISABLED：批作业编排已关闭"),
            @ApiResponse(responseCode = "503", description = "BATCH_STATE_DB_UNAVAILABLE：状态库不可用")
    })
    @PostMapping("/backfill-batches")
    public Mono<BackfillBatchView> createBackfillBatch(
            @Parameter(description = "回填批次参数：作业、起止逻辑日与可选批次键")
            @RequestBody
            BackfillBatchRequest request,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        return Mono.fromCallable(() -> backfillBatchService.create(
                        request.job(), request.from(), request.to(), request.batchKey(),
                        actor, auditContext))
                .subscribeOn(blocking);
    }

    @Operation(summary = "回填批次列表", description = "按创建时间倒序返回批次与逐日逐作业运行进度；需要 QUERY 角色")
    @GetMapping("/backfill-batches")
    public Mono<BackfillBatchView.ListView> backfillBatches(
            @Parameter(description = "最多返回多少个批次，默认 20")
            @RequestParam(defaultValue = "20")
            int limit) {
        return Mono.fromCallable(() -> backfillBatchService.list(limit)).subscribeOn(blocking);
    }

    @Operation(summary = "回填批次列表流（SSE）", description = """
            event:batches 推完整批次列表（内容不变不重复推），每 10s 一条注释心跳；
            页面不必手动点刷新即可跟随批次进度。需要 QUERY 角色。
            """)
    @GetMapping(value = "/backfill-batches/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<BackfillBatchView.ListView>> backfillBatchEvents(
            @Parameter(description = "最多返回多少个批次，默认 20")
            @RequestParam(defaultValue = "20")
            int limit) {
        return backfillBatchService.streamList(limit)
                .map(view -> ServerSentEvent.builder(view)
                        .event("batches").id(BackfillBatchService.version(view)).build())
                .mergeWith(Flux.interval(Duration.ofSeconds(10))
                        .map(tick -> ServerSentEvent.<BackfillBatchView.ListView>builder().comment("ping").build()));
    }

    @Operation(summary = "调度依赖图", description = """
            只读聚合：可见作业节点、依赖边（lake.batch.dependencies）与闸门/管道租约汇总，
            再叠加该逻辑日的最新运行与「是否成功过」。date 省略按 UTC 今天。需要 QUERY 角色。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "返回依赖图"),
            @ApiResponse(responseCode = "400", description = "BATCH_KEY_INVALID：日期不是 YYYY-MM-DD")
    })
    @GetMapping("/dependency-graph")
    public Mono<DependencyGraphView> dependencyGraph(
            @Parameter(description = "逻辑日 YYYY-MM-DD，默认 UTC 今天")
            @RequestParam(required = false)
            LocalDate date) {
        return Mono.fromCallable(() -> dependencyGraphService.graph(date)).subscribeOn(blocking);
    }

    @Operation(summary = "作业耗时与成功率", description = """
            按 UTC 逻辑日闭区间窗口聚合状态库里的终态运行：成功率、平均耗时、P95、失败分级与按作业统计；
            days 默认 7、夹到 1..90（越界不报错）。只读，需要 QUERY 角色。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "返回聚合结果"),
            @ApiResponse(responseCode = "400", description = "CLIENT_BAD_REQUEST：days 不是整数")
    })
    @GetMapping("/insights")
    public Mono<BatchInsightsView> insights(
            @Parameter(description = "统计窗口天数，默认 7，最大 90")
            @RequestParam(defaultValue = "7")
            int days) {
        return Mono.fromCallable(() -> insightsService.insights(days)).subscribeOn(blocking);
    }

    @Operation(summary = "运行记录列表", description = """
            状态库 lake_batch.batch_runs ∪ ops.batch_runs 历史（按 id 合并，库内记录优先）。
            请求体带 date 时只返回该逻辑日的运行；带 If-None-Match 头时未变化返回 304
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "运行记录列表"),
            @ApiResponse(responseCode = "400", description = "BATCH_KEY_INVALID：date 不是 YYYY-MM-DD")
    })
    @PostMapping("/runs")
    public Mono<ResponseEntity<RunsView>> runs(
            @Parameter(description = "查询条件：条数上限与逻辑日；可省略，省略等同各字段为 null")
            @RequestBody(required = false)
            RunsRequest request,
            @Parameter(description = "上次响应的 ETag；内容未变则返回 304")
            @RequestHeader(value = "If-None-Match", required = false)
            String ifNoneMatch) {
        RunsRequest body = runsRequestOrDefault(request);
        int limit = body.limit() == null ? 20 : body.limit();
        return Mono.fromCallable(() -> jobService.list(limit, body.date())).subscribeOn(blocking).map(view -> {
            String etag = "\"" + BatchJobService.version(view) + "\"";
            if (isNotModified(ifNoneMatch, etag)) {
                return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
            }
            return ResponseEntity.ok().eTag(etag).body(view);
        });
    }

    /**
     * If-None-Match 的匹配（RFC 9110）：逗号分隔的实体标签列表，强比较——弱标签 {@code W/} 不算命中，
     * {@code *} 表示当前任意表示。不能用 {@code contains} 子串匹配：标签列表或较短的标签会被误判成
     * 304，多标签页 / 代理缓存下的前端就会一直拿旧的运行列表。
     */
    static boolean isNotModified(String ifNoneMatch, String etag) {
        if (ifNoneMatch == null || ifNoneMatch.isBlank()) {
            return false;
        }
        int i = 0;
        while (i < ifNoneMatch.length()) {
            char ch = ifNoneMatch.charAt(i);
            if (ch == ' ' || ch == '\t' || ch == ',') {
                i++;
                continue;
            }
            if (ch == '*') {
                return true;
            }
            boolean weak = ifNoneMatch.startsWith("W/", i);
            if (weak) {
                i += 2;
            }
            if (i >= ifNoneMatch.length() || ifNoneMatch.charAt(i) != '"') {
                return false; // 请求头不合法时宁可回 200，绝不误判 304
            }
            int end = ifNoneMatch.indexOf('"', i + 1);
            if (end < 0) {
                return false;
            }
            if (!weak && ifNoneMatch.substring(i, end + 1).equals(etag)) {
                return true;
            }
            i = end + 1;
        }
        return false;
    }

    @Operation(summary = "取消作业", description = """
            排队中直接落 ABORTED；运行中先落 ABORTED 再停执行器（本地进程 SIGKILL / K8s Job 删除），
            已终态的记录幂等返回。需要 BATCH 角色。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "已取消，返回中止后的运行记录"),
            @ApiResponse(responseCode = "404", description = "BATCH_RUN_NOT_FOUND：运行记录不存在"),
            @ApiResponse(responseCode = "409", description = "BATCH_CANCEL_CONFLICT：本地执行器无法跨实例停止进程，拒绝取消")
    })
    @PostMapping("/runs/{id}/cancel")
    public Mono<ResponseEntity<BatchRun>> cancel(
            @Parameter(description = "runId")
            @PathVariable
            String id,
            @Parameter(hidden = true)
            Principal principal,
            @Parameter(hidden = true)
            ServerWebExchange exchange) {
        String actor = ClientIdentity.actor(principal);
        AuditContext auditContext = AuditContext.of(exchange);
        // 查找状态库 + 调执行器都是阻塞动作
        return Mono.fromCallable(() -> ResponseEntity.ok(dispatcher.cancel(id, actor, auditContext)))
                .subscribeOn(blocking);
    }

    @Operation(summary = "运行列表流（SSE）", description = """
            event:runs 推完整列表（内容不变不重复推），每 10s 一条注释心跳；
            配合 fetch 流携带 Authorization 头，页面不必每 6s 轮询。
            """)
    @GetMapping(value = "/runs/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<RunsView>> runEvents(
            @Parameter(description = "最多返回多少条，默认 20")
            @RequestParam(defaultValue = "20")
            int limit) {
        return jobService.streamList(limit)
                .map(view -> ServerSentEvent.builder(view)
                        .event("runs").id(BatchJobService.version(view)).build())
                .mergeWith(Flux.interval(Duration.ofSeconds(10))
                        .map(tick -> ServerSentEvent.<RunsView>builder().comment("ping").build()));
    }

    @Operation(summary = "运行详情", description = "运行状态 + 日志尾部若干行")
    @GetMapping("/runs/{id}")
    public Mono<RunDetailView> detail(
            @Parameter(description = "runId")
            @PathVariable
            String id,
            @Parameter(description = "日志尾部行数，默认 40")
            @RequestParam(defaultValue = "40")
            int tail) {
        // 日志尾部要读文件，同样别在事件循环上做
        return Mono.fromCallable(() -> new RunDetailView(jobService.get(id), jobService.tail(id, tail)))
                .subscribeOn(blocking);
    }

    @Operation(summary = "数据就绪信号", description = """
            查指定作业在某逻辑日的数据就绪信号。
            ready=false 时 reasons 带原因（STALE / NOT_READY 等）。
            查询引擎不可用时返回 503（fail closed）。
            """)
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "返回就绪信号"),
            @ApiResponse(responseCode = "503", description = "QUERY_ENGINE_UNAVAILABLE：查询引擎不可用")
    })
    @GetMapping("/readiness/{job}")
    public Mono<ReadinessView> readiness(
            @Parameter(description = "作业名", example = "ingest")
            @PathVariable
            String job,
            @Parameter(description = "逻辑日 YYYY-MM-DD", example = "2026-12-08")
            @RequestParam
            LocalDate date) {
        return Mono.fromCallable(() -> readinessService.check(job, date))
                .subscribeOn(blocking);
    }

    @Operation(summary = "作业监控流（SSE）", description = """
            事件：status（状态变化）/ log（日志增量）/ ping（心跳）/ end（终态，随后关闭）。
            一条长连接顶掉轮询；tail 是首帧回放的历史日志行数。
            """)
    @GetMapping(value = "/runs/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<BatchEvent>> events(
            @Parameter(description = "runId")
            @PathVariable
            String id,
            @Parameter(description = "首帧回放的历史日志行数，默认 80")
            @RequestParam(defaultValue = "80")
            int tail) {
        return watcher.watch(id, tail)
                .map(ev -> ServerSentEvent.builder(ev).event(ev.type()).build());
    }
}
