package com.demo.lake.server.controller;

import com.demo.lake.server.pipeline.model.PipelineAlertListView;
import com.demo.lake.server.pipeline.model.PipelineAlertView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.service.PipelineAlertService;
import com.demo.lake.server.pipeline.service.PipelineCalendarService;
import com.demo.lake.server.security.ApiPrincipal;
import com.demo.lake.server.support.ClientIdentity;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.Principal;
import java.time.LocalDate;
import java.util.List;

/** 数据到达与处理监控（P0-3 只读接口；不触发作业）。 */
@RestController
@RequestMapping("/api/pipeline")
@RequiredArgsConstructor
@Tag(name = "管道日历", description = "日期 × 层数据到达与处理状态；需要 QUERY 角色")
public class PipelineController {

    private final PipelineCalendarService calendarService;
    private final PipelineAlertService alertService;
    private final Scheduler blocking;

    /** 告警历史查询体：窗口 + 状态筛选；只读。 */
    public record AlertQueryRequest(
            @Schema(description = "起始业务日 YYYY-MM-DD；缺省=to-(alert-window-days-1)")
            LocalDate from,
            @Schema(description = "结束业务日 YYYY-MM-DD；缺省=展示时区今天")
            LocalDate to,
            @Schema(description = "源名；缺省取 lake.batch.ingest-source 目录名")
            String source,
            @Schema(description = "状态筛选 OPEN | ACKED | RESOLVED；省略返回全部")
            String status,
            @Schema(description = "最多返回条数，默认 50，上限 200")
            Integer limit) {
    }

    /** 日历查询的请求体：5 个业务参数收拢到一处；Principal 是容器注入，不进 body。 */
    public record CalendarRequest(
            @Schema(description = "起始业务日 YYYY-MM-DD；矩阵缺省=to-13，月历缺省=to 所在月 1 日")
            LocalDate from,
            @Schema(description = "结束业务日 YYYY-MM-DD；缺省=展示时区今天（默认北京时间）")
            LocalDate to,
            @Schema(description = "源名；缺省取 lake.batch.ingest-source 目录名")
            String source,
            @Schema(description = "KPI 归集口径 BIZ_DATE | ARRIVAL_DATE")
            String axis,
            @Schema(description = "渲染视图 MATRIX | CALENDAR；省略按角色默认")
            String view) {
    }

    @Operation(summary = "到达与处理日历", description = """
            返回 LANDING/ODS/DWD/ADS 四层逐日状态、KPI、对账与运行/DQ 信号。
            from/to 为 YYYY-MM-DD，矩阵默认近 14 个业务日、月历默认今天所在的整月；最大跨度 92 天；
            axis=BIZ_DATE（默认）|ARRIVAL_DATE；days[] 始终按业务日返回。
            view=MATRIX（矩阵）|CALENDAR（月历）；省略时按调用方角色取默认：
            有 BATCH/OPS 角色默认矩阵（两种角色都有时矩阵优先，运维视角优先），
            仅 QUERY/ANALYST/AUDITOR 默认月历，无角色默认矩阵；非法值返回 400，不静默降级。
            calendar 块是 days[] 的按周重排（周一对齐、窗口外格子为 null），同一份事实两种排版。
            """)
    @PostMapping("/calendar")
    public Mono<PipelineCalendarView> calendar(
            @Parameter(description = "日历查询条件：起止业务日、源名、KPI 归集口径与渲染视图；可省略")
            @RequestBody(required = false)
            CalendarRequest request,
            @Parameter(hidden = true)
            Principal principal) {
        CalendarRequest body = request == null
                ? new CalendarRequest(null, null, null, null, null) : request;
        List<String> roles = principal instanceof ApiPrincipal api ? api.roles() : List.of();
        return Mono.fromCallable(() -> calendarService.calendar(
                        body.from(), body.to(), body.source(), body.axis(), body.view(), roles))
                .subscribeOn(blocking);
    }

    @Operation(summary = "单日详情", description = "四层完整字段 + runs + DQ + bronzeBatches + nextAction；只给文本不触发作业")
    @GetMapping("/days/{date}")
    public Mono<PipelineDayView> day(
            @Parameter(description = "业务日 YYYY-MM-DD")
            @PathVariable
            LocalDate date,
            @Parameter(description = "源名；缺省取 lake.batch.ingest-source 目录名")
            @RequestParam(required = false)
            String source) {
        return Mono.fromCallable(() -> calendarService.day(date, source)).subscribeOn(blocking);
    }

    @Operation(summary = "告警历史", description = """
            SLA 超时 / 缺数 / 作业失败 / DQ ERROR / 未扫描提醒转成的告警事件历史。
            只读查询；后台周期评估生成事件，手动立即评估见 /api/pipeline/alerts/evaluate。
            """)
    @PostMapping("/alerts")
    public Mono<PipelineAlertListView> alerts(
            @Parameter(description = "查询条件：窗口、源名、状态与条数；可省略")
            @RequestBody(required = false)
            AlertQueryRequest request) {
        AlertQueryRequest body = request == null
                ? new AlertQueryRequest(null, null, null, null, null) : request;
        return Mono.fromCallable(() -> alertService.list(
                        body.from(), body.to(), body.source(), body.status(), body.limit()))
                .subscribeOn(blocking);
    }

    @Operation(summary = "立即评估告警", description = "立即按当前监控事实评估一次告警事件并返回最新列表；需要 BATCH 角色。")
    @PostMapping("/alerts/evaluate")
    public Mono<PipelineAlertListView> evaluateAlerts() {
        return Mono.fromCallable(() -> alertService.evaluateAndList(null, null, null, null, 50))
                .subscribeOn(blocking);
    }

    @Operation(summary = "确认告警", description = "OPEN → ACKED，记录确认人与时刻；已确认/已消解幂等返回；需要 BATCH 角色。")
    @PostMapping("/alerts/{id}/ack")
    public Mono<PipelineAlertView> ackAlert(
            @Parameter(description = "告警事件 ID")
            @PathVariable
            String id,
            @Parameter(hidden = true)
            Principal principal) {
        String actor = ClientIdentity.actor(principal);
        return Mono.fromCallable(() -> alertService.ack(id, actor)).subscribeOn(blocking);
    }
}
