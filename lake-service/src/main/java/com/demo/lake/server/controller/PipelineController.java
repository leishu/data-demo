package com.demo.lake.server.controller;

import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.service.PipelineCalendarService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

/** 数据到达与处理监控（P0-3 只读接口；不触发作业）。 */
@RestController
@RequestMapping("/api/pipeline")
@RequiredArgsConstructor
@Tag(name = "管道日历", description = "日期 × 层数据到达与处理状态；需要 QUERY 角色")
public class PipelineController {

    private final PipelineCalendarService calendarService;
    private final Scheduler blocking;

    @Operation(summary = "到达与处理日历", description = """
            返回 LANDING/ODS/DWD/ADS 四层逐日状态、KPI、对账与运行/DQ 信号。
            from/to 为 YYYY-MM-DD，默认近 14 个业务日；最大跨度 92 天；
            axis=BIZ_DATE（默认）|ARRIVAL_DATE；days[] 始终按业务日返回。
            """)
    @GetMapping("/calendar")
    public Mono<PipelineCalendarView> calendar(
            @Parameter(description = "起始业务日 YYYY-MM-DD；缺省=to-13") @RequestParam(required = false) String from,
            @Parameter(description = "结束业务日 YYYY-MM-DD；缺省=UTC 今天") @RequestParam(required = false) String to,
            @Parameter(description = "源名；缺省取 lake.batch.ingest-source 目录名") @RequestParam(required = false)
            String source,
            @Parameter(description = "KPI 归集口径 BIZ_DATE | ARRIVAL_DATE") @RequestParam(required = false) String axis) {
        return Mono.fromCallable(() -> calendarService.calendar(from, to, source, axis)).subscribeOn(blocking);
    }

    @Operation(summary = "单日详情", description = "四层完整字段 + runs + DQ + bronzeBatches + nextAction；只给文本不触发作业")
    @GetMapping("/days/{date}")
    public Mono<PipelineDayView> day(
            @Parameter(description = "业务日 YYYY-MM-DD") @PathVariable String date,
            @Parameter(description = "源名；缺省取 lake.batch.ingest-source 目录名") @RequestParam(required = false)
            String source) {
        return Mono.fromCallable(() -> calendarService.day(date, source)).subscribeOn(blocking);
    }
}
