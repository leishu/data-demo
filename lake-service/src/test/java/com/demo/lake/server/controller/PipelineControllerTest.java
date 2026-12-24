package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.pipeline.model.PipelineCalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.CalendarView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.KpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.RangeKpiView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.ScanView;
import com.demo.lake.server.pipeline.model.PipelineCalendarView.TodayKpiView;
import com.demo.lake.server.pipeline.model.PipelineDayView;
import com.demo.lake.server.pipeline.model.PipelineView;
import com.demo.lake.server.pipeline.service.PipelineCalendarService;
import com.demo.lake.server.security.ApiPrincipal;
import org.junit.jupiter.api.Test;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.Method;
import java.security.Principal;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/** PipelineController 只做参数透传、blocking 卸载；口径校验在 Service。 */
class PipelineControllerTest {

    @Test
    void calendarPassesQueryParamsAndReturnsServiceView() {
        PipelineCalendarView view = calendarView();
        FakeCalendarService service = new FakeCalendarService(view, null);
        PipelineController controller = new PipelineController(service, null, Schedulers.immediate());

        PipelineCalendarView returned = controller.calendar(
                new PipelineController.CalendarRequest(
                        LocalDate.parse("2026-12-01"), LocalDate.parse("2026-12-11"),
                        "orders", "ARRIVAL_DATE", "CALENDAR"),
                null).block();

        assertSame(view, returned);
        assertEquals(LocalDate.parse("2026-12-01"), service.from);
        assertEquals(LocalDate.parse("2026-12-11"), service.to);
        assertEquals("orders", service.source);
        assertEquals("ARRIVAL_DATE", service.axis);
        assertEquals("CALENDAR", service.view);
    }

    @Test
    void calendarForwardsRolesForTheDefaultView() {
        FakeCalendarService service = new FakeCalendarService(calendarView(), null);
        PipelineController controller = new PipelineController(service, null, Schedulers.immediate());

        controller.calendar(
                null, new ApiPrincipal("viewer", List.of("QUERY"))).block();
        assertEquals(List.of("QUERY"), service.roles);
        assertNull(service.view, "没指定 view 时由 Service 按角色取默认");
    }

    @Test
    void calendarWithoutPrincipalFallsBackToNoRoles() {
        FakeCalendarService service = new FakeCalendarService(calendarView(), null);
        PipelineController controller = new PipelineController(service, null, Schedulers.immediate());

        controller.calendar(null, null).block();
        assertEquals(List.of(), service.roles);
    }

    @Test
    void dayPassesDateSourceAndReturnsDetail() {
        PipelineDayView view = dayView();
        FakeCalendarService service = new FakeCalendarService(null, view);
        PipelineController controller = new PipelineController(service, null, Schedulers.immediate());

        PipelineDayView returned = controller.day(LocalDate.parse("2026-12-01"), "orders").block();

        assertSame(view, returned);
        assertEquals(LocalDate.parse("2026-12-01"), service.date);
        assertEquals("orders", service.source);
    }

    @Test
    void calendarIsPostAndDayDetailIsGet() throws Exception {
        Method calendarMethod = PipelineController.class.getMethod(
                "calendar", PipelineController.CalendarRequest.class, Principal.class);
        PostMapping postMapping = calendarMethod.getAnnotation(PostMapping.class);
        assertNotNull(postMapping, "日历查询必须是 POST /api/pipeline/calendar");
        assertEquals("/calendar", postMapping.value()[0]);
        assertNull(calendarMethod.getAnnotation(GetMapping.class), "日历查询不能退回 GET");

        Method dayMethod = PipelineController.class.getMethod("day", LocalDate.class, String.class);
        GetMapping getMapping = dayMethod.getAnnotation(GetMapping.class);
        assertNotNull(getMapping, "单日详情必须是 GET /api/pipeline/days/{date}");
        assertEquals("/days/{date}", getMapping.value()[0]);
        assertNull(dayMethod.getAnnotation(PostMapping.class), "单日详情保持 GET");
    }

    private static PipelineCalendarView calendarView() {
        return new PipelineCalendarView(
                "orders",
                LocalDate.of(2026, 12, 1),
                LocalDate.of(2026, 12, 11),
                "2026-12-11T13:10:00Z",
                PipelineView.MATRIX,
                List.of(),
                new KpiView(
                        new TodayKpiView(0, 0, 0, null, "BYTES"),
                        new RangeKpiView(11, 0, 0, 0, 0, 0, 0, 0),
                        0,
                        new ScanView(null, true)),
                List.of(),
                new CalendarView(LocalDate.of(2026, 11, 30), LocalDate.of(2026, 12, 13), List.of()),
                List.of());
    }

    private static PipelineDayView dayView() {
        return new PipelineDayView(
                LocalDate.of(2026, 12, 1),
                "orders",
                List.of(),
                new PipelineCalendarView.LatencyView(null, null, null, null, null),
                List.of(),
                List.of(),
                List.of(),
                null,
                "无需操作",
                PipelineCalendarView.CompletionView.unknown(),
                List.of(),
                List.of(),
                false,
                false,
                null,
                List.of(),
                null);
    }

    /** 不连任何外部资源；只捕获 Controller 传入参数。 */
    private static final class FakeCalendarService extends PipelineCalendarService {
        private final PipelineCalendarView calendarView;
        private final PipelineDayView dayView;
        private LocalDate from;
        private LocalDate to;
        private String source;
        private String axis;
        private String view;
        private List<String> roles = List.of();
        private LocalDate date;

        FakeCalendarService(PipelineCalendarView calendarView, PipelineDayView dayView) {
            // 展示时区从 PlatformConfig 取（默认配置即可），其余依赖一律 null：这个假件不碰任何外部资源
            super(null, PlatformConfig.load(), null, null);
            this.calendarView = calendarView;
            this.dayView = dayView;
        }

        @Override
        public PipelineCalendarView calendar(
                LocalDate fromRaw,
                LocalDate toRaw,
                String sourceRaw,
                String axisRaw,
                String viewRaw,
                List<String> roleList) {
            this.from = fromRaw;
            this.to = toRaw;
            this.source = sourceRaw;
            this.axis = axisRaw;
            this.view = viewRaw;
            this.roles = roleList;
            return calendarView;
        }

        @Override
        public PipelineDayView day(LocalDate dateRaw, String sourceRaw) {
            this.date = dateRaw;
            this.source = sourceRaw;
            return dayView;
        }
    }
}
