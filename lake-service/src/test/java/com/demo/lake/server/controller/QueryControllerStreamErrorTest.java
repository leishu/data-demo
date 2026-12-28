package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.filter.RequestIdFilter;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.service.LakeMetrics;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.observability.store.AuditTextStore;
import com.demo.lake.server.query.model.QueryEvent;
import com.demo.lake.server.query.service.QueryQuotaExceededException;
import com.demo.lake.server.query.service.QueryService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SSE 端点：第一个事件发出前失败要保留真实 HTTP 状态码（交给统一异常处理），
 * 已经发过事件后响应已提交，只能降级成一条 error 事件。
 */
class QueryControllerStreamErrorTest {

    private static QueryController controller(Flux<QueryEvent> events) {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public Flux<QueryEvent> streamQueryWithQuota(
                    String client,
                    String sql,
                    Integer maxRows) {
                return events;
            }
        };
        LakeProperties properties = new LakeProperties();
        return new QueryController(queryService, new AuditService(new AuditBuffer()),
                new AuditTextStore(properties, null, new SimpleMeterRegistry()),
                new LakeMetrics(new SimpleMeterRegistry()), PlatformConfig.load(), properties,
                Schedulers.immediate(), ExportTestSupport.noApproval());
    }

    private static MockServerWebExchange exchange() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/query/stream").build());
        exchange.getAttributes().put(RequestIdFilter.ATTRIBUTE_REQUEST_ID, "trace-sse");
        return exchange;
    }

    @Test
    void 首个事件前失败时把异常抛给统一异常处理() {
        QueryController controller = controller(Flux.error(new QueryQuotaExceededException("太频繁")));

        assertThrows(QueryQuotaExceededException.class,
                () -> controller.queryStream(new QueryController.QueryRequest("select 1", 10), null, null, exchange())
                        .blockLast());
    }

    @Test
    void 已发出事件后失败降级为error事件() {
        QueryController controller = controller(Flux.concat(
                Flux.just(new QueryEvent.Meta(List.of())),
                Flux.error(new QueryQuotaExceededException("太频繁"))));

        List<ServerSentEvent<QueryEvent>> events = controller
                .queryStream(new QueryController.QueryRequest("select 1", 10), null, null, exchange())
                .collectList().block();

        assertEquals(2, events.size());
        assertInstanceOf(QueryEvent.Meta.class, events.getFirst().data());
        QueryEvent.Error error = assertInstanceOf(QueryEvent.Error.class, events.get(1).data());
        assertEquals("QUOTA_EXCEEDED", error.code());
        assertEquals(429, error.status());
        assertEquals("trace-sse", error.traceId());
        assertTrue(error.details().isEmpty());
    }
}
