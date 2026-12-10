package com.demo.lake.server.batch.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.model.ReadinessView;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;

import java.sql.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** 就绪查询必须走 ? 绑定，并且按 source 过滤，不能靠日期字符串拼 SQL。 */
class ReadinessServiceTest {

    @Test
    void 日期与source都走绑定参数() {
        AtomicReference<Object[]> captured = new AtomicReference<>();
        ReadinessService service = service(captured, props -> props.getBatch().setIngestSource("/data/orders"));

        ReadinessView view = service.check("ingest", "2026-12-01");

        assertFalse(view.ready());
        assertEquals("orders", view.source());
        Object[] params = captured.get();
        assertEquals("orders", params[0], "必须按 source 过滤，不能任何源都命中");
        assertEquals(Date.valueOf("2026-12-01"), params[1], "日期必须是绑定参数而不是拼进 SQL");
    }

    @Test
    void 非法日期直接拒绝() {
        ReadinessService service = service(new AtomicReference<>(), props -> { });
        assertThrows(ApiException.class,
                () -> service.check("ingest", "2026-12-01' OR true --"));
    }

    @Test
    void 显式作业到源的映射优先于ingest源目录() {
        AtomicReference<Object[]> captured = new AtomicReference<>();
        ReadinessService service = service(captured, props -> {
            props.getBatch().setIngestSource("/data/orders");
            props.getBatch().getReadinessSources().put("transform", "orders_archive");
        });

        ReadinessView view = service.check("transform", "2026-12-01");

        assertEquals("orders_archive", view.source());
        assertEquals("orders_archive", captured.get()[0]);
    }

    private static ReadinessService service(
            AtomicReference<Object[]> captured,
            java.util.function.Consumer<LakeProperties> configure) {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                captured.set(params);
                return new QueryResult(List.of(), List.of(), 0, false, 0, null);
            }
        };
        LakeProperties properties = new LakeProperties();
        configure.accept(properties);
        return new ReadinessService(queryService, PlatformConfig.load(), properties);
    }
}
