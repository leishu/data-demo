package com.demo.lake.server.batch.service;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.model.ReadinessView;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.model.QueryResult;
import com.demo.lake.server.query.service.QueryService;
import org.junit.jupiter.api.Test;

import java.sql.Date;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 就绪查询必须走 ? 绑定，并且按 source 过滤，不能靠日期字符串拼 SQL。 */
class ReadinessServiceTest {

    @Test
    void 日期与source都走绑定参数() {
        AtomicReference<Object[]> captured = new AtomicReference<>();
        ReadinessService service = service(captured, props -> props.getBatch().setIngestSource("/data/orders"));

        ReadinessView view = service.check("ingest", LocalDate.parse("2026-12-01"));

        assertFalse(view.ready());
        assertEquals("orders", view.source());
        Object[] params = captured.get();
        assertEquals("orders", params[0], "必须按 source 过滤，不能任何源都命中");
        assertEquals(Date.valueOf("2026-12-01"), params[1], "日期必须是绑定参数而不是拼进 SQL");
    }

    @Test
    void 日期是LocalDate入参不再有字符串注入面() {
        // check 只接受 LocalDate，"2026-12-01' OR true --" 这类字符串无法进入 service；
        // 非法字符串的拒绝由请求绑定层 ApiDates 负责，见 ApiDatesTest。
        ReadinessService service = service(new AtomicReference<>(), props -> { });
        assertDoesNotThrow(() -> service.check("ingest", LocalDate.parse("2026-12-01")));
    }

    @Test
    void 显式作业到源的映射优先于ingest源目录() {
        AtomicReference<Object[]> captured = new AtomicReference<>();
        ReadinessService service = service(captured, props -> {
            props.getBatch().setIngestSource("/data/orders");
            props.getBatch().getReadinessSources().put("transform", "orders_archive");
        });

        ReadinessView view = service.check("transform", LocalDate.parse("2026-12-01"));

        assertEquals("orders_archive", view.source());
        assertEquals("orders_archive", captured.get()[0]);
    }

    @Test
    void checked_ms为空的GATE行按过期处理() {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                return new QueryResult(List.of(), List.of(List.of("true", "READY", "", "orders")),
                        1, false, 0, null);
            }
        };
        ReadinessService service = new ReadinessService(queryService, PlatformConfig.load(), new LakeProperties());

        ReadinessView view = service.check("ingest", LocalDate.parse("2026-12-01"));

        assertFalse(view.ready(), "缺少 checked_ms 的信号不能永不过期");
        assertTrue(view.reasons().getFirst().contains("STALE"), view.reasons().toString());
    }

    @Test
    void 闸门查询只看GATE行并兼容迁移前的NULL() {
        // §5.3：INVENTORY 行只数了文件、ready=true，比 GATE 行新；闸门若不加 check_kind 过滤，
        // 一次 readiness-scan 就会让闸门跳过 schema 校验直接放行。这条断言挡的就是删除该条件。
        AtomicReference<String> capturedSql = new AtomicReference<>();
        ReadinessService service = service(new AtomicReference<>(), capturedSql, props -> { });

        service.check("ingest", LocalDate.parse("2026-12-01"));

        String sql = capturedSql.get();
        assertTrue(sql.contains("check_kind = 'GATE'"), sql);
        assertTrue(sql.contains("check_kind IS NULL"), "V10 之前的历史行 check_kind 为 NULL，必须兼容: " + sql);
    }

    private static ReadinessService service(
            AtomicReference<Object[]> captured,
            java.util.function.Consumer<LakeProperties> configure) {
        return service(captured, new AtomicReference<>(), configure);
    }

    private static ReadinessService service(
            AtomicReference<Object[]> captured,
            AtomicReference<String> capturedSql,
            java.util.function.Consumer<LakeProperties> configure) {
        QueryService queryService = new QueryService(null, null, null, null, null, null) {
            @Override
            public QueryResult executeQuiet(
                    String sql,
                    Integer maxRows,
                    Object... params) {
                captured.set(params);
                capturedSql.set(sql);
                return new QueryResult(List.of(), List.of(), 0, false, 0, null);
            }
        };
        LakeProperties properties = new LakeProperties();
        configure.accept(properties);
        return new ReadinessService(queryService, PlatformConfig.load(), properties);
    }
}
