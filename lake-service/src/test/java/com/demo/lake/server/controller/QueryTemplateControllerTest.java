package com.demo.lake.server.controller;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.query.service.InvalidQueryException;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 参数化模板接口：目录、白名单渲染与非法输入拒绝。 */
class QueryTemplateControllerTest {

    private QueryTemplateController controller() {
        return new QueryTemplateController(PlatformConfig.load(), new LakeProperties());
    }

    @Test
    void 目录列出模板与参数白名单() {
        var templates = controller().templates().block();
        assertFalse(templates.isEmpty());
        assertTrue(templates.stream().anyMatch(template -> template.id().equals("daily_revenue")));
        assertTrue(templates.stream().anyMatch(template -> template.id().equals("channel_mix")
                && template.params().stream().anyMatch(param -> param.name().equals("merchant_id"))));
    }

    @Test
    void 渲染返回安全替换后的只读SQL() {
        PlatformConfig config = PlatformConfig.load();
        var view = controller().render(new QueryTemplateController.TemplateRenderRequest(
                "daily_revenue", Map.of("from", "2026-12-01", "to", "2026-12-07"))).block();
        assertTrue(view.sql().contains("DATE '2026-12-01'"));
        assertTrue(view.sql().contains("DATE '2026-12-07'"));
        assertFalse(config.catalogName().isEmpty());
        assertFalse(config.database().isEmpty());
        assertTrue(view.sql().contains(config.catalogName() + "." + config.database() + ".gold_daily_revenue"));
        assertTrue(view.sql().toUpperCase().startsWith("SELECT"));
    }

    @Test
    void 非法模板缺参与注入都返回400() {
        assertThrows(InvalidQueryException.class,
                () -> controller().render(new QueryTemplateController.TemplateRenderRequest(
                        "not_exists", Map.of())).block());
        assertThrows(InvalidQueryException.class,
                () -> controller().render(new QueryTemplateController.TemplateRenderRequest(
                        "daily_revenue", Map.of("from", "2026-12-01"))).block());
        assertThrows(InvalidQueryException.class,
                () -> controller().render(new QueryTemplateController.TemplateRenderRequest(
                        "daily_revenue", Map.of("from", "2026-13-99", "to", "2026-12-07"))).block());
        assertThrows(InvalidQueryException.class,
                () -> controller().render(new QueryTemplateController.TemplateRenderRequest(
                        "top_merchants", Map.of(
                                "from", "2026-12-01", "to", "2026-12-07", "limit", "0"))).block());
        // 含引号的字符串按字面量转义，不会变成额外语句；结果仍是一条只读查询
        var safe = controller().render(new QueryTemplateController.TemplateRenderRequest(
                "channel_mix", Map.of(
                        "from", "2026-12-01",
                        "to", "2026-12-07",
                        "merchant_id", "M001'; drop table x; --"))).block();
        assertTrue(safe.sql().contains("merchant_id = 'M001''; drop table x; --'"));
    }
}
