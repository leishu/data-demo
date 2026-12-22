package com.demo.lake.common.semantic;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** 指标目录契约：五个指标的来源、中文名与描述在这里锁死，防止口径文案漂移 */
class SemanticCatalogTest {

    private static final String GOLD_SOURCE = "gold_daily_revenue";

    @Test
    void 五个指标来源都锁定为gold_daily_revenue() {
        Set<String> names = SemanticCatalog.METRICS.stream()
                .map(MetricDefinition::getName)
                .collect(Collectors.toSet());
        assertEquals(Set.of("gmv", "orders", "buyers", "net_revenue", "refund_rate"), names);
        for (MetricDefinition metric : SemanticCatalog.METRICS) {
            assertEquals(GOLD_SOURCE, metric.getSource(), metric.getName() + " 的来源表被改动");
        }
    }

    @Test
    void 指标中文名与描述锁定() {
        Map<String, String> labels = SemanticCatalog.METRICS.stream()
                .collect(Collectors.toMap(MetricDefinition::getName, MetricDefinition::getLabel));
        Map<String, String> descriptions = SemanticCatalog.METRICS.stream()
                .collect(Collectors.toMap(MetricDefinition::getName, MetricDefinition::getDescription));

        assertEquals(Map.of(
                "gmv", "成交总额",
                "orders", "有效订单数",
                "buyers", "下单人次",
                "net_revenue", "净收入",
                "refund_rate", "退款率"), labels);
        assertEquals(Map.of(
                "gmv", "有效订单的 GMV 之和",
                "orders", "计入口径的订单数之和",
                "buyers", "按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数）",
                "net_revenue", "GMV 扣掉退款后的金额之和",
                "refund_rate", "退款金额 / GMV"), descriptions);
    }

    @Test
    void buyers保持不变且明确说明跨分组为人次() {
        MetricDefinition buyers = SemanticCatalog.get("buyers");
        assertNotNull(buyers);
        assertEquals("下单人次", buyers.getLabel());
        assertEquals("SUM(buyer_cnt)", buyers.getMeasure());
        assertEquals(List.of("dt", "merchant_id", "category", "channel"), buyers.getDimensions());
    }
}
