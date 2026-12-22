package com.demo.lake.common.semantic;

import com.demo.lake.common.catalog.LakeTables;
import lombok.experimental.UtilityClass;

import java.util.List;

/** 指标目录：所有口径只在这里维护，服务与 UI 都从它读取 */
@UtilityClass
public final class SemanticCatalog {

    private static final List<String> GOLD_DIMENSIONS = List.of("dt", "merchant_id", "category", "channel");

    public static final List<MetricDefinition> METRICS = List.of(
            new MetricDefinition("gmv", "成交总额", "有效订单的 GMV 之和",
                    LakeTables.GOLD_DAILY_REVENUE, "SUM(gmv)", GOLD_DIMENSIONS),
            new MetricDefinition("orders", "有效订单数", "计入口径的订单数之和",
                    LakeTables.GOLD_DAILY_REVENUE, "SUM(order_cnt)", GOLD_DIMENSIONS),
            new MetricDefinition("buyers", "下单人次",
                    "按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数）",
                    LakeTables.GOLD_DAILY_REVENUE, "SUM(buyer_cnt)", GOLD_DIMENSIONS),
            new MetricDefinition("net_revenue", "净收入", "GMV 扣掉退款后的金额之和",
                    LakeTables.GOLD_DAILY_REVENUE, "SUM(net_revenue)", GOLD_DIMENSIONS),
            // 权威口径：sql/adhoc/01_daily_revenue.sql 的 refund_rate 须与此保持一致
            // （退款金额/GMV、nullif 防除零、返回比例 0~1），改动此处时请同步该脚本。
            new MetricDefinition("refund_rate", "退款率", "退款金额 / GMV",
                    LakeTables.GOLD_DAILY_REVENUE, "SUM(refund_amount) / NULLIF(SUM(gmv), 0)", GOLD_DIMENSIONS));

    public static MetricDefinition get(String name) {
        return METRICS.stream().filter(m -> m.getName().equals(name)).findFirst().orElse(null);
    }
}
