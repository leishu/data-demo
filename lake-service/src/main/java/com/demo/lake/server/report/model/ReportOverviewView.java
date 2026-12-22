package com.demo.lake.server.report.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

/** 经营报表聚合响应：一次请求返回 KPI、趋势、Top5、品类结构与每日明细 */
public record ReportOverviewView(
        LocalDate from,
        LocalDate to,
        LocalDate previousFrom,
        LocalDate previousTo,
        Integer rangeDays,
        LocalDate latestDt,
        String dataUpdatedAt,
        Long dataLagDays,
        String currency,
        KpisView kpis,
        List<TrendItem> trend,
        List<MerchantRankItem> topMerchants,
        List<CategoryShareItem> categories,
        CategoryOtherView categoryOther,
        List<DailyItem> daily) {

    public record KpisView(
            MoneyKpiView gmv,
            MoneyKpiView netRevenue,
            OrdersKpiView orders,
            RefundRateKpiView refundRate) {
    }

    public record MoneyKpiView(
            String value,
            String dailyAvg,
            String previous,
            BigDecimal deltaRatio) {
    }

    public record OrdersKpiView(
            Long value,
            String dailyAvg,
            Long previous,
            BigDecimal deltaRatio,
            Long buyerVisits,
            String buyerVisitsDailyAvg) {
    }

    public record RefundRateKpiView(
            BigDecimal value,
            BigDecimal previous,
            BigDecimal deltaPp) {
    }

    public record TrendItem(
            LocalDate dt,
            String gmv,
            String netRevenue,
            BigDecimal refundRate) {
    }

    public record MerchantRankItem(
            String merchantId,
            String gmv,
            BigDecimal share) {
    }

    public record CategoryShareItem(
            String category,
            String gmv,
            BigDecimal share) {
    }

    public record CategoryOtherView(
            String gmv,
            BigDecimal share) {
    }

    public record DailyItem(
            LocalDate dt,
            String gmv,
            String netRevenue,
            Long orders,
            Long buyerVisits,
            BigDecimal refundRate) {
    }
}
