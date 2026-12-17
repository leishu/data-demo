package com.demo.lake.common.quality;

import com.demo.lake.common.catalog.LakeTables;
import com.demo.lake.common.sql.SqlResources;
import lombok.experimental.UtilityClass;

import java.util.List;

/**
 * 质量检查项注册表：所有检查只在这里登记，作业执行、结果展示、阈值与口径共用这一份。
 *
 * <p>阈值是 {@code observed > threshold} 里的上限，模板用 {@code ${threshold}} 渲染，
 * 不再在 SQL 里写死字面量（{@code QualityContractGuardTest} 守卫）。</p>
 */
@UtilityClass
public final class QualityChecks {

    /** ODS 纯追加，重投必然叠重复行；只观测不阻断，阈值等真实投递规律确认 */
    public static final QualityCheck BRONZE_DUPLICATE_RATE = new QualityCheck(
            "bronze_duplicate_rate", "bronze 重复率", QualitySeverity.WARN, QualityScope.DAY,
            "bronze", SqlResources.QUALITY_BRONZE_DUPLICATE_RATE, LakeTables.BRONZE_ORDERS, 0.2, 1);
    public static final QualityCheck SILVER_UNIQUE = new QualityCheck(
            "silver_unique", "订单号唯一性", QualitySeverity.ERROR, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_UNIQUE, LakeTables.SILVER_ORDERS, 0.0, 1);
    public static final QualityCheck SILVER_NOT_NULL = new QualityCheck(
            "silver_not_null", "关键字段非空", QualitySeverity.ERROR, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_NOT_NULL, LakeTables.SILVER_ORDERS, 0.0, 1);
    public static final QualityCheck SILVER_AMOUNT_RANGE = new QualityCheck(
            "silver_amount_range", "订单金额范围", QualitySeverity.ERROR, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_AMOUNT_RANGE, LakeTables.SILVER_ORDERS, 0.0, 1);
    public static final QualityCheck GOLD_REFUND_RATE = new QualityCheck(
            "gold_refund_rate", "退款率 0~1", QualitySeverity.ERROR, QualityScope.DAY,
            "gold", SqlResources.QUALITY_GOLD_REFUND_RATE, LakeTables.GOLD_DAILY_REVENUE, 1.0, 1);
    public static final QualityCheck GOLD_NET_REVENUE = new QualityCheck(
            "gold_net_revenue", "净收入一致性", QualitySeverity.ERROR, QualityScope.DAY,
            "gold", SqlResources.QUALITY_GOLD_NET_REVENUE, LakeTables.GOLD_DAILY_REVENUE, 0.01, 1);
    /** 相邻天比值无法按单日拆：全表口径，逐日模式只跑一次（logical_date=NULL） */
    public static final QualityCheck GOLD_ROW_COUNT = new QualityCheck(
            "gold_row_count", "行数波动(相邻天)", QualitySeverity.WARN, QualityScope.FULL_TABLE,
            "gold", SqlResources.QUALITY_GOLD_ROW_COUNT, LakeTables.GOLD_DAILY_REVENUE, 2.0, 1);

    /**
     * 跨层行数对账：bronze 的<b>去重订单数</b> vs silver 行数。
     *
     * <p>不能拿 bronze 原始行数当分子：ODS 纯追加，一次合法重投会把同日行数整倍叠加
     * （见 {@link #BRONZE_DUPLICATE_RATE}），那样会把「上游重投」误报成「少数据」。
     * 阈值 1.2 = 允许 20% 以内的偏差（迟到/在途），超过即认为漏收敛或越权写入。</p>
     */
    public static final QualityCheck SILVER_BRONZE_RECONCILE = new QualityCheck(
            "silver_bronze_reconcile", "bronze↔silver 行数对账", QualitySeverity.ERROR, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_BRONZE_RECONCILE, LakeTables.SILVER_ORDERS, 1.2, 1);
    /**
     * 跨层金额对账：silver（dt=D 且非 CANCELLED）金额合计 vs gold.gmv。
     * 两侧口径必须逐字对齐（见模板注释），否则 CANCELLED 会变成恒定非零差额。
     */
    public static final QualityCheck SILVER_GOLD_RECONCILE = new QualityCheck(
            "silver_gold_reconcile", "silver↔gold 金额对账", QualitySeverity.ERROR, QualityScope.DAY,
            "gold", SqlResources.QUALITY_SILVER_GOLD_RECONCILE, LakeTables.GOLD_DAILY_REVENUE, 0.001, 1);
    /** status 是封闭三态：新值一定是 bug 或契约破坏，ERROR 阻断 */
    public static final QualityCheck SILVER_STATUS_DOMAIN = new QualityCheck(
            "silver_status_domain", "订单状态值域", QualitySeverity.ERROR, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_STATUS_DOMAIN, LakeTables.SILVER_ORDERS, 0.0, 1);
    /** 品类/币种会随业务合法增长：先 WARN 观察，别把新增品类变成停整条链路 */
    public static final QualityCheck SILVER_LOOKUP_DOMAIN = new QualityCheck(
            "silver_lookup_domain", "品类/币种值域", QualitySeverity.WARN, QualityScope.DAY,
            "silver", SqlResources.QUALITY_SILVER_LOOKUP_DOMAIN, LakeTables.SILVER_ORDERS, 0.0, 1);
    /** 单商户 gmv 占比相对前一日的最大倍数：分布本来会变，先 WARN 观察 */
    public static final QualityCheck GOLD_SHARE_ANOMALY = new QualityCheck(
            "gold_share_anomaly", "单商户占比突变", QualitySeverity.WARN, QualityScope.DAY,
            "gold", SqlResources.QUALITY_GOLD_SHARE_ANOMALY, LakeTables.GOLD_DAILY_REVENUE, 3.0, 2);

    public static final List<QualityCheck> ALL = List.of(
            BRONZE_DUPLICATE_RATE, SILVER_UNIQUE, SILVER_NOT_NULL, SILVER_AMOUNT_RANGE,
            GOLD_REFUND_RATE, GOLD_NET_REVENUE, GOLD_ROW_COUNT,
            SILVER_BRONZE_RECONCILE, SILVER_GOLD_RECONCILE, SILVER_STATUS_DOMAIN,
            SILVER_LOOKUP_DOMAIN, GOLD_SHARE_ANOMALY);

    public static QualityCheck get(String name) {
        for (QualityCheck check : ALL) {
            if (check.name().equals(name)) {
                return check;
            }
        }
        return null;
    }
}
