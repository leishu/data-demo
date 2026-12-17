package com.demo.lake.common.quality;

import lombok.experimental.UtilityClass;

import java.util.List;

/**
 * 域完整性契约：silver 表上「允许出现哪些取值」的唯一事实源。
 *
 * <p>先写常量而不是维表 join：demo 没有商户/品类维表，白名单已经能测出「值域外的数据」；
 * 真实上游接入字典或维表后，把检查模板换成 {@code LEFT JOIN dim_*}，这里降级为文档与守卫基线。</p>
 *
 * <p>三个字段的语气不同：{@code status} 是三态封闭枚举（新值一定是 bug，ERROR 阻断）；
 * {@code category} / {@code currency} 会随业务合法增长（先 WARN 观察，别把「新增一个品类」
 * 变成停整条链路）。所以两份白名单分别被两个检查项引用，不要合并。</p>
 */
@UtilityClass
public final class QualityDomainCatalog {

    /** 订单状态：PAID / REFUNDED / CANCELLED —— 封闭三态，值域外即 ERROR */
    public static final List<String> STATUS_VALUES = List.of("PAID", "REFUNDED", "CANCELLED");

    /** 品类：业务会合法增长，先 WARN 观察 */
    public static final List<String> CATEGORY_VALUES = List.of("3C", "FASHION", "GROCERY", "HOME", "BEAUTY");

    /** 币种：demo 只有 CNY，真源接入后按字典扩展 */
    public static final List<String> CURRENCY_VALUES = List.of("CNY");
}
