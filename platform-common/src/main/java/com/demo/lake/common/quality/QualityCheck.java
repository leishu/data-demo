package com.demo.lake.common.quality;

/**
 * 一个质量检查项：名字 / 中文名 / 级别 / 口径范围 / 来源表 / 阈值 / 模板资源。
 *
 * <p>与语义层、作业名一样是跨模块契约：作业侧按它执行 SQL，服务端按它解释结果与选行，
 * 单测保证每个登记的模板都能渲染、阈值只有这一处事实源。</p>
 *
 * @param name         检查名（唯一）
 * @param label        中文展示名
 * @param severity     级别：ERROR 阻断作业，WARN 只记录
 * @param scope        口径范围：DAY 逐日 / FULL_TABLE 全表只跑一次
 * @param source       bronze / silver / gold：定位快照取哪张表（跨层检查取更下游一侧）
 * @param resource     classpath 下 sql/quality/ 的模板路径
 * @param table        湖表全名（bronze_orders / silver_orders / gold_daily_revenue）：
 *                     查资产责任人用精确表名，不能用层名猜表
 * @param threshold    允许上限（observed 越大越差，observed &gt; threshold 即失败）；
 *                     模板里用 {@code ${threshold}} 注入，不允许再写死字面量
 * @param lookbackDays 1 = 单日；2 = 两日窗口（当日 + 前一日，用于相邻天对比）
 */
public record QualityCheck(String name, String label, QualitySeverity severity, QualityScope scope,
                           String source, String resource, String table, double threshold,
                           int lookbackDays) {

    public QualityCheck {
        if (lookbackDays < 1) {
            throw new IllegalArgumentException("lookbackDays 必须 >= 1: " + name);
        }
        if (threshold < 0) {
            throw new IllegalArgumentException("threshold 不能为负: " + name);
        }
    }
}
