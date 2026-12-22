package com.demo.lake.common.catalog;

import com.demo.lake.common.batch.LogicalDateRange;
import com.demo.lake.common.config.PlatformConfig;
import lombok.experimental.UtilityClass;
import com.demo.lake.common.sql.SqlResources;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 分层转换 SQL（Spark SQL / Iceberg 语法）。
 * 抽到 common 里，Spark 作业和单测共用同一份 SQL，避免"测试用的 SQL 和线上跑的不一样"。
 * SQL 文本在 classpath 的 {@code sql/transform/} 下，这里只负责绑定表名和天数。
 */
@UtilityClass
public final class TransformSql {

    /**
     * ODS -&gt; DWD：按 order_id 取最新事件做 upsert。
     * 只扫最近 days 个 UTC 自然日（含今天）的分区，靠 Iceberg 的分区裁剪控制扫描量。
     *
     * <p>窗口必须与 TransformJob 的写入记账窗口逐日对齐：{@code [today - (days - 1), today]}。
     * 上界 {@code < CURRENT_DATE() + INTERVAL 1 DAY}
     * 防止夹具里未来事件时间的数据被提前写进明天/后天的分区——那种写入不落在任何当天窗口内，
     * 既会被记账过滤掉，又会让那一天在真正到来前就「已有数据」。</p>
     */
    public static String mergeBronzeIntoSilver(PlatformConfig platformConfig, int days) {
        if (days <= 0) {
            throw new IllegalArgumentException("转换窗口天数必须为正数: " + days);
        }
        Map<String, String> vars = vars(platformConfig);
        vars.put("event_time_filter", "event_time >= CURRENT_DATE() - INTERVAL " + (days - 1)
                + " DAYS AND event_time < CURRENT_DATE() + INTERVAL 1 DAY");
        vars.put("matched_condition", newerEventOrContentCorrection());
        return one(SqlResources.TRANSFORM_MERGE, vars);
    }

    /**
     * 允许更新 target 的条件：
     * <ul>
     *   <li>事件时间更新（{@code s.event_time > t.event_time}）；</li>
     *   <li>同一 {@code event_time} 的内容纠正（重投改了 status/amount 等）：此时
     *       {@code ROW_NUMBER} 已按 {@code ingest_time DESC} 选出新行，不能再被严格的
     *       {@code >} 条件静默跳过；但内容完全相同的重复重投不更新，避免白刷 {@code updated_at}。</li>
     * </ul>
     */
    private static String newerEventOrContentCorrection() {
        return "s.event_time > t.event_time OR (s.event_time = t.event_time AND "
                + "NOT (t.user_id <=> s.user_id AND t.merchant_id <=> s.merchant_id "
                + "AND t.category <=> s.category AND t.amount <=> s.amount "
                + "AND t.currency <=> s.currency AND t.status <=> s.status))";
    }

    /**
     * 回填：只重算一个逻辑日。source 按 event_time 半开区间收窄，target 还要求同属该日，
     * 否则 MERGE 会把相邻日的行搬进回填分区，而相邻日的 gold 不会跟着重算。
     */
    public static String mergeBronzeIntoSilver(
            PlatformConfig platformConfig,
            LogicalDateRange range) {
        if (range == null) {
            throw new IllegalArgumentException("逻辑日范围不能为空");
        }
        Map<String, String> vars = vars(platformConfig);
        vars.put("event_time_filter", range.eventTimeFilter("event_time"));
        vars.put("matched_condition", "t.dt = " + range.startDateLiteral()
                + " AND (" + newerEventOrContentCorrection().trim() + ")");
        return one(SqlResources.TRANSFORM_MERGE, vars);
    }

    private static final String GOLD_COLUMNS =
            "  dt, merchant_id, category, channel, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue, updated_at";
    private static final String GOLD_COLUMNS_DAY =
            "  merchant_id, category, channel, order_cnt, buyer_cnt, gmv, refund_amount, net_revenue, updated_at";

    /**
     * DWD -&gt; ADS 日常：按天/商户/品类/渠道重算汇总。
     * 动态分区覆盖（SparkSession 固定 dynamic 模式）只替换 {@code SELECT} 读到的分区，
     * 所以这里的窗口不是性能优化而是**语义要求**：口径必须与 {@link #mergeBronzeIntoSilver} 一致。
     *
     * <p>为什么不能像早先那样只过滤 {@code status}：那会每天把全部分区重写一遍，
     * 而 {@code updated_at} 取的是同一次查询里的 {@code CURRENT_TIMESTAMP()}，一次运行内是常量，
     * 于是每个 dt 的 {@code max(updated_at)} 全等于本次运行时刻——页面上「完成时间」整列同值、
     * 「耗时＝完成−到达」对历史日被放大成重算时间。收窄到同一个 {@code days} 窗口后，
     * 窗口外的分区不再被触碰，其 {@code updated_at} 才真的是「这一天最后一次被处理」。</p>
     *
     * <p>注意：buyer_cnt 是 (dt, 商户, 品类, 渠道) 粒度下的去重用户数，跨行相加得到的是“人次”，
     * 不是全站去重买家数。渠道由 silver 的 user_id 哈希派生（demo 口径，见 silver_to_gold.sql）。</p>
     */
    public static String rebuildGold(PlatformConfig platformConfig, int days) {
        if (days <= 0) {
            throw new IllegalArgumentException("重算窗口天数必须为正数: " + days);
        }
        Map<String, String> vars = vars(platformConfig);
        vars.put("gold_partition", "");
        vars.put("gold_columns", GOLD_COLUMNS);
        vars.put("gold_select", "dt, merchant_id, category,");
        vars.put("gold_filter", "event_time >= CURRENT_DATE() - INTERVAL " + (days - 1)
                + " DAYS AND event_time < CURRENT_DATE() + INTERVAL 1 DAY "
                + "AND status <> 'CANCELLED'");
        return one(SqlResources.TRANSFORM_GOLD, vars);
    }

    /**
     * DWD -&gt; ADS 全量重算（不限窗口）：一次性重建与测试夹具专用，
     * **日常链路不要走这个入口**，否则又会把全部 dt 的 {@code updated_at} 刷成同一时刻。
     */
    public static String rebuildGold(PlatformConfig platformConfig) {
        Map<String, String> vars = vars(platformConfig);
        vars.put("gold_partition", "");
        vars.put("gold_columns", GOLD_COLUMNS);
        vars.put("gold_select", "dt, merchant_id, category,");
        vars.put("gold_filter", "status <> 'CANCELLED'");
        return one(SqlResources.TRANSFORM_GOLD, vars);
    }

    /**
     * 回填：只重算一个逻辑日。目标分区写进 {@code PARTITION (dt = D)}，正确性不再依赖会话开关；
     * {@code event_time} 半开区间让 silver 的 days(event_time) 分区裁剪生效。
     * 静态覆盖时 SELECT 不能带分区列，所以列清单与日常版本分开。
     */
    public static String rebuildGold(
            PlatformConfig platformConfig,
            LogicalDateRange range) {
        if (range == null) {
            throw new IllegalArgumentException("逻辑日范围不能为空");
        }
        Map<String, String> vars = vars(platformConfig);
        vars.put("gold_partition", " PARTITION (dt = " + range.startDateLiteral() + ")");
        vars.put("gold_columns", GOLD_COLUMNS_DAY);
        vars.put("gold_select", "merchant_id, category,");
        vars.put("gold_filter", range.eventTimeFilter("event_time") + " AND status <> 'CANCELLED'");
        return one(SqlResources.TRANSFORM_GOLD, vars);
    }

    /** 空日：动态分区覆盖不会产生分区，必须显式删掉旧的 D 分区。 */
    public static String deleteGoldDay(
            PlatformConfig platformConfig,
            LogicalDateRange range) {
        if (range == null) {
            throw new IllegalArgumentException("逻辑日范围不能为空");
        }
        Map<String, String> vars = vars(platformConfig);
        vars.put("gold_day", range.startDateLiteral());
        return one(SqlResources.TRANSFORM_DELETE_GOLD_DAY, vars);
    }

    private static Map<String, String> vars(PlatformConfig platformConfig) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("silver_table", TableRef.of(platformConfig, LakeTables.SILVER_ORDERS).fqn());
        vars.put("gold_table", TableRef.of(platformConfig, LakeTables.GOLD_DAILY_REVENUE).fqn());
        return vars;
    }

    private static String one(String resource, Map<String, String> vars) {
        List<String> statements = SqlScript.split(SqlTemplate.renderResource(resource, vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("转换 SQL 模板应只有一条语句: " + resource);
        }
        // 去掉模板头注释，返回纯 SQL：注释留在 .sql 文件里给人读，不进 spark.sql()
        return SqlScript.stripComments(statements.get(0)).trim();
    }
}
