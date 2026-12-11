package com.demo.lake.common.catalog;

import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlResources;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;
import lombok.experimental.UtilityClass;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 入湖写入 SQL：语句文本外置在 {@code sql/ingest/}，这里只负责绑定表名与显式列清单。
 *
 * <p>列清单由调用方（IngestJob）按「源 schema ∩ bronze schema」生成，必须显式列出——
 * bronze 被上游自动加列后，依赖完整 schema 的 {@code INSERT *} 会直接挂。</p>
 */
@UtilityClass
public final class IngestSql {

    /**
     * bronze 追加写入。
     *
     * @param columns     已按字面转义的列名，如 {@code `order_id`}
     * @param expressions 与 columns 一一对应的取值表达式
     */
    public static String insertBronze(
            PlatformConfig platformConfig,
            List<String> columns,
            List<String> expressions) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        vars.put("columns", String.join(", ", columns));
        vars.put("expressions", String.join(", ", expressions));
        List<String> statements = SqlScript.split(
                SqlTemplate.renderResource(SqlResources.INGEST_BRONZE_INSERT, vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("入湖 INSERT 模板应只有一条语句: " + SqlResources.INGEST_BRONZE_INSERT);
        }
        return SqlScript.stripComments(statements.get(0)).trim();
    }

    /**
     * 入湖账：按 {@code source_dt}（上游落地日）汇总 bronze，含行数、批次号数、去重订单数与最后写入批次。
     *
     * <p>这是「这一天入湖了没有、入了几批」的唯一口径：CLI 收尾打印与后续的链路视图共用它，
     * 不允许各自再拼一份 count(*)，否则同一天在两处会得出不同结论。</p>
     */
    public static String bronzeSourceDtAccounting(PlatformConfig platformConfig) {
        Map<String, String> vars = new LinkedHashMap<>(LakeTables.baseVars(platformConfig));
        vars.put("bronze_table", TableRef.of(platformConfig, LakeTables.BRONZE_ORDERS).fqn());
        List<String> statements = SqlScript.split(SqlTemplate.renderResource(
                SqlResources.INGEST_BRONZE_SOURCE_DT_ACCOUNTING, vars));
        if (statements.size() != 1) {
            throw new IllegalStateException("入湖账模板应只有一条语句: "
                    + SqlResources.INGEST_BRONZE_SOURCE_DT_ACCOUNTING);
        }
        return SqlScript.stripComments(statements.get(0)).trim();
    }
}
