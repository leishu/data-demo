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
}
