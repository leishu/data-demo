package com.demo.lake.common.sql;

import java.util.List;

/**
 * 参数化查询模板定义：登记自 {@code sql/adhoc/} 脚本的可复用只读查询。
 *
 * <p>模板 SQL 资源里的 {@code ${catalog}} / {@code ${database}} 由服务端按配置注入，
 * 其余占位符必须在 {@link #params()} 里声明；渲染结果仍会过只读守卫并走同一条查询链路。</p>
 */
public record QueryTemplate(
        String id,
        String name,
        String description,
        String sourceFile,
        String sqlResource,
        List<QueryTemplateParam> params) {
}
