package com.demo.lake.server.query.model;

import java.util.List;

/** 报表内部一条待执行业务 SQL：SQL 文本 + 按顺序绑定的参数列表 */
public record ReportSqlEntry(String sql, List<Object> params) {

    public ReportSqlEntry {
        params = params == null ? List.of() : List.copyOf(params);
    }

    public ReportSqlEntry(
            String sql,
            Object... params) {
        this(sql, params == null ? List.of() : List.of(params));
    }

    public Object[] paramsArray() {
        return params.toArray();
    }
}
