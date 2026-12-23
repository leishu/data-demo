package com.demo.lake.common.sql;

/**
 * 参数化查询模板的单个参数定义（白名单）。
 *
 * <p>只有在这里声明的参数名才允许出现在模板 SQL 的 {@code ${name}} 占位符里，
 * 调用方只能传这些变量的值，不能传任意 SQL 片段。当前所有模板参数均为必填；
 * NUMBER 类型可通过 {@link #minValue()} / {@link #maxValue()} 声明闭区间范围。</p>
 */
public record QueryTemplateParam(
        String name,
        String label,
        QueryTemplateParamType type,
        String example,
        String description,
        Long minValue,
        Long maxValue) {

    /** 无范围限制（DATE / STRING 或不限范围的 NUMBER） */
    public QueryTemplateParam(
            String name,
            String label,
            QueryTemplateParamType type,
            String example,
            String description) {
        this(name, label, type, example, description, null, null);
    }
}
