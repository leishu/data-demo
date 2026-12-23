package com.demo.lake.common.sql;

/** 模板参数类型：决定参数值如何安全渲染成 SQL 字面量。 */
public enum QueryTemplateParamType {
    /** 业务日期，渲染为 DATE 'yyyy-MM-dd' */
    DATE,
    /** 字符串，单引号转义后渲染为 '...' */
    STRING,
    /** 整数，按数字字面量渲染 */
    NUMBER
}
