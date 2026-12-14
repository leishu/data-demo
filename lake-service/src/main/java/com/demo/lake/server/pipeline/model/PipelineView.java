package com.demo.lake.server.pipeline.model;

import java.util.List;

/**
 * 看板的两种渲染（§7.4 P2）：矩阵与月历。
 *
 * <p>同一份事实（`days[]`）的两种排版，不是两套口径：矩阵按天铺开阶段行，适合运维看「哪一步坏了」；
 * 月历按周对齐成月网格，适合业务看「这天能不能用」。切换只改窗口与排版，状态判定与 KPI 完全共用。</p>
 *
 * <p><b>默认视图按角色给</b>（P2）：有运维职责的角色（{@code BATCH} / {@code OPS}）默认矩阵，
 * 只读消费方（{@code QUERY} / {@code ANALYST} / {@code AUDITOR}）默认月历。没有任何角色时回退矩阵，
 * 与「接口默认近 14 个业务日」这条既有约定一致——不能因为拿不到角色就把默认窗口悄悄换成一个月。</p>
 */
public enum PipelineView {
    MATRIX,
    CALENDAR;

    /** 运维向角色：能触发作业或改服务行为，看的是「哪一步坏了」。 */
    private static final List<String> OPERATOR_ROLES = List.of("BATCH", "OPS");

    /** 只读消费方角色：看的是「这一天能不能用」。 */
    private static final List<String> CONSUMER_ROLES = List.of("QUERY", "ANALYST", "AUDITOR");

    /**
     * 角色 → 默认视图。
     *
     * <p>运维职责优先：同时有 {@code BATCH} 与 {@code QUERY} 的账号（operator）默认矩阵，
     * 否则他每天先看到一张月历、再切回去，等于没有默认值。
     * 角色列表为空（鉴权关闭、内部调用）时按接口文档的默认矩阵处理。</p>
     */
    public static PipelineView defaultFor(List<String> roles) {
        if (roles == null || roles.isEmpty()) {
            return MATRIX;
        }
        if (roles.stream().anyMatch(OPERATOR_ROLES::contains)) {
            return MATRIX;
        }
        if (roles.stream().anyMatch(CONSUMER_ROLES::contains)) {
            return CALENDAR;
        }
        return MATRIX;
    }

    /** 解析请求参数；空值返回 null（表示「调用方没指定，按角色默认」）。 */
    public static PipelineView parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return valueOf(raw.trim().toUpperCase(java.util.Locale.ROOT));
    }
}
