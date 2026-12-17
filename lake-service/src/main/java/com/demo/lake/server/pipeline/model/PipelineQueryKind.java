package com.demo.lake.server.pipeline.model;

/** 管道日历固定查询的标识：四层 + 对账 / KPI / RUN / DQ / 首次完成记账；用于定位失败的出处。 */
public enum PipelineQueryKind {
    LANDING,
    KPI,
    ODS,
    /** ODS 业务日口径 + 跨层对账（查询 #4）；与入湖账分开归因，避免失败时被误读成 DWD */
    RECONCILE,
    DWD,
    ADS,
    RUN,
    DQ,
    /** ops.layer_writes：缺这一层只影响「完成时间/写入记录」的口径（退回推断），不影响四层状态 */
    PROGRESS
}
