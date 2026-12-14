package com.demo.lake.server.pipeline.model;

/** 管道日历固定查询的标识：四层 + KPI / RUN / DQ / 首次完成记账；用于定位失败的出处。 */
public enum PipelineQueryKind {
    LANDING,
    KPI,
    ODS,
    DWD,
    ADS,
    RUN,
    DQ,
    /** ops.layer_progress：缺这一层只影响「完成时间」的口径（退回最近写入），不影响四层状态 */
    PROGRESS
}
