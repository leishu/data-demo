package com.demo.lake.server.pipeline.model;

/** 管道日历固定查询的标识：四层 + KPI / RUN / DQ 三类辅助查询；用于定位失败的出处。 */
public enum PipelineQueryKind {
    LANDING,
    KPI,
    ODS,
    DWD,
    ADS,
    RUN,
    DQ
}
