package com.demo.lake.server.pipeline.model;

/** 管道日历的四个处理层；输出顺序固定 LANDING → ODS → DWD → ADS。 */
public enum PipelineLayer {
    LANDING,
    ODS,
    DWD,
    ADS
}
