package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDate;

/**
 * 趋势上的一个点：某个逻辑日、最新一次运行的 observed。
 *
 * @param logicalDate 业务日（UTC 日标签）
 * @param observed    实测值（越大越差）
 * @param passed      observed <= 该行的 threshold
 * @param runId       产出该点的运行 ID，页面拿它跳回作业详情看证据
 */
public record DqTrendPointView(
        @Schema(description = "逻辑日")
        LocalDate logicalDate,
        @Schema(description = "实测值，越大越差")
        Double observed,
        @Schema(description = "当天最新一次运行是否通过")
        boolean passed,
        @Schema(description = "产出该点的运行 ID，可跳到 /jobs?run=xxx")
        String runId) {
}
