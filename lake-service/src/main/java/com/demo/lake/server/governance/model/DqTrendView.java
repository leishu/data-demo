package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/**
 * 某个质量检查项的趋势：按逻辑日一个点，每个逻辑日取最新一次运行。
 *
 * @param check     检查项名字（必须能在 QualityChecks 里查到，且 scope = DAY）
 * @param threshold 窗口内最新一行的 threshold（有没有点时为 null；不读注册表常量，避免与落库行漂移）
 * @param points    按逻辑日升序；窗口内没有结果就是空数组，不合成 0
 */
public record DqTrendView(
        @Schema(description = "检查项名字")
        String check,
        @Schema(description = "允许上限，取窗口内最新一行的 threshold")
        Double threshold,
        @Schema(description = "按逻辑日升序的观测点")
        List<DqTrendPointView> points) {
}
