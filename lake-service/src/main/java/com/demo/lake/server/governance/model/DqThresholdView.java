package com.demo.lake.server.governance.model;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 质量检查项阈值视图：注册表默认值 + 状态库覆盖值合并后的生效口径。
 *
 * @param check             检查项名字
 * @param label             中文展示名
 * @param severity          ERROR / WARN
 * @param scope             DAY / FULL_TABLE
 * @param table             被检查湖表名
 * @param owner             资产目录责任人（查不到为 -）
 * @param defaultThreshold  注册表默认阈值
 * @param effectiveThreshold 生效阈值（有覆盖取覆盖，否则取默认）
 * @param overridden        是否存在覆盖记录
 * @param reason            改阈值理由（未覆盖时为 null）
 * @param updatedBy         最近修改人（未覆盖时为 null）
 * @param updatedMs         最近修改时刻 epoch 毫秒（未覆盖时为 null）
 */
public record DqThresholdView(
        @Schema(description = "检查项名字")
        String check,
        @Schema(description = "中文展示名")
        String label,
        @Schema(description = "ERROR / WARN")
        String severity,
        @Schema(description = "DAY / FULL_TABLE")
        String scope,
        @Schema(description = "被检查湖表名")
        String table,
        @Schema(description = "资产目录责任人，查不到为 -")
        String owner,
        @Schema(description = "注册表默认阈值")
        double defaultThreshold,
        @Schema(description = "当前生效阈值")
        double effectiveThreshold,
        @Schema(description = "是否有覆盖记录")
        boolean overridden,
        @Schema(description = "改阈值理由")
        String reason,
        @Schema(description = "最近修改人")
        String updatedBy,
        @Schema(description = "最近修改时刻 epoch 毫秒")
        Long updatedMs) {
}
