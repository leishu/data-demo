package com.demo.lake.server.pipeline.model;

import java.util.List;

/**
 * 管道监控每日每格的状态（§4.3），判定自上而下、先命中先返回。
 *
 * <p>颜色语义：OK 青绿、PARTIAL 琥珀、MISSING 红、NO_DATA 深灰、UNKNOWN 斜纹灰。
 * {@code STALE} 与 {@code overdue} 都不是状态本身：前者是 LANDING 格的标记，
 * 后者是 days[] 上的日级标记。未知必须是未知——「没扫过」「读不到」「确实没有」
 * 是三种状态，不能都画成灰色空格。</p>
 *
 * <p>纯函数判定集中在这里，是口径单测的主战场。</p>
 */
public enum PipelineStatus {
    UNKNOWN, NO_DATA, MISSING, PARTIAL, OK;

    /**
     * LANDING 格：库存行存在性 + 是否读到落地目录 + 文件数 + 就绪位。
     *
     * <p>语义要点（§4.3）：三种「不知道/没有」必须分开——</p>
     * <ul>
     *   <li>窗口内没有任何 INVENTORY 行 → UNKNOWN（未扫描）；</li>
     *   <li>有 INVENTORY 行但读取落地目录失败（{@code ready=false && bytes IS NULL}，见 §5.6）
     *       → UNKNOWN（读取失败，不是「上游无数据」）；</li>
     *   <li>有行、files=0 且读取成功 → NO_DATA（上游无数据）。</li>
     * </ul>
     * <p>overdue 判定只认已知结论：NO_DATA/未就绪参与，UNKNOWN（未扫描/读取失败/查询失败）不参与。</p>
     *
     * @param inventoryRow 该日是否有 INVENTORY 行（false 也覆盖"该层查询失败"）
     * @param readable     该日落地目录是否读取成功（读取失败时文件数只是占位 0，不可信）
     * @param files        该日库存行里的文件数（无行或读取失败时忽略）
     * @param ready        该日库存行里的就绪位
     */
    public static PipelineStatus landing(
            boolean inventoryRow,
            boolean readable,
            long files,
            boolean ready) {
        if (!inventoryRow || !readable) {
            return UNKNOWN;
        }
        if (files == 0) {
            return NO_DATA;
        }
        return ready ? OK : PARTIAL;
    }

    /**
     * 下游层（ODS / DWD / ADS）通用判定：本层有行按残差是否为红打状态，本层 0 行
     * 按「上游有没有量」区分 NO_DATA 与 MISSING。
     *
     * <p>上游「有量」的判据是已知证据：ODS 看落地 files>0、DWD 看 bronze 有本日行、
     * ADS 看 silver 有本日行。上游未知（如库存没扫过）按无量处理——验收清单 7
     * 「data_readiness 清空后 ODS 仍可判定」正是指这条：ODS 用 bronze 自己的数据判定，
     * 不因 LANDING UNKNOWN 而整格 UNKNOWN。</p>
     *
     * @param ownRows        本层该日行数
     * @param upstreamHasData 上游层是否有量（已知证据；未知按 false）
     * @param redResidual     该层有行但存在需要红的残差（DWD=staleMissing>0；ADS=恒等式 1/2 残差）
     */
    public static PipelineStatus downstream(
            long ownRows,
            boolean upstreamHasData,
            boolean redResidual) {
        if (ownRows > 0) {
            return redResidual ? PARTIAL : OK;
        }
        return upstreamHasData ? MISSING : NO_DATA;
    }

    /**
     * 一天的整体状态（kpi.range 的五个计数口径，§6.1）。
     *
     * <p>归约规则按优先级：任一层 MISSING → missing；无 MISSING 但任一 PARTIAL → partial；
     * 四层全 OK → done；四层全 NO_DATA → noData；其余（含 UNKNOWN、混合已知态如 OK+NO_DATA、
     * 或空列表）→ unknown。前端 {@code overallStatus()} 与此逐条同口径。</p>
     */
    public static PipelineStatus overall(List<PipelineStatus> cells) {
        if (cells.isEmpty()) {
            return UNKNOWN;
        }
        boolean hasMissing = false;
        boolean hasPartial = false;
        for (PipelineStatus status : cells) {
            switch (status) {
                case MISSING -> hasMissing = true;
                case PARTIAL -> hasPartial = true;
                default -> {
                    // UNKNOWN / NO_DATA / OK 由后续的“四层全 …”判断处理
                }
            }
        }
        if (hasMissing) {
            return MISSING;
        }
        if (hasPartial) {
            return PARTIAL;
        }
        if (cells.stream().allMatch(status -> status == OK)) {
            return OK;
        }
        if (cells.stream().allMatch(status -> status == NO_DATA)) {
            return NO_DATA;
        }
        return UNKNOWN;
    }

    /** 四层全 OK（供 kpi / 页面快速判断，避免反写整体状态枚举） */
    public static boolean allOk(List<PipelineStatus> cells) {
        return !cells.isEmpty() && cells.stream().allMatch(status -> status == OK);
    }
}
