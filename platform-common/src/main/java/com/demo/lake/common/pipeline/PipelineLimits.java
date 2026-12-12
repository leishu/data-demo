package com.demo.lake.common.pipeline;

/**
 * 管道窗口的硬性限制：作业与接口共用同一个符号，禁止各写一个 92。
 *
 * <p>这个数同时是 {@code ReadinessScanJob} 的 {@code --days} 默认值（库存窗口）和页面查询
 * 跨度的硬上限。两处各写一个字面量不会报错，只会在某天有人调大窗口时让作业少扫几天——
 * 一方改另一方不动，页面看到的是「能查 92 天但库存只有 7 天」。所以收敛成一个常量，
 * 并用测试断言两处引用的是同一个值（§9 常量同源）。</p>
 */
public final class PipelineLimits {

    /** 库存窗口 / 接口查询跨度的硬上限（天） */
    public static final int MAX_WINDOW_DAYS = 92;

    private PipelineLimits() {
    }
}
