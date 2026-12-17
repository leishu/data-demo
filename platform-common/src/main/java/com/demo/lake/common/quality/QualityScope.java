package com.demo.lake.common.quality;

/**
 * 检查项的口径范围：单日逐日跑，还是全表只跑一次。
 *
 * <p>以前这件事靠 {@code QualityJob} 里 {@code GOLD_ROW_COUNT.equals(check)} 硬判，
 * 每加一个全表口径的检查都要改作业代码、还要在单测里记住新例外。放进注册表后，
 * 作业与读侧（趋势、指标）都读同一个字段。</p>
 */
public enum QualityScope {

    /** 按逻辑日逐日检查：日常窗口内每个有数据的日子写一行，回填时只跑该日 */
    DAY,
    /** 全表口径：逐日模式只跑一次（logical_date 写 NULL），单日回填时只记一条跳过证据 */
    FULL_TABLE
}
