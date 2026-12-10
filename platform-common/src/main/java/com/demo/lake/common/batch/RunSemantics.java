package com.demo.lake.common.batch;

import lombok.Getter;
import lombok.experimental.Accessors;

/**
 * 作业的运行语义：决定「同一逻辑日能不能跑第二次」。
 *
 * <p>这是与 {@link RunKind} <b>正交</b>的另一个维度：{@code RunKind} 回答「这次运行算哪一天的数据」，
 * 语义回答「同一天允许有几条运行记录」。两件事压进一个字段时，唯一约束就变成了
 * 「每类每天一条」，于是只读巡检想再看一眼也会被当成重复提交挡回去——次数该由作业能力决定，
 * 日期只负责归因。</p>
 *
 * <p>判定原则是「按作业最坏情况下能做什么」，不看当前命令模板里的参数：
 * 能删改业务表的作业一律算 {@link #WRITE_BUSINESS}，哪怕这次跑的是 dry-run，
 * 否则有人给命令模板补一个 {@code --execute} 就绕过了「一天一次」。</p>
 */
@Getter
@Accessors(fluent = true)
public enum RunSemantics {

    /** 只读巡检：不写任何表，同一天可以跑任意次（show / verify-sql） */
    READ_ONLY("只读巡检", true),
    /** 审计写入：只写 ops 侧结果表，不动业务表，同一天可以跑多次（quality / readiness） */
    AUDIT_WRITE("审计写入", true),
    /** 业务写入：会改 bronze/silver/gold，同一逻辑日只跑一次，失败走原地重试 */
    WRITE_BUSINESS("业务写入", false),
    /** 幂等 DDL：全部 IF NOT EXISTS，同一天可以跑多次（init） */
    DDL_IDEMPOTENT("幂等 DDL", true);

    /** 中文描述，供页面/日志展示；持久化一律用 name() */
    private final String description;

    /** 同一逻辑日是否允许产生第二条运行记录 */
    private final boolean allowsRepeatRuns;

    RunSemantics(
            String description,
            boolean allowsRepeatRuns) {
        this.description = description;
        this.allowsRepeatRuns = allowsRepeatRuns;
    }
}
