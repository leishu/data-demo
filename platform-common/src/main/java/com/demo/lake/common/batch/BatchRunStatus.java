package com.demo.lake.common.batch;

import lombok.Getter;
import lombok.experimental.Accessors;

/**
 * 批作业运行状态。
 *
 * <p>放 platform-common 是因为两个模块都要用：spark-batch 侧往 {@code ops.batch_runs}
 * 只写终态（SUCCEEDED / FAILED），lake-service 侧在 {@code lake_batch.batch_runs} 里还会产生
 * QUEUED（等调度名额）、RUNNING / TIMEOUT
 * （超时是服务端强杀子进程判定的，作业进程自己不知道）以及 ABORTED（服务停机时主动中止，
 * 免得留下 RUNNING 孤儿靠心跳对账收尸）。</p>
 *
 * <p>枚举名就是落库 / JSON / 指标标签里用的值（{@link #name()}），中文描述只用于展示与日志，
 * 不要拿 {@code description()} 当持久化值。</p>
 */
@Getter
@Accessors(fluent = true)
public enum BatchRunStatus {

    QUEUED("排队中"),
    RUNNING("运行中"),
    SUCCEEDED("成功"),
    FAILED("失败"),
    TIMEOUT("超时"),
    ABORTED("已中止");

    /** 中文描述，供页面/日志展示；持久化一律用 name() */
    private final String description;

    BatchRunStatus(String description) {
        this.description = description;
    }

    /**
     * 是否不会再被调度器推进。
     *
     * <p>只有 SUCCEEDED / FAILED / TIMEOUT / ABORTED 算终态；QUEUED / RUNNING 也会落
     * {@code lake_batch.batch_runs}，只是随后会被 {@code JobDispatcher} 继续认领或执行，
     * 不是内存里的临时状态（{@code ops.batch_runs} 才只写终态）。</p>
     */
    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == TIMEOUT || this == ABORTED;
    }

    /** 宽松解析：null / 未知值返回 null，兼容历史数据与外部写入的脏行 */
    public static BatchRunStatus from(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        for (BatchRunStatus status : values()) {
            if (status.name().equalsIgnoreCase(trimmed)) {
                return status;
            }
        }
        return null;
    }
}
