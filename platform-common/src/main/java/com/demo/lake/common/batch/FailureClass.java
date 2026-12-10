package com.demo.lake.common.batch;

/**
 * 作业失败的分级：决定调度器是重试、阻断还是转人工。
 *
 * <p>与退出码的映射：0=成功（无 failure_class）；3=RETRYABLE；4=BLOCKING；其余非 0=MANUAL。</p>
 */
public enum FailureClass {

    /** 瞬时故障（网络/S3/锁冲突），调度器可以有上限地重试 */
    RETRYABLE,
    /** 数据异常或未知错误，重试无用，转人工处理 */
    MANUAL,
    /** 质量门/口径破坏，不重试且阻断下游 */
    BLOCKING;

    /** 按退出码映射失败分级；退出码为 0 或 null 时返回 null（成功无分级）。 */
    public static FailureClass fromExitCode(Integer exitCode) {
        if (exitCode == null || exitCode == 0) {
            return null;
        }
        return switch (exitCode) {
            case 3 -> RETRYABLE;
            case 4 -> BLOCKING;
            default -> MANUAL;
        };
    }
}
