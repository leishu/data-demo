package com.demo.lake.common.batch;

/**
 * 瞬时故障导致的作业失败：调度器可以有上限地重试。
 *
 * <p>典型场景：S3/网络超时、Trino 瞬时不可用、锁冲突。
 * {@code BatchApp} 捕获后映射为退出码 3。</p>
 */
public class RetryableJobException extends RuntimeException {

    public RetryableJobException(String message) {
        super(message);
    }

    public RetryableJobException(
            String message,
            Throwable cause) {
        super(message, cause);
    }
}
