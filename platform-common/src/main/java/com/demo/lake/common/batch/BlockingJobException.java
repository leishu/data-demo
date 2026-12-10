package com.demo.lake.common.batch;

/**
 * 质量门/口径破坏导致的作业失败：不重试，阻断下游。
 *
 * <p>典型场景：数据质量 ERROR 项超标、schema 契约被破坏。
 * {@code BatchApp} 捕获后映射为退出码 4。</p>
 */
public class BlockingJobException extends RuntimeException {

    public BlockingJobException(String message) {
        super(message);
    }

    public BlockingJobException(
            String message,
            Throwable cause) {
        super(message, cause);
    }
}
