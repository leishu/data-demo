package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchRun;

/** 执行器跑完（或启动失败/超时）后的统一回调，解耦「怎么跑」和「状态怎么记」 */
@FunctionalInterface
public interface JobOutcomeListener {

    void completed(BatchRun run, BatchRunStatus status, Integer exitCode, long elapsedMs, String message);

    /**
     * 执行器确认已无法停止真实执行体（例如 K8s Job 删除失败）时调用：
     * 停止为本 run 续心跳，但**不写终态、不释放租约**，让失联对账按「先杀后抢」继续接管。
     */
    default void untrack(BatchRun run) {
    }
}
