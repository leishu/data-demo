package com.demo.lake.server.batch.store;

import com.demo.lake.server.batch.model.PipelineLease;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * 管道租约的持久化入口：获取 / 释放 / 判定持有者 / 找出失联持有者。
 *
 * <p>所有写操作都是条件 UPDATE，原子性来自受影响行数，不依赖调用方事务是否串行。</p>
 */
public interface PipelineLeaseStore {

    /** 建表并预置固定锁行，重复调用安全。 */
    void ensure(
            String... lockKeys);

    Optional<PipelineLease> find(
            String lockKey);

    /**
     * 获取租约：仅当空闲或旧 owner 的运行已失联/终态时成功。
     * 调用方必须在同一事务里按受影响行数决定是否继续认领。
     */
    boolean acquire(
            String lockKey,
            String runId,
            Instant now,
            Duration staleAfter);

    /** 释放租约：只清自己的 owner，避免误清新持有者。 */
    void release(
            String lockKey,
            String runId);

    /** 该 run 是否仍持有租约（校验循环用）。 */
    boolean heldBy(
            String lockKey,
            String runId);

    /** owner 的运行已终态或心跳过期的租约，供调度器先终止旧执行器再接管。 */
    List<PipelineLease> stale(
            Instant now,
            Duration staleAfter);
}
