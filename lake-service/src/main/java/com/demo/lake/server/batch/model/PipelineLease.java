package com.demo.lake.server.batch.model;

/**
 * 一条管道租约：lock_key 唯一，owner_run_id 指向持有它的运行记录。
 *
 * <p>租约是否有效不由本对象判断，而是由 {@code batch_runs.heartbeat_ms} 推导——
 * 保留第二套 TTL 会让「同一条运行是否还活着」有两个答案。</p>
 *
 * @param lockKey     管道键，见 {@code LakeJobs.lockKeyOf}
 * @param ownerRunId  当前持有者；null 表示空闲
 * @param acquiredMs  最近一次获取时刻 epoch 毫秒
 * @param updatedMs   最近一次状态变更时刻 epoch 毫秒
 */
public record PipelineLease(String lockKey, String ownerRunId, Long acquiredMs, Long updatedMs) {
}
