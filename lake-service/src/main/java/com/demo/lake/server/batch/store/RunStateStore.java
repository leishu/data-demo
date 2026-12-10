package com.demo.lake.server.batch.store;

import com.demo.lake.common.batch.RunKind;
import com.demo.lake.server.batch.model.BatchRun;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * 批作业的运行态存储：服务不再把 RUNNING 放在自己的 HashMap 里。
 *
 * <p>终态归档仍由 BatchApp 写进湖表 {@code ops.batch_runs}；这里是「服务侧运行态」，
 * 多实例共享、重启不丢。恢复时由 BatchJobService 拿湖表终态来对账。</p>
 */
public interface RunStateStore {

    /** owner 是提交作业的服务实例 ID，只是记录归属，不用来决定心跳是否续期 */
    void insert(BatchRun run, String owner);

    /**
     * 原子提交：插入运行记录并登记幂等键。
     *
     * @return 本次 runId 表示提交成功；已存在的 runId 表示幂等命中（本次记录未写入）
     */
    String insertWithIdempotency(BatchRun run, String owner, String idempotencyKey);

    /**
     * 落终态：RUNNING 记录会同时归还并发名额；QUEUED 记录（排队中取消）只改状态，
     * 因为它从未占用过名额。
     */
    void finish(BatchRun run);

    Optional<BatchRun> find(String id);

    /** 按 (job, 逻辑日, 运行类型) 找唯一一条运行记录；老库/测试替身默认找不到 */
    default Optional<BatchRun> findByLogicalRun(
            String job,
            LocalDate logicalDate,
            RunKind runKind) {
        return Optional.empty();
    }

    List<BatchRun> recent(int limit);

    /** 只刷新指定 run 的心跳：注册里还活着的 run 才续期，避免一次写库失败留下永久 RUNNING */
    void heartbeat(String runId, Instant now);

    /**
     * 一轮心跳批量刷新，活跃 run 多时把 N 次写库压成一条 UPDATE。
     * 默认实现逐条续期，只给内存态实现/测试替身用；JDBC 实现必须覆盖。
     */
    default void heartbeat(Collection<String> runIds, Instant now) {
        for (String runId : runIds) {
            heartbeat(runId, now);
        }
    }

    /** 心跳超时的 RUNNING 记录，等待和湖表终态对账 */
    List<BatchRun> staleRunning(Instant before);

    /** 对账也找不到终态：按「实例失联」落终态，别让 RUNNING 变成永久脏数据 */
    void markLost(String id, String message, Instant now);

    /**
     * 按真实 RUNNING 数重算并发计数，兜底修掉历史泄漏。
     * 内存态测试替身没有计数器，默认空实现。
     */
    default void syncRunningCounter() {
    }

    /**
     * 终态来自服务侧（实例失联/停机/取消）的记录：等湖表终态到达后由对账覆盖。
     *
     * @param since 只捞这个时刻之后更新过的记录，避免每轮对账扫全表
     * @param limit 每轮最多探测多少条，防止积压时每分钟对 Trino 发大量查询
     */
    default List<BatchRun> recoverableTerminals(Instant since, int limit) {
        return List.of();
    }

    /** 用湖表终态覆盖服务侧终态；名额在落服务侧终态时已归还，这里不再动计数器 */
    default void adoptTerminal(BatchRun archived) {
    }

    /** 外部执行器句柄（本地 PID / K8s Job 名），取消接口据此停掉真实作业 */
    default Optional<String> findHandle(String runId) {
        return Optional.empty();
    }

    /** 幂等键 → run id；重复提交直接返回原运行记录 */
    Optional<BatchRun> findByIdempotencyKey(String key);

    void recordIdempotency(String key, String runId);

    /** 当前 RUNNING 数量，用于全局并发闸门 */
    int runningCount();

    /** 当前 RUNNING 的回填数量；老库 run_kind 为 NULL 时按日常处理 */
    default int runningBackfillCount() {
        return 0;
    }

    /**
     * 把同一逻辑运行已失败的记录重新排队（保持 run_id 不变）。
     * 返回 false 表示队列已满或记录已不是可重试终态；测试替身默认不支持。
     */
    default boolean requeue(BatchRun run, int maxQueued) {
        return false;
    }

    /** 当前 QUEUED 数量，作为队列深度指标 */
    int queuedCount();

    /**
     * 原子提交：在全局提交锁内做「幂等查键 → 队列深度检查 → 插入」，避免并发提交一起挤进队列。
     *
     * @param idempotencyKey 可为空；非空时先查重，命中直接返回原 runId（即使队列已满）
     * @param maxQueued      QUEUED 深度上限；已满时返回 null
     * @return 新插入或幂等命中的 runId；队列已满返回 null
     */
    default String submitQueued(
            BatchRun run,
            String owner,
            String idempotencyKey,
            int maxQueued) {
        // 默认实现只给内存态测试替身用；JDBC 实现必须覆盖以保证跨实例原子性。
        if (idempotencyKey != null) {
            BatchRun existing = findByIdempotencyKey(idempotencyKey).orElse(null);
            if (existing != null) {
                return existing.id();
            }
        }
        if (queuedCount() >= maxQueued) {
            return null;
        }
        if (idempotencyKey == null) {
            insert(run, owner);
            return run.id();
        }
        return insertWithIdempotency(run, owner, idempotencyKey);
    }

    /** 原子地把最早的一条 QUEUED 改成 RUNNING，并归本实例所有；没有可认领的返回 null */
    BatchRun claimNext(String owner);

    /**
     * 在全局闸门内检查「RUNNING 数 &lt; max」并认领一条 QUEUED。
     *
     * <p>名额条件加一与认领放在同一个数据库事务里，多实例不会各自误以为还有名额；
     * Postgres 下认领候选走 FOR UPDATE SKIP LOCKED。</p>
     *
     * @return 认领到的 run；名额满或队列空时返回 null
     */
    BatchRun claimNextIfSlotAvailable(String owner, int maxConcurrent);

    /**
     * 在全局名额之外再加一道回填名额：回填满了只认领日常，日常永远优先。
     * 默认实现忽略回填上限，只给内存态测试替身用。
     */
    default BatchRun claimNextIfSlotAvailable(
            String owner,
            int maxConcurrent,
            int maxBackfillConcurrent) {
        return claimNextIfSlotAvailable(owner, maxConcurrent);
    }

    /** 记下外部执行器句柄（本地进程 PID 或 K8s Job 名），便于排障/取消 */
    void setHandle(String runId, String handle);
}
