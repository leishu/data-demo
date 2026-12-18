package com.demo.lake.server.batch.service;

import com.demo.lake.server.batch.model.BatchRun;

/**
 * 作业提交方式。实现类用 bean 名注册（local / kubernetes），由 JobDispatcher 按配置挑选。
 *
 * <p>start 必须非阻塞：它只负责「把作业提交出去」并立刻返回外部句柄；
 * 真正的等待/轮询在实现里用虚拟线程做，终态通过 listener 回调。</p>
 */
public interface JobExecutor {

    /** @return 外部句柄（本地 PID / K8s Job 名），写进运行态便于排障 */
    String start(BatchRun run, JobOutcomeListener listener);

    /**
     * 带运行上下文的取消：实现必须先确认真实执行体已停，再落 ABORTED 终态。
     *
     * <p>本地与 K8s 执行器覆盖它，避免等待线程把取消记成 FAILED，也避免删除失败时落假终态。</p>
     *
     * @return 是否确认已停止（并由本实例接管取消）。本地执行器在多实例下拿不到进程、
     *         K8s 执行器删除 Job 未确认时返回 false，让调用方保留租约/明确拒绝，
     *         而不是写一个「已中止」但进程仍在跑的假状态。
     */
    default boolean cancel(
            BatchRun run,
            String handle,
            JobOutcomeListener listener) {
        return false;
    }

    /**
     * 调度器/失联对账用的快速取消：不能长时间阻塞串行调度循环。
     *
     * <p>返回 false 表示「尚未确认停止」，调用方必须保留租约并记 quarantine，
     * 后续 tick 会再次调用继续确认；实现应把慢确认（如 K8s 删除轮询）放到后台任务，
     * 而不是同步等满超时。默认退回 {@link #cancel}，本地执行器本身立即返回。</p>
     */
    default boolean cancelQuick(
            BatchRun run,
            String handle,
            JobOutcomeListener listener) {
        return cancel(run, handle, listener);
    }
}
