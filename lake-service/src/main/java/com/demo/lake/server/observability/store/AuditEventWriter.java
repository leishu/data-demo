package com.demo.lake.server.observability.store;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.model.AuditEventRow;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 审计事件写回（G04_DESIGN §3.8.3）：有界队列 + 单线程消费 + 批量 insert。
 *
 * <p>单线程消费保证同实例内 {@code seq} 顺序稳定；{@code seq} 与 {@code hash} 仍按单条计算，
 * 批量只作用于 insert。高价值事件（{@code auth.denied} / {@code table.sample} / {@code dsar.*} /
 * {@code audit.read} / {@code audit.report.export} / {@code actuator.write} / {@code semantic.export} /
 * {@code query.export} / {@code export.approval.decided} / {@code export.approval.consumed} /
 * {@code export.approval.denied}）
 * 由调用线程等 {@code write-timeout-ms} 再返回，
 * 失败也不让请求失败——审计不成为业务单点，但也不能假装已入库：失败计数 + 降级标记 +
 * {@code /actuator/health} 的 {@code audit} 组件 DOWN。</p>
 *
 * <p>普通事件队列满时丢弃并计数（丢弃本身记一条 {@code audit.dropped} 到本机日志）。
 * 恢复后不做自动回灌（避免重复 / 伪造），由运维按 {@code event_id} 人工补录。</p>
 */
@Component
@Slf4j
public class AuditEventWriter {

    private static final Logger AUDIT = LoggerFactory.getLogger("AUDIT");

    /** 高价值事件前缀 / 事件名：这些在请求线程里等待写入，失败显式降级 */
    private static final List<String> HIGH_VALUE_PREFIXES = List.of("dsar.");
    private static final List<String> HIGH_VALUE_EVENTS = List.of(
            "auth.denied", "auth.failed", "table.sample", "audit.read",
            "audit.text_access", "audit.text_hold", "audit.report.export",
            "actuator.write", "semantic.export", "query.export", "dq.threshold.update",
            "export.approval.decided", "export.approval.consumed", "export.approval.denied");

    private final AuditEventStore store;
    private final LakeProperties properties;
    private final BlockingQueue<QueuedEvent> queue;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong pendingCount = new AtomicLong();
    private final AtomicReference<CompletableFuture<Void>> idleSignal = new AtomicReference<>();
    private final Counter failedCounter;
    private final Counter droppedCounter;
    private final Counter writtenCounter;
    private volatile boolean degraded = false;
    private Thread consumer;

    public AuditEventWriter(
            AuditEventStore store,
            LakeProperties properties,
            MeterRegistry registry) {
        this.store = store;
        this.properties = properties;
        this.queue = new ArrayBlockingQueue<>(Math.max(1, properties.getAudit().getQueueCapacity()));
        this.failedCounter = registry.counter("lake_audit_write_failed_total");
        this.droppedCounter = registry.counter("lake_audit_dropped_total");
        this.writtenCounter = registry.counter("lake_audit_written_total");
        registry.gauge("lake_audit_queue_depth", pendingCount, AtomicLong::get);
    }

    @PostConstruct
    public void init() {
        if (!enabled()) {
            log.info("审计事件不入库（lake.audit.store={}），只写本机日志与内存缓冲", properties.getAudit().getStore());
            return;
        }
        running.set(true);
        consumer = Thread.ofVirtual().name("audit-writer").start(this::consumeLoop);
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        if (consumer != null) {
            try {
                consumer.join(TimeUnit.SECONDS.toMillis(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        // 消费线程还活着会自己排空队列（running=false 但 queue 非空继续循环）；
        // 此时不能再 flushRemaining 并发写，只有线程已退出或根本未启动时才由调用线程兜底
        if (consumer == null || !consumer.isAlive()) {
            flushRemaining();
        }
    }

    /** 是否走库：lake.audit.store=db（默认）；file = 回滚开关，只留本机日志与内存缓冲 */
    public boolean enabled() {
        return properties.getAudit().isEventStoreDb();
    }

    public static boolean isHighValue(String event) {
        if (event == null) {
            return false;
        }
        if (HIGH_VALUE_EVENTS.contains(event)) {
            return true;
        }
        return HIGH_VALUE_PREFIXES.stream().anyMatch(event::startsWith);
    }

    /**
     * 普通事件：入队即返回；队列满就丢并计数（丢弃本身记一条 {@code audit.dropped} 到本机日志）。
     *
     * @return true = 已入队
     */
    public boolean append(AuditEventRow row) {
        if (!enabled()) {
            return false;
        }
        if (!queue.offer(new QueuedEvent(row, null))) {
            droppedCounter.increment();
            AUDIT.warn("audit.dropped event={} event_id={} reason=queue-full capacity={}",
                    row.event(), row.eventId(), properties.getAudit().getQueueCapacity());
            return false;
        }
        pendingCount.incrementAndGet();
        return true;
    }

    /**
     * 高价值事件：入队后等写入结果（默认 200ms 超时）。超时、队列满或库里写失败都返回 false，
     * 并让健康检查降级；调用方据此「不假装已入库」，但业务请求仍然成功。
     */
    public boolean appendSync(AuditEventRow row) {
        if (!enabled()) {
            return false;
        }
        long timeoutMs = Math.max(1, properties.getAudit().getWriteTimeoutMs());
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        QueuedEvent queued = new QueuedEvent(row, done);
        boolean enqueued = false;
        try {
            if (!queue.offer(queued, timeoutMs, TimeUnit.MILLISECONDS)) {
                onFailure(row, "queue-full");
                return false;
            }
            enqueued = true;
            pendingCount.incrementAndGet();
            long remainingMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            return done.get(remainingMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (enqueued) {
                abandonSync(queued, row, "interrupted");
            } else {
                onFailure(row, "interrupted");
            }
            return false;
        } catch (Exception e) {
            if (enqueued) {
                abandonSync(queued, row, "timeout");
            } else {
                onFailure(row, "timeout");
            }
            return false;
        }
    }

    /**
     * 同步等待超时 / 中断后的收尾：队列项还没被消费就取消并移出，避免「先报失败后又写入」的指标双计；
     * 已经被消费线程领走（正在写）时不再计失败，由写线程按真实结果计一次。
     */
    private void abandonSync(
            QueuedEvent queued,
            AuditEventRow row,
            String reason) {
        if (!queued.cancelIfPending()) {
            return;
        }
        if (queue.remove(queued)) {
            releasePending(queued);
        }
        onFailure(row, reason);
        complete(queued, false);
    }

    /** 库不可用 / 写入失败：健康检查据此把 audit 组件标成 DOWN */
    public boolean isDegraded() {
        return degraded;
    }

    public long pendingCount() {
        return pendingCount.get();
    }

    /** 等队列清空（测试与停机用） */
    public boolean awaitIdle(long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (pendingCount.get() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return pendingCount.get() == 0;
    }

    private void consumeLoop() {
        long flushMs = Math.max(1, properties.getAudit().getFlushMs());
        int batchSize = Math.max(1, properties.getAudit().getBatchSize());
        List<QueuedEvent> batch = new ArrayList<>(batchSize);
        while (running.get() || !queue.isEmpty()) {
            try {
                QueuedEvent first = queue.poll(flushMs, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                batch.clear();
                batch.add(first);
                queue.drainTo(batch, batchSize - 1);
                try {
                    writeBatch(batch);
                } finally {
                    // 写完再减：awaitIdle 看到 0 时库里已经落完，不会读到 4/5 这种半成品
                    batch.forEach(this::releasePending);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("审计写线程异常: {}", e.getMessage());
            }
        }
    }

    private void writeBatch(List<QueuedEvent> batch) {
        List<QueuedEvent> active = new ArrayList<>(batch.size());
        for (QueuedEvent item : batch) {
            if (item.start()) {
                active.add(item);
            } else {
                // 同步等待超时后已取消的项：不写库，也不再重复计失败
                complete(item, false);
            }
        }
        if (active.isEmpty()) {
            return;
        }
        List<AuditEventRow> rows = active.stream().map(QueuedEvent::row).toList();
        AuditEventStore.InsertBatchResult result = store.insertBatchTracked(rows);
        if (result.failure() == null) {
            writtenCounter.increment(rows.size());
            degraded = false;
            active.forEach(item -> complete(item, true));
            return;
        }
        Set<String> insertedIds = new HashSet<>();
        for (AuditEventRow row : result.inserted()) {
            insertedIds.add(row.eventId());
        }
        int failedCount = rows.size() - insertedIds.size();
        writtenCounter.increment(insertedIds.size());
        failedCounter.increment(failedCount);
        degraded = true;
        log.warn("审计事件写入失败（本批 {} 条，已写入 {} 条，失败 {} 条，降级继续）: {}",
                rows.size(), insertedIds.size(), failedCount, result.failure().getMessage());
        for (QueuedEvent item : active) {
            if (insertedIds.contains(item.row().eventId())) {
                complete(item, true);
                continue;
            }
            AUDIT.warn("audit.dropped event={} event_id={} reason=write-failed",
                    item.row().event(), item.row().eventId());
            complete(item, false);
        }
    }

    private static void complete(
            QueuedEvent item,
            boolean success) {
        if (item.done() != null) {
            item.done().complete(success);
        }
    }

    private void onFailure(
            AuditEventRow row,
            String reason) {
        failedCounter.increment();
        degraded = true;
        AUDIT.warn("audit.dropped event={} event_id={} reason={}", row.event(), row.eventId(), reason);
    }

    private void flushRemaining() {
        List<QueuedEvent> remaining = new ArrayList<>();
        queue.drainTo(remaining);
        if (remaining.isEmpty()) {
            return;
        }
        try {
            writeBatch(remaining);
        } finally {
            remaining.forEach(this::releasePending);
        }
    }

    /** 每条队列项只减一次 pendingCount（正常写完或同步超时移出队列都算结束） */
    private void releasePending(QueuedEvent item) {
        if (item.pendingReleased().compareAndSet(false, true)) {
            pendingCount.decrementAndGet();
        }
    }

    /** 队列里的一条：高价值事件带 future，普通事件为 null；同步等待超时可取消尚未开写的项 */
    private static final class QueuedEvent {
        private final AuditEventRow row;
        private final CompletableFuture<Boolean> done;
        private final AtomicBoolean pendingReleased = new AtomicBoolean(false);
        private boolean started;
        private boolean cancelled;

        private QueuedEvent(AuditEventRow row, CompletableFuture<Boolean> done) {
            this.row = row;
            this.done = done;
        }

        private AuditEventRow row() {
            return row;
        }

        private CompletableFuture<Boolean> done() {
            return done;
        }

        private AtomicBoolean pendingReleased() {
            return pendingReleased;
        }

        private synchronized boolean start() {
            if (cancelled) {
                return false;
            }
            started = true;
            return true;
        }

        private synchronized boolean cancelIfPending() {
            if (started || cancelled) {
                return false;
            }
            cancelled = true;
            return true;
        }
    }
}
