package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.BatchRunStatus;
import com.demo.lake.server.batch.model.BatchEvent;
import com.demo.lake.server.batch.model.BatchRun;
import com.demo.lake.server.batch.store.LogStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 把一次作业运行「盯」成一条 SSE 流：状态变了发 status，日志有新行发 log，跑完发 end 并关连接。
 *
 * <p>日志优先从共享 LogStore 读（执行器边跑边搬进状态库），所以请求落到哪台实例都能看到；
 * 老记录没写库时才退回本地文件游标。</p>
 *
 * <p>实现是「非阻塞节拍 + 阻塞 IO 卸载」：轮询间隔由 Reactor 的 timer 驱动，等待期间不占线程；
 * 状态查询、tail / since / 文件读取这类阻塞 IO 用 {@code subscribeOn(blocking)} 卸到虚拟线程，单次调用用完即还。
 * 取消会直接 dispose timer，异常走 onError，无需手动检查取消状态。</p>
 *
 * <p>同一 runId（且同一回放行数）的多个订阅共用一条源流：详情页开五个标签也只查一次库/拍，
 * 事件扇出给所有订阅者；最后一个订阅断开或流终态时自动清掉缓存。</p>
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class BatchWatcher {

    private static final long POLL_MILLIS = 500;
    private static final Duration PING_EVERY = Duration.ofSeconds(10);
    private static final int MAX_LINES_PER_POLL = 200;
    /** 终态时最多连读多少批：正常两批内读空，留上限防异常流把 End 无限推迟 */
    private static final int MAX_TERMINAL_POLLS = 100;
    /** 首帧只回放这么多历史行：长日志从头刷一遍会让详情面板等好几秒 */
    private static final int MAX_TAIL_LINES = 1000;

    private final BatchJobService jobs;
    private final LogStore logStore;
    private final Scheduler blocking;
    /** 同一 (runId, tail) 的 SSE 订阅共用一条轮询源，避免多标签页把状态库打爆 */
    private final ConcurrentMap<WatchKey, Flux<BatchEvent>> shared = new ConcurrentHashMap<>();
    /** 共享源最近一次 Status：share() 没有 replay，后开的订阅靠它补齐首帧 */
    private final ConcurrentMap<WatchKey, CachedStatus> latestStatusByKey = new ConcurrentHashMap<>();

    private record WatchKey(String id, int tail) {
    }

    /** owner 标识写入这份缓存的共享源，清理时只删自己写的那份，避免误删新源状态 */
    private record CachedStatus(Object owner, BatchEvent.Status status) {
    }

    public Flux<BatchEvent> watch(String id, int tailLines) {
        int tail = Math.clamp(tailLines, 1, MAX_TAIL_LINES);
        WatchKey key = new WatchKey(id, tail);
        // share() 不重放历史：第二个标签页在作业 RUNNING 期间打开时，首帧 Status 早就发过了。
        // 这里给每个订阅者补一条缓存快照；第一个订阅者缓存为空，仍由共享源自己发首帧，不会重复。
        // 共享源建在第二个 Flux.defer 里：订阅者在 replay 后立即取消（或只组装 watch() 不订阅）时
        // 根本不会创建 shared 条目，否则 doFinally 永不触发，条目永久泄漏。
        Flux<BatchEvent> replay = Flux.defer(() -> {
            CachedStatus latest = latestStatusByKey.get(key);
            return latest == null ? Flux.<BatchEvent>empty() : Flux.<BatchEvent>just(latest.status());
        });
        return Flux.concat(replay, Flux.defer(() -> sharedSource(key, id, tail)));
    }

    private Flux<BatchEvent> sharedSource(
            WatchKey key,
            String id,
            int tail) {
        return shared.computeIfAbsent(key, ignored -> {
            Object owner = new Object();
            AtomicReference<Flux<BatchEvent>> self = new AtomicReference<>();
            // doFinally 挂在 share() 之前：最后一个订阅取消/源终态时只回调一次，正好清掉缓存；
            // 只删自己那一份（按 owner 条件删除），避免旧源的清理回调误删新源写入的状态。
            Flux<BatchEvent> source = watchOnce(id, tail)
                    .doOnNext(event -> {
                        if (event instanceof BatchEvent.Status status) {
                            latestStatusByKey.put(key, new CachedStatus(owner, status));
                        }
                    })
                    .doFinally(signal -> {
                        Flux<BatchEvent> current = self.get();
                        if (current != null && shared.remove(key, current)) {
                            latestStatusByKey.computeIfPresent(key,
                                    (ignoredKey, cached) -> cached.owner() == owner ? null : cached);
                        }
                    })
                    .share();
            self.set(source);
            return source;
        });
    }

    private Flux<BatchEvent> watchOnce(String id, int tail) {
        // 校验与建状态都延迟到订阅时并卸到虚拟线程：id 不存在时抛 404（自动走 onError），
        // 阻塞的状态查询也不占 Netty 事件循环；共享源只建一份 TailState，游标由所有订阅共用。
        return Mono.fromCallable(() -> {
                    BatchRun run = jobs.get(id);
                    return new TailState(jobs, logStore, id, tail, jobs.logFile(run));
                })
                .subscribeOn(blocking)
                .flatMapMany(state -> {
                    Flux<BatchEvent> first = Mono.fromCallable(state::init)
                            .subscribeOn(blocking)
                            .flatMapMany(Flux::fromIterable);

                    // repeatWhen 保证「首轮立即 poll，之后每轮间隔 POLL_MILLIS」；
                    // takeUntil 收到含 End 的那批就完成，并取消掉还没触发的下一轮 timer。
                    Flux<BatchEvent> polls = Mono.fromCallable(state::pollOnce)
                            .subscribeOn(blocking)
                            .repeatWhen(again -> again.delayElements(Duration.ofMillis(POLL_MILLIS)))
                            .takeUntil(events -> state.finished())
                            .flatMapIterable(events -> events);

                    return Flux.concat(first, polls);
                });
    }

    /** 一条流的轮询状态与事件决策；数组 holder 换成字段，语义不变 */
    static final class TailState {
        private final BatchJobService jobs;
        private final LogStore logStore;
        private final String id;
        private final int tailLines;
        private final Path logFile;
        private final LogTailCursor cursor = new LogTailCursor();

        // 响应式链保证串行访问，但每轮可能落在不同虚拟线程上，用 volatile 明确可见性
        private volatile boolean useShared;
        private volatile long seq;
        private volatile boolean localEmitted;
        private volatile BatchRun last;
        private volatile long lastEmit;
        private volatile boolean finished;

        TailState(BatchJobService jobs, LogStore logStore, String id, int tailLines, Path logFile) {
            this.jobs = jobs;
            this.logStore = logStore;
            this.id = id;
            this.tailLines = tailLines;
            this.logFile = logFile;
        }

        /** 首帧：共享库里有日志就从那里回放，否则用本地文件尾部 */
        List<BatchEvent> init() {
            List<BatchEvent> events = new ArrayList<>();
            List<LogStore.LogLine> initial = logStore.tail(id, tailLines);
            if (!initial.isEmpty()) {
                useShared = true;
                seq = initial.getLast().seq();
                addLogs(events, initial.stream().map(LogStore.LogLine::text).toList());
            } else if (logFile != null) {
                try {
                    cursor.primeTail(logFile, tailLines);
                } catch (IOException e) {
                    log.debug("预读作业日志尾部失败: {}", logFile, e);
                }
            }
            return events;
        }

        /** 一次轮询：按原顺序产出 status（状态变化时）/ log / ping / end */
        List<BatchEvent> pollOnce() {
            List<BatchEvent> events = new ArrayList<>();
            BatchRun run = jobs.get(id);
            if (last == null || !Objects.equals(last.status(), run.status())) {
                events.add(new BatchEvent.Status(run));
                last = run;
                lastEmit = System.nanoTime();
            }

            if (switchToSharedIfReady(events)) {
                lastEmit = System.nanoTime();
            }
            List<String> lines = pollLogs();
            if (!lines.isEmpty()) {
                addLogs(events, lines);
                lastEmit = System.nanoTime();
                if (!useShared) {
                    localEmitted = true;
                }
            }

            // 未知/脏状态（BatchRunStatus.from 返回 null）也按终态收口：继续等只会让 SSE 永远挂起；
            // 状态库里那条 RUNNING 会由对账按心跳超时收掉，不需要这里替它编造状态。
            BatchRunStatus status = run.status();
            if (status == null || status.isTerminal()) {
                drainBeforeEnd(events);
                events.add(new BatchEvent.End(run));
                finished = true;
                return events;
            }
            if (System.nanoTime() - lastEmit > PING_EVERY.toNanos()) {
                events.add(new BatchEvent.Ping());
                lastEmit = System.nanoTime();
            }
            return events;
        }

        boolean finished() {
            return finished;
        }

        /** 终态前循环读空日志：只读两批时，积压超过 400 行的尾部会被 End 抢跑 */
        private void drainBeforeEnd(List<BatchEvent> events) {
            for (int poll = 0; poll < MAX_TERMINAL_POLLS; poll++) {
                switchToSharedIfReady(events);
                List<String> lines = pollLogs();
                if (lines.isEmpty()) {
                    return;
                }
                addLogs(events, lines);
            }
            log.warn("作业 {} 终态日志连读 {} 批仍未空，SSE 尾部可能不完整", id, MAX_TERMINAL_POLLS);
        }

        /**
         * 首帧共享日志为空时不能一锤定音：作业刚排队/刚启动，或请求落到非执行实例，后续日志才会出现。
         * 每轮惰性重探，一旦共享库有行就切过去；若此前已经从本机文件发过日志，则只补增量不回放历史，
         * 避免同一批日志在页面上出现两遍。
         *
         * @return 是否向流里发过历史日志
         */
        private boolean switchToSharedIfReady(List<BatchEvent> events) {
            if (useShared) {
                return false;
            }
            List<LogStore.LogLine> appeared = logStore.tail(id, tailLines);
            if (appeared.isEmpty()) {
                return false;
            }
            useShared = true;
            seq = appeared.getLast().seq();
            if (localEmitted) {
                return false;
            }
            addLogs(events, appeared.stream().map(LogStore.LogLine::text).toList());
            return true;
        }

        /** seq 是本条流已读到的最大序号，随实例更新，互不影响 */
        private List<String> pollLogs() {
            if (useShared) {
                List<LogStore.LogLine> fresh = logStore.since(id, seq, MAX_LINES_PER_POLL);
                if (!fresh.isEmpty()) {
                    seq = fresh.getLast().seq();
                    return fresh.stream().map(LogStore.LogLine::text).toList();
                }
                return List.of();
            }
            if (logFile == null) {
                return List.of();
            }
            try {
                return cursor.poll(logFile, MAX_LINES_PER_POLL);
            } catch (Exception e) {
                log.debug("读取作业日志失败: {}", logFile, e);
                return List.of("（日志读取失败：" + e.getMessage() + "）");
            }
        }

        private static void addLogs(List<BatchEvent> events, List<String> lines) {
            if (!lines.isEmpty()) {
                events.add(new BatchEvent.Log(lines));
            }
        }
    }
}
