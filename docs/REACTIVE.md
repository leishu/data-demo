# REACTIVE — Mono / Flux 用法说明

面向要改 `lake-service` 的人。本文不是 Reactor 教程，而是**本仓库里 Mono/Flux 的用法清单**：哪种场景用哪个算子、为什么这样写、代码在哪。读完应该能判断「新代码该返回 Mono 还是 Flux、要不要切线程、取消和异常怎么收尾」。

相关文档：[ARCHITECTURE.md](ARCHITECTURE.md)（服务为什么是响应式的）、[CONCURRENCY.md](CONCURRENCY.md)（配额与并发）、[lake-service/AGENTS.md](../lake-service/AGENTS.md)（模块约定）。

---

## 0. 先记住 6 条约定

1. **Controller 一律返回 `Mono` / `Flux`**，不返回阻塞计算后的结果。
2. **阻塞 IO 一律 `Mono.fromCallable(...).subscribeOn(blocking)`**；`blocking` 是虚拟线程调度器（`LakeConfiguration#blockingScheduler`）。
3. **纯内存计算用 `Mono.fromSupplier` / `Mono.just`**，不要为了“响应式”而切线程。
4. **请求链路禁止 `block()` / `Thread.sleep`**；后台采集线程可以 block（见 `GovernanceMetrics`）。
5. **错误统一交给异常处理**：普通接口由 `ApiExceptionHandler` + `ErrorMapper` 映射；SSE 在首个事件前可返回真实 HTTP 状态码，之后只能发一条 `error` 事件。
6. **有借有还**：配额这类资源用 `usingWhen` 绑定生命周期，完成 / 出错 / 客户端取消都会释放。

---

## 1. Mono 还是 Flux

| 语义 | 类型 | 本仓库例子 |
|---|---|---|
| 0..1 个结果 | `Mono<T>` | `Mono<QueryResult>`、`Mono<List<TableInfo>>`、`Mono<Health>` |
| 只有完成信号 | `Mono<Void>` | `WebFilter#filter`、`QueryQuotaService#release` |
| 框架响应对象 | `Mono<ServerResponse>` | `WebConfig#toIndex` |
| 0..N 个事件 | `Flux<T>` | `Flux<QueryEvent>`（查询流）、`Flux<BatchEvent>`（作业日志流） |
| 包装成 SSE | `Flux<ServerSentEvent<T>>` | `QueryController#queryStream`、`BatchController#runEvents` |
| 周期产生值 | `Flux<Long>` / `Flux<RunsView>` | `Flux.interval` 驱动的调度与轮询 |

判断口诀：**一次请求一个结果 → Mono；一条连接多个事件 / 周期任务 → Flux。**

不要用 `Flux<QueryResult>` 表达“一次查询”，那会把“单值”语义丢掉，错误处理和取消都会变复杂。

---

## 2. 创建方式速查

| 场景 | 写法 | 代码位置 |
|---|---|---|
| 编译期常量 / 纯内存 | `Mono.just`、`Mono.fromSupplier` | `SemanticController#definitions`、`AuthController#session` |
| 阻塞调用（JDBC、读文件、等子进程） | `Mono.fromCallable` + `subscribeOn(blocking)` | `QueryService#query`、`AuditController#text` |
| 只执行、不关心返回值 | `Mono.fromRunnable` + `subscribeOn(blocking)` | `QueryController#auditCancelled`、`QueryQuotaService#release` |
| 订阅时才生成状态 | `Mono.defer` | `QueryQuotaService#acquire`、`BatchJobService#streamList` |
| 延时 / 超时 | `Mono.delay` | 配额等待的 deadline |
| 连续多条事件 | `Flux.create` | `QueryService#streamQuery` |
| 固定间隔 | `Flux.interval` | 调度器、心跳、列表轮询 |
| 已知序列拼接 | `Flux.concat`、`Flux.mergeWith` | 首帧 + 轮询、数据流 + ping |
| 失败 | `Mono.error` / `Flux.error` | 参数校验、首事件前失败 |
| 空结果 | `Mono.empty()` / `Flux.empty()` | 定时任务吞掉异常后继续 |

两个容易踩的点：

- **`Mono.fromCallable` 返回 `null` 会变成 empty**，不是 `Mono.just(null)`（`just(null)` 直接 NPE）。配额代码因此用 `Attempt` 记录包了一层，见 `QueryQuotaService` 末尾注释。
- **`Mono.just(...)` 在组装时就求值**。需要“每次订阅重新算”时用 `Mono.defer`，否则 deadline、UUID、缓存快照都会被多个订阅共用。

---

## 3. 阻塞隔离：为什么到处是 `subscribeOn(blocking)`

WebFlux 的请求跑在 Reactor Netty 事件循环上。在事件循环里做 `getConnection()`、`rs.next()`、`process.waitFor()`，一个慢查询就能让整个服务不响应。

调度器在 `LakeConfiguration`：

```java
@Bean(destroyMethod = "dispose")
public Scheduler blockingScheduler() {
    return Schedulers.fromExecutorService(
            Executors.newVirtualThreadPerTaskExecutor(), "lake-blocking");
}
```

用虚拟线程而不是固定线程池：阻塞 JDBC 和子进程等待都是“线程在睡等结果”，虚拟线程几乎不占平台线程，也不用猜池大小。

标准写法：

```java
return Mono.fromCallable(() -> execute(sql, maxRows))
        .subscribeOn(blocking);
```

### 3.1 `subscribeOn` 放在哪一层

`subscribeOn` 影响的是**整条上游链**在哪个线程订阅/执行。所以：

- Service 已经返回“已调度”的 `Mono`（如 `QueryService#listTablesQuiet`）时，Controller 直接 `.map(...)` 即可；`map` 会在上游发信号的线程（也就是 blocking 线程）上执行，不需要再套一次 `subscribeOn`。`GovernanceService#assets` 就是这种写法。
- 如果 `map` 里又做了**新的阻塞调用**，要单独再 `subscribeOn`，否则会跑在调用方线程上。本项目目前没有这种写法，新增时注意。

### 3.2 为什么几乎不用 `publishOn`

全仓库只用 `subscribeOn`，没有 `publishOn`。原因是链路里的阻塞点是“整段调用”（一次 JDBC 查询、一次文件读），不是“流中间的某一步”；用 `publishOn` 把后续算子切走，反而容易把阻塞 IO 又拉回事件循环。需要切换线程时，优先把阻塞段整体包成 `fromCallable` + `subscribeOn`。

### 3.3 取消回调里的阻塞 IO

客户端断开时，`doOnCancel` 跑在事件循环上。审计要写文件 / 数据库，必须再卸一次：

```java
Mono.fromRunnable(() -> {
            metrics.queryExecuted(false, 0, 0);
            auditQuery(actor, ip, sql, "cancelled", 0);
        })
        .subscribeOn(blocking)
        .subscribe(ignored -> { }, e -> log.warn("记录查询取消失败: {}", e.getMessage()));
```

`subscribe()` 一定要带错误处理，否则异常会进 `Operators.onErrorDropped`，淹没在日志里。项目另外在 `ReactiveConfiguration` 注册了 `Hooks.onErrorDropped` 作为最后一道兜底：漏掉的异常会带完整堆栈进服务日志，但**它只能兜底，不能替代局部的错误消费者**——局部处理才知道是哪个请求、哪个 actor。

### 3.4 不是所有周期任务都用 Flux

项目里有两套定时风格，各有理由：

- **需要背压 / 取消语义**：`Flux.interval + onBackpressureLatest + concatMap(..., 1)`，见第 6 节。
- **简单固定间隔采集**：普通虚拟线程 + `Thread.sleep`，见 `IcebergTableMetrics`、`GovernanceMetrics`。这类任务没有下游、没有背压，用 Flux 只是多一层。

后台线程里 `block(Duration)` 是允许的（`GovernanceMetrics` 调 `DqResultService#latestPerCheck`），因为不在请求链路上。

---

## 4. 生命周期与副作用

### 4.1 `doOnSuccess` / `doOnError` / `doOnCancel` / `doFinally`

查询接口用它们做指标和审计（`QueryController#query`）：

```java
return queryService.queryWithQuota(actor, request.sql(), request.maxRows())
        .doOnSuccess(result -> { ... })
        .doOnError(e -> { ... })
        .doOnCancel(() -> { if (!settled.get()) auditCancelled(...); });
```

`settled` 是必须的：有终态后框架还可能 cancel 一次做收尾，不能把它误记成“客户端主动断开”。

`doFinally(SignalType)` 在完成 / 错误 / 取消时都会执行，适合做清理。`WebAccessLogFilter` 用它统计整段 SSE 的耗时，并区分 `CANCEL`：

```java
return chain.filter(tracked)
        .doOnError(errorRef::set)
        .doFinally(signal -> logAccess(exchange, method, target, startNanos, signal, errorRef.get()));
```

注意 `SignalType` 只有 `ON_COMPLETE` / `ON_ERROR` / `CANCEL`，不要用 `doFinally` 判断“成功”，成功判断用 `doOnSuccess`。

### 4.2 `usingWhen`：配额的借还

`QueryService` 的 `*WithQuota` 方法统一这样写：

```java
return Mono.usingWhen(
        quotas.acquire(client),
        permit -> query(sql, maxRows),
        quotas::release);
```

`Flux` 版本同理：

```java
return Flux.usingWhen(
        quotas.acquire(client),
        permit -> streamQuery(sql, maxRows),
        quotas::release);
```

`usingWhen` 保证正常完成、出错、下游取消都会调用 release。`Permit#close` 用 `AtomicBoolean` 做了幂等，重复释放不会多扣。

`acquire` 本身还可能等待（并发满时等名额），细节见第 8 节。

---

## 5. SSE 流式查询：`Flux.create` 的完整链路

### 5.1 事件模型

`QueryEvent` 是 sealed interface，定义四种事件（`query/model/QueryEvent.java`）：

```
meta → rows（多批）→ done
                  ↘ error
```

`type()` 同时作为 SSE 的 `event:` 名和 JSON 字段，兼容 `EventSource` 与 fetch 手工解帧两种客户端。

### 5.2 为什么用 `Flux.create`

`QueryService#streamQuery` 是一条“边读 `ResultSet` 边发”的循环，天然多个元素，用 `Flux.create` 最直接：

```java
Flux.<QueryEvent>create(sink -> {
    ...
    while (rs.next()) {
        if (sink.isCancelled()) {
            stmt.cancel();
            return;
        }
        batch.add(readRow(rs, columnCount));
        if (batch.size() >= STREAM_BATCH_ROWS) {
            sink.next(new QueryEvent.Rows(List.copyOf(batch)));
            batch.clear();
        }
    }
    ...
    sink.complete();
}, FluxSink.OverflowStrategy.BUFFER).subscribeOn(blocking);
```

几个关键点：

| 点 | 做法 | 原因 |
|---|---|---|
| 批大小 | `STREAM_BATCH_ROWS = 200` | 太小帧数爆炸，太大首屏等得久 |
| 批数据复制 | `List.copyOf(batch)` 后再 `clear()` | 否则 sink 拿到的是同一个正在被清空的 list |
| 背压 | `OverflowStrategy.BUFFER` + 双重上界 | 下游不能按需 request；`maxRows` 卡行数，`max-result-chars` 卡字符数 |
| 取消 | `sink.onCancel(() -> stmt.cancel())` + 循环里 `isCancelled()` | 浏览器关页后别让 Trino 继续白算 |
| 取消线程 | `Mono.fromRunnable(...).subscribeOn(blocking).subscribe()` | 取消信号在事件循环上，`Statement.cancel()` 是阻塞 JDBC |
| 异常 | `sink.error(translate(e))` | 已发事件后只能降级成 error 事件 |

注意 `sink.onCancel` 里用 `AtomicReference<Statement>` 取当前语句：取消可能发生在语句创建之前，也可能发生在 `finally` 清空之后。

### 5.3 缓冲上界：行数不是字节数

`maxRows` 在服务端是硬限制：`limit = min(request.maxRows, lake.query.max-rows)`，客户端只能调小，不能绕过配置。但**行数上界不等于内存上界**——1000 行、每行 1MB 的 JSON 同样能把 `BUFFER` 撑到 GB 级。

所以 `QueryService` 在行数之外又加了一道字符预算（`lake.query.max-result-chars`，默认 16M 字符），同步与流式共用：

- 每行渲染后先算 `rowChars`；
- `usedChars + rowChars > maxResultChars` 时停止读取，`truncated = true`；
- 命中预算会打一条 WARN，带 `sql_fp`，便于定位是哪条查询。

这样 `BUFFER` 的占用上界是 `min(maxRows, maxResultChars / 单行字符数)`，不再依赖“行都很窄”这个隐含假设。

### 5.4 Controller 侧：`ServerSentEvent` 映射与错误降级

```java
return queryService.streamQueryWithQuota(actor, request.sql(), request.maxRows())
        .map(ev -> ServerSentEvent.builder(ev).event(ev.type()).build())
        .doOnNext(sse -> started.set(true))
        .onErrorResume(e -> {
            if (!started.get()) {
                return Flux.error(e);          // 还没发事件：交给统一异常处理，返回 429/400/503
            }
            ErrorMapper.Mapped mapped = ErrorMapper.map(e);
            return Flux.just(ServerSentEvent.<QueryEvent>builder(
                            new QueryEvent.Error(mapped.status().value(), mapped.message(), mapped.hint()))
                    .event("error")
                    .build());
        })
        ...
```

**SSE 的错误语义**：响应头一旦在第一个事件时提交，状态码就固定是 200；之后的错误只能变成流里的事件。所以 `started` 这个标志决定走哪条路。`doOnError` 里也要补审计；`doOnCancel` 里用 `settled` 防止重复。

### 5.5 前端为什么不用 `EventSource`

`lake-ui/src/api.js` 的 `openSse` 用 `fetch` + `ReadableStream` 手工解帧，原因有两个：

1. SQL 走 POST，不能塞进 query string；
2. `EventSource` 不能带 `Authorization` 头，显式登录后无法鉴权。

前端还负责 `AbortController`：用户关页 / 点取消时 abort，服务端 `sink.onCancel` 收到后取消 Trino 语句。

---

## 6. 定时与轮询

### 6.1 标准模板：`interval + onBackpressureLatest + concatMap(..., 1)`

`JobDispatcher`、`BatchJobService` 的心跳 / 对账、运行列表轮询都用这个模板：

```java
Flux.interval(Duration.ofSeconds(2))
        .onBackpressureLatest()
        .concatMap(tick -> Mono.fromCallable(() -> list(STREAM_LIMIT))
                .subscribeOn(blocking), 1)
```

含义：

- `interval` 只负责“到点发一个 tick”，本身不碰阻塞 IO；
- `concatMap(..., 1)` 保证同一时刻只有一轮在跑，上一轮没跑完时新 tick 排队；
- `onBackpressureLatest` 把排队压成“只保留最新一个 tick”，避免状态库慢时积压成突发。

对比：用 `flatMap` 会让多轮并发跑，可能重复执行、互相覆盖，甚至把连接池打满。

### 6.2 `repeatWhen` + `takeUntil`：先立即、后间隔、终态停

`BatchWatcher#watchOnce` 监视一次作业运行：

```java
Flux<BatchEvent> polls = Mono.fromCallable(state::pollOnce)
        .subscribeOn(blocking)
        .repeatWhen(again -> again.delayElements(Duration.ofMillis(POLL_MILLIS)))
        .takeUntil(events -> state.finished())
        .flatMapIterable(events -> events);
```

- `repeatWhen` 保证首轮立即执行，之后每轮延迟 `POLL_MILLIS`；
- `takeUntil` 收到含 `End` 的那批就完成，并取消还没触发的下一轮 timer；
- 取消时直接 dispose timer，不需要手动检查取消标志。

### 6.3 `Flux.interval` 做心跳

`BatchController#runEvents` 把数据流和 ping 合并：

```java
return jobService.streamList(limit)
        .map(view -> ServerSentEvent.builder(view).event("runs").id(version(view)).build())
        .mergeWith(Flux.interval(Duration.ofSeconds(10))
                .map(tick -> ServerSentEvent.<RunsView>builder().comment("ping").build()));
```

心跳流不会完成，所以这条 SSE 会一直保持到客户端断开——这是列表页想要的行为。**如果给一次性响应加这种 `mergeWith(interval)`，连接永远不会关，别照抄到普通接口。**

### 6.4 定时任务的启停

用 `Disposable.Composite` 收口，`@PostConstruct` 启动、`@PreDestroy` 释放：

```java
private final Disposable.Composite timer = Disposables.composite();

@PostConstruct
void start() {
    timer.add(Flux.interval(...).concatMap(...).subscribe());
}

@PreDestroy
void shutdown() {
    timer.dispose();
}
```

见 `JobDispatcher`、`BatchJobService`。不加 `dispose()` 的话，测试或热部署会留下后台轮询。

---

## 7. 多订阅者共享一条源流

### 7.1 `share()` 的语义

`share()` = `publish().refCount()`：

- 第一个订阅者到来时启动上游；
- 后续订阅者共享同一份上游；
- 最后一个订阅者取消时取消上游；
- **不重放历史**，后加入的订阅者看不到已经发过的事件。

### 7.2 `BatchWatcher`：同一 runId 的多标签页

```java
Flux<BatchEvent> source = shared.computeIfAbsent(key, ignored -> watchOnce(id, tail)
        .doOnNext(event -> {
            if (event instanceof BatchEvent.Status status) {
                latestStatusByKey.put(key, status);
            }
        })
        .doFinally(signal -> {
            shared.remove(key);
            latestStatusByKey.remove(key);
        })
        .share());
```

要点：

- key 是 `(runId, tail)`，不同回放行数是不同源；
- `doFinally` 必须挂在 `share()` **之前**：它随共享源的生命周期走，最后一个订阅者离开 / 源终态时只回调一次，正好清缓存；挂在 `share()` 之后会被任意一个订阅者的离开误触发；
- `share()` 不重放，所以额外用 `latestStatusByKey` 给后加入者补一条最新 `Status`；
- 补首帧用 `Flux.concat(Flux.defer(() -> ...), source)`：`defer` 让缓存值在订阅时读取，而不是组装时。

### 7.3 `BatchJobService`：列表 SSE 的共享源

```java
sharedRuns = Flux.defer(() -> {
    Mono<RunsView> first = Mono.fromCallable(() -> list(STREAM_LIMIT)).subscribeOn(blocking);
    Flux<RunsView> polls = Flux.interval(Duration.ofSeconds(2))
            .onBackpressureLatest()
            .concatMap(tick -> Mono.fromCallable(() -> list(STREAM_LIMIT)).subscribeOn(blocking), 1);
    return Flux.concat(first, polls).distinctUntilChanged(BatchJobService::version);
})
        .doOnNext(view -> latestRuns = view)
        .doFinally(signal -> latestRuns = null)
        .share();
```

- 懒初始化，`synchronized` 保护 `sharedRuns` 只建一次；
- `latestRuns` 给后加入的订阅者补首帧；
- `distinctUntilChanged(version)` 内容没变就不推，避免每 2 秒刷一帧；
- 每个订阅者再按自己的 `limit` 截断，共享源只取一次 100 条。

---

## 8. 错误处理、降级与重试

### 8.1 `onErrorResume`：降级而不是终止

三种典型用法：

| 场景 | 写法 | 目的 |
|---|---|---|
| SSE 已发事件后出错 | 返回一条 `error` 事件 | 响应已提交，只能流内报错 |
| 定时任务单轮失败 | `log.warn` + `Mono.empty()` | 不让一轮失败把整个 interval 取消 |
| 指标采集失败 | 保留上一次 gauge，直接 `return` | 不能把真实告警清零 |

定时任务的写法（`JobDispatcher`）：

```java
.concatMap(tick -> Mono.fromCallable(() -> {
            dispatch();
            return true;
        }).onErrorResume(e -> {
            log.warn("调度扫描失败: {}", e.getMessage());
            return Mono.empty();
        }).subscribeOn(blocking), 1)
```

注意：`onErrorResume` 会把异常吞掉，**只适用于“下一轮还能再来”的场景**。用户请求上的配额 429、SQL 400 不能这样吞，必须原样抛给 `ErrorMapper`。

### 8.2 `retryWhen` + 自定义异常：只重试“名额忙”

`QueryQuotaService#acquire` 的等待逻辑：

```java
return Mono.defer(() -> {
            long deadline = System.currentTimeMillis() + lockTimeoutMs;
            String permitId = UUID.randomUUID().toString();
            return Mono.defer(() -> { ... tryOnce ... })
                    .retryWhen(Retry.withThrowable(errors -> errors.concatMap(failure -> {
                        if (!(failure instanceof SlotBusy busy)) {
                            return Mono.error(failure);   // rate-limit 等立即透传
                        }
                        ...
                        Mono<Object> awakened = listening
                                ? registerWaiter(busy.observedSeq())
                                : Mono.delay(...).then(Mono.just(WAKE));
                        Mono<Object> timeout = Mono.delay(Duration.ofMillis(remaining))
                                .then(Mono.error(concurrencyExceeded(maxConcurrent)));
                        return Mono.firstWithSignal(awakened, timeout);
                    })));
});
```

要点：

- **外层 `defer`** 每次订阅生成 deadline / permitId；**内层 `defer`** 每次重试重新读通知序号；
- 只有 `SlotBusy` 重试，限流错误立即失败（否则 429 会变成无限等待）；
- `Mono.firstWithSignal(awakened, timeout)` 让“被通知”和“超时”竞速，谁先到用谁，另一个自动取消；
- 通知可能丢失（LISTEN 重连 / 重启），所以保留应用层 deadline 兜底。

### 8.3 `Sinks.One`：一次唤醒一个等待者

```java
private static final class Waiter {
    final Mono<Object> signal;
    private final Sinks.One<Object> sink = Sinks.one();

    Waiter() {
        this.signal = sink.asMono();
    }

    boolean wake() {
        return sink.tryEmitValue(WAKE).isSuccess();
    }
}
```

`Sinks.One` 只成功发出一次，`tryEmitValue` 的返回值用来判断“这个等待者是否真的被唤醒”，避免惊群。等待者取消时 `doFinally` 自动出队。

### 8.4 `ErrorMapper` 只映射、不改语义

`ErrorMapper.map` 负责把领域异常翻成 HTTP 状态：

- `InvalidQueryException` / `InvalidSemanticQueryException` / `QueryFailedException` → 400
- `QueryQuotaExceededException` → 429
- `TrinoUnavailableException` → 503

不要为了“让流不报错”把 429 包成 503 或 500；配额是客户端问题，状态码要准确。SSE 场景下用 `mapped.status().value()` 写进 `QueryEvent.Error`。

---

## 9. 框架接口里的 Mono / Flux

### 9.1 `WebFilter`：`Mono<Void>`

三个全局过滤器都返回 `Mono<Void>`，靠 `@Order` 决定顺序：

| 顺序 | 过滤器 | 作用 |
|---|---|---|
| `HIGHEST_PRECEDENCE` | `SecurityHeadersFilter` | 先挂 CSP / nosniff 等头，401/403 也带上 |
| `+1` | `WebAccessLogFilter` | 记录每个请求，SSE 记整段流时长 |
| `+2` | `ApiAuthWebFilter` | Basic / 网关头鉴权，失败直接写响应 |

鉴权通过后把身份塞进 exchange：

```java
Mono<Void> chainResult = chain.filter(
        exchange.mutate().principal(Mono.just(principal)).build());
```

拒绝时不是抛异常，而是直接写响应：

```java
return response.writeWith(
        Mono.just(response.bufferFactory().wrap(json.getBytes(StandardCharsets.UTF_8))));
```

这样 401/403 的 JSON 体和 `WWW-Authenticate` 头完全可控。

### 9.2 `RouterFunction`：`Mono<ServerResponse>`

`WebConfig` 把 `/ui`、`/ui/` 重定向到 Vue 入口：

```java
return RouterFunctions.route()
        .GET("/ui", request -> toIndex())
        .GET("/ui/", request -> toIndex())
        .build();

private static Mono<ServerResponse> toIndex() {
    return ServerResponse.temporaryRedirect(URI.create("/ui/index.html")).build();
}
```

### 9.3 `ReactiveHealthIndicator`：`Mono<Health>`

`TrinoHealthIndicator` 必须用响应式版本：健康检查跑在事件循环上，Trino 挂掉时 `getConnection()` 会阻塞到连接超时，同步实现会堵住事件循环。

```java
@Override
public Mono<Health> health() {
    return Mono.fromCallable(this::check).subscribeOn(blocking);
}
```

---

## 10. 测试写法

项目**没有引 `reactor-test`**，单测统一用阻塞断言：

```java
QueryResult result = service.queryWithQuota("tester", "select 1", 10).block();
List<ServerSentEvent<QueryEvent>> events = controller.queryStream(...).collectList().block();
assertThrows(QueryQuotaExceededException.class, () -> flux.blockLast());
```

约定：

- 用 `Schedulers.immediate()` 替换 `blocking`，让订阅同步执行（`QueryServiceTest`、`QueryControllerStreamErrorTest`）；
- Mock/Stub 直接返回 `Mono.just(...)`、`Mono.error(...)`、`Flux.just(...)`、`Flux.error(...)`；
- SSE 的错误语义专门有两个用例：首事件前失败抛异常，首事件后失败降级为 `error` 事件；
- 测 `Mono<Void>` 用 `.block()`，测 `Flux` 用 `.collectList().block()` 或 `.blockLast()`。

不引 `reactor-test` 是刻意选择：项目里的响应式链都很短，`block()` 足够；引入 `StepVerifier` 会增加测试写法分歧。

---

## 11. 易错点清单

| 现象 | 根因 | 正确做法 |
|---|---|---|
| 服务偶发整体卡住 | 在事件循环上做 JDBC / 文件 / 子进程 | `fromCallable` + `subscribeOn(blocking)` |
| `Mono` 里拿到 `null` 后直接 empty | `fromCallable` 把 null 当空 | 用记录类包一层，或 `switchIfEmpty` 显式处理 |
| 多个订阅者拿到同一个 deadline / permitId | 在组装时求值 | 用 `Mono.defer` 延迟到订阅时 |
| 后开的 SSE 看不到当前状态 | `share()` 不重放 | 缓存最新值 + `Flux.defer` 补首帧 |
| 共享流被一个订阅者提前清掉 | `doFinally` 挂在 `share()` 之后 | 挂在 `share()` 之前 |
| 定时任务越跑越堆 | 用 `flatMap` / 没有背压 | `onBackpressureLatest` + `concatMap(..., 1)` |
| 一轮失败后定时任务再也不跑 | 异常冒到 `interval` 外层 | 单轮 `onErrorResume` + `Mono.empty()` |
| 429 被吞成 503 / 500 | 在错误处理里“兜底”过度 | 交给 `ErrorMapper`，保留状态码 |
| 客户端断开后 Trino 还在算 | 只检查 `isCancelled()`，没 `stmt.cancel()` | `sink.onCancel` + 循环内双检查 |
| 宽行把 SSE/JSON 缓冲撑爆 | 只限行数，没限字节/字符 | `max-result-chars` 字符预算 |
| 只看到 `onErrorDropped`，定位不到请求 | `subscribe()` 没带错误消费者 | 局部加错误消费者；全局 hook 只兜底 |
| 日志流拿到被清空的批次 | 直接传可变 `List` 给 sink | `List.copyOf` 后再 clear |
| 配额泄漏 | 没用 `usingWhen` / release 不幂等 | `usingWhen` + `AtomicBoolean` |
| 有终态后又记一条 cancelled | 框架收尾也会 cancel | `settled` 标志 |
| 列表 SSE 永远不关 | `mergeWith(Flux.interval)` 不会完成 | 只给“持续推送”的接口加心跳 |
| 测试里线程乱跳 | 用了真实 `blocking` 调度器 | 测试注入 `Schedulers.immediate()` |

---

## 12. 文件索引

| 文件 | 用到的模式 |
|---|---|
| `query/service/QueryService.java` | `fromCallable` + `subscribeOn`、`Flux.create`、`usingWhen`、`map`、取消 |
| `query/service/QueryQuotaService.java` | `defer`、`retryWhen`、`firstWithSignal`、`Mono.delay`、`Sinks.One`、`fromRunnable` |
| `controller/QueryController.java` | `Mono` 返回、`Flux<ServerSentEvent>`、`doOnSuccess/Error/Cancel`、`onErrorResume` |
| `controller/BatchController.java` | `Flux<ServerSentEvent>`、`mergeWith(interval)`、`fromCallable` |
| `controller/AuditController.java` | `fromSupplier`（内存）、`fromCallable + subscribeOn`（JDBC） |
| `controller/AuthController.java` | `fromSupplier`（纯内存） |
| `controller/SemanticController.java` | `Mono.just`（常量）、`fromSupplier`（渲染） |
| `batch/service/JobDispatcher.java` | `Flux.interval` + `onBackpressureLatest` + `concatMap` + `Disposable.Composite` |
| `batch/service/BatchJobService.java` | 同上、`Flux.defer`、`share`、`distinctUntilChanged`、`doFinally` |
| `batch/service/BatchWatcher.java` | `flatMapMany`、`repeatWhen`、`takeUntil`、`share`、`Flux.concat` |
| `filter/SecurityHeadersFilter.java` | `WebFilter` + `Mono<Void>` |
| `filter/WebAccessLogFilter.java` | `doOnError`、`doFinally`、`SignalType.CANCEL` |
| `security/ApiAuthWebFilter.java` | `chain.filter`、`exchange.mutate().principal`、`writeWith(Mono.just(...))` |
| `config/WebConfig.java` | `RouterFunction` + `Mono<ServerResponse>` |
| `config/LakeConfiguration.java` | 虚拟线程 `Scheduler` bean |
| `config/ReactiveConfiguration.java` | `Hooks.onErrorDropped` 全局兜底 |
| `health/TrinoHealthIndicator.java` | `ReactiveHealthIndicator` + `Mono<Health>` |
| `observability/service/GovernanceMetrics.java` | 后台线程里 `block(Duration)`（允许） |

---

## 13. 新增端点自查

1. 这个接口是“一个结果”还是“多个事件”？→ 选 `Mono` 或 `Flux`。
2. 有没有 JDBC / 文件 / 子进程？→ 包 `fromCallable` + `subscribeOn(blocking)`。
3. 有没有资源要借还？→ `usingWhen`，release 做幂等。
4. 客户端取消时要不要停上游？→ `doOnCancel` / `sink.onCancel` + `stmt.cancel()`。
5. 出错时响应提交了吗？→ 没提交就抛给统一异常；已提交就发 `error` 事件。
6. 会不会有多个订阅者？→ 需要共享就 `share()`，并想清楚“后加入者怎么补首帧”和“谁清缓存”。
7. 定时任务会不会重叠？→ `onBackpressureLatest` + `concatMap(..., 1)`。
8. 结果集可能很宽吗？→ 行数之外还有 `max-result-chars` 字符预算，别只依赖 `maxRows`。
9. 测试能不能用 `Schedulers.immediate()` + `block()` 覆盖？→ 能就别引新依赖。
