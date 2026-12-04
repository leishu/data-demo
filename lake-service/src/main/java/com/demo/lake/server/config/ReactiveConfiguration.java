package com.demo.lake.server.config;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Hooks;

/**
 * Reactor 全局兜底：记录没有订阅者接收的异常。
 *
 * <p>当订阅者已经取消、或 {@code subscribe()} 没带错误消费者时，异常不会走
 * {@code onError}，而是进 Reactor 的 {@code onErrorDropped}——默认只在 reactor
 * 的 logger 下打一行，排查时很难定位到具体链路。这里统一挂一个 hook，
 * 至少让异常带着完整堆栈进服务日志；各订阅点仍应优先写局部错误处理。</p>
 */
@Configuration
@Slf4j
public class ReactiveConfiguration {

    @PostConstruct
    void installErrorDroppedHook() {
        Hooks.onErrorDropped(error ->
                log.error("Reactor 未消费异常（订阅者已取消或 subscribe 未带错误处理）", error));
    }
}
