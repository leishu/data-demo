package com.demo.lake.server.health;

import com.demo.lake.server.observability.store.AuditEventStore;
import com.demo.lake.server.observability.store.AuditEventWriter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.ReactiveHealthIndicator;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.util.Map;

/**
 * 把审计写入状态挂到 /actuator/health（G04_DESIGN §3.8.3）。
 *
 * <p>数据库不可用时业务接口不能 500（审计不是业务单点），但健康检查必须如实报 DOWN：
 * 写失败计数在涨、降级标记为真，监控与 K8s 才能区分「审计在丢」和「一切正常」。</p>
 */
@Component("audit")
@Slf4j
@RequiredArgsConstructor
public class AuditHealthIndicator implements ReactiveHealthIndicator {

    private final AuditEventWriter writer;
    private final AuditEventStore store;
    private final Scheduler blocking;

    @Override
    public Mono<Health> health() {
        return Mono.fromCallable(this::check).subscribeOn(blocking);
    }

    private Health check() {
        try {
            if (!writer.enabled()) {
                return Health.up().withDetail("store", "file").build();
            }
            if (writer.isDegraded() || !store.isReady()) {
                return Health.down()
                        .withDetail("error", store.lastError())
                        .withDetail("pending", writer.pendingCount())
                        .build();
            }
            return Health.up()
                    .withDetail("pending", writer.pendingCount())
                    .withDetails(Map.of("store", "db"))
                    .build();
        } catch (Exception e) {
            log.debug("审计健康检查失败", e);
            return Health.down().withDetail("error", String.valueOf(e.getMessage())).build();
        }
    }
}
