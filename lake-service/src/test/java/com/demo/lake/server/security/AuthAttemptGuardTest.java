package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 口令失败的按 IP 滑动窗口：到顶限速、窗口过期恢复、成功清空、可关闭。 */
class AuthAttemptGuardTest {

    private static AuthAttemptGuard guard(
            LakeProperties properties,
            SimpleMeterRegistry registry,
            AtomicLong clock) {
        return new AuthAttemptGuard(properties, new LakeMetrics(registry), clock::get);
    }

    @Test
    void Spring容器能按构造器注入创建() {
        // 单测都是手工 new，不会走 Spring 的构造器选择；这里用最小容器守住启动路径。
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(LakeProperties.class);
            context.registerBean(SimpleMeterRegistry.class);
            context.registerBean(LakeMetrics.class);
            context.registerBean(AuthAttemptGuard.class);
            context.refresh();

            assertNotNull(context.getBean(AuthAttemptGuard.class));
        }
    }

    @Test
    void 同一IP到顶后限速其他IP不受影响() {
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(new LakeProperties(), new SimpleMeterRegistry(), clock);
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("10.0.0.1");
        }
        assertTrue(guard.isLimited("10.0.0.1"));
        assertFalse(guard.isLimited("10.0.0.2"));
    }

    @Test
    void 窗口过期后自动恢复() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setAuthFailureWindowSeconds(10);
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(properties, new SimpleMeterRegistry(), clock);
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("10.0.0.1");
        }
        assertTrue(guard.isLimited("10.0.0.1"));
        clock.set(TimeUnit.SECONDS.toNanos(11));
        assertFalse(guard.isLimited("10.0.0.1"));
    }

    @Test
    void 窗口内的旧失败会被挤出去() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setMaxAuthFailuresPerWindow(2);
        properties.getSecurity().setAuthFailureWindowSeconds(10);
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(properties, new SimpleMeterRegistry(), clock);
        guard.recordFailure("10.0.0.1");
        guard.recordFailure("10.0.0.1");
        assertTrue(guard.isLimited("10.0.0.1"));
        clock.set(TimeUnit.SECONDS.toNanos(11));
        guard.recordFailure("10.0.0.1");
        assertFalse(guard.isLimited("10.0.0.1"));
    }

    @Test
    void 成功后清空且每次失败都计数() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuthAttemptGuard guard = guard(new LakeProperties(), registry, new AtomicLong(0));
        guard.recordFailure("10.0.0.1");
        assertEquals(1.0, registry.get("lake.auth.failed").counter().count());
        guard.clear("10.0.0.1");
        assertFalse(guard.isLimited("10.0.0.1"));
    }

    @Test
    void 上限设零时关闭限速也不计入指标() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setMaxAuthFailuresPerWindow(0);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuthAttemptGuard guard = guard(properties, registry, new AtomicLong(0));
        for (int i = 0; i < 10; i++) {
            guard.recordFailure("10.0.0.1");
        }
        assertFalse(guard.isLimited("10.0.0.1"));
        assertNull(registry.find("lake.auth.failed").counter());
    }
}
