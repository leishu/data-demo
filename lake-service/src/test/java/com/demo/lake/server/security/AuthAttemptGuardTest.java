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

/** 认证失败的滑动窗口：按账号 + IP 与 IP 两个维度，到顶限速、窗口过期恢复、成功清空、可关闭。 */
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
        // 每次换账号名：账号桶各自只有 1 次，IP 桶到顶
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("user" + i, "10.0.0.1");
        }
        // IP 维度到顶：换账号名也挡得住（原子随机用户名绕过）
        assertTrue(guard.isLimited("viewer", "10.0.0.1"));
        assertFalse(guard.isLimited("viewer", "10.0.0.2"));
    }

    @Test
    void 账号维度到顶时换IP也挡得住() {
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(new LakeProperties(), new SimpleMeterRegistry(), clock);
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("viewer", "10.0.0." + (i + 1));
        }
        // 每次失败换了 IP，IP 桶各自只有 1 次；账号桶到顶 → 新 IP 也被限
        assertTrue(guard.isLimited("viewer", "10.0.0.99"));
        assertFalse(guard.isLimited("operator", "10.0.0.99"));
    }

    @Test
    void 窗口过期后自动恢复() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setAuthFailureWindowSeconds(10);
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(properties, new SimpleMeterRegistry(), clock);
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("viewer", "10.0.0.1");
        }
        assertTrue(guard.isLimited("viewer", "10.0.0.1"));
        clock.set(TimeUnit.SECONDS.toNanos(11));
        assertFalse(guard.isLimited("viewer", "10.0.0.1"));
    }

    @Test
    void 窗口内的旧失败会被挤出去() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setMaxAuthFailuresPerWindow(2);
        properties.getSecurity().setAuthFailureWindowSeconds(10);
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(properties, new SimpleMeterRegistry(), clock);
        guard.recordFailure("viewer", "10.0.0.1");
        guard.recordFailure("viewer", "10.0.0.1");
        assertTrue(guard.isLimited("viewer", "10.0.0.1"));
        clock.set(TimeUnit.SECONDS.toNanos(11));
        guard.recordFailure("viewer", "10.0.0.1");
        assertFalse(guard.isLimited("viewer", "10.0.0.1"));
    }

    @Test
    void 成功后只清账号不清IP且每次失败只计一次指标() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuthAttemptGuard guard = guard(new LakeProperties(), registry, new AtomicLong(0));
        guard.recordFailure("viewer", "10.0.0.1");
        assertEquals(1.0, registry.get("lake.auth.failed").counter().count());
        guard.clear("viewer");
        assertFalse(guard.isLimited("viewer", "10.0.0.1"));

        // 同一 IP 打满后，用另一个合法账号成功登录不能把 IP 维度计数清零
        for (int i = 0; i < 4; i++) {
            guard.recordFailure("other", "10.0.0.9");
        }
        guard.recordFailure("viewer", "10.0.0.9");
        assertTrue(guard.isLimited("viewer", "10.0.0.9"));
        guard.clear("viewer");
        assertTrue(guard.isLimited("viewer", "10.0.0.9"), "成功登录不应重置 IP 维度限速");
    }

    @Test
    void 桶数到上限时不清空全部计数() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setMaxAuthFailuresPerWindow(5);
        properties.getSecurity().setAuthFailureWindowSeconds(600);
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(properties, new SimpleMeterRegistry(), clock);
        // 先用大量随机账号把桶表填满，再让受害者 IP 打满：受害者必须仍受限
        for (int i = 0; i < 4096; i++) {
            clock.incrementAndGet();
            guard.recordFailure("filler-" + i, "10.9.0.1");
        }
        long victimClock = clock.incrementAndGet();
        for (int i = 0; i < 5; i++) {
            guard.recordFailure("victim", "10.0.0.5");
        }
        // 继续制造新桶，不能因为达到上限就整表清空把受害者计数也重置
        for (int i = 0; i < 100; i++) {
            clock.set(victimClock + i + 1);
            guard.recordFailure("more-" + i, "10.9.0.2");
        }
        clock.set(victimClock);
        assertTrue(guard.isLimited("victim", "10.0.0.5"));
    }

    @Test
    void 上限设零时关闭限速也不计入指标() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setMaxAuthFailuresPerWindow(0);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AuthAttemptGuard guard = guard(properties, registry, new AtomicLong(0));
        for (int i = 0; i < 10; i++) {
            guard.recordFailure("viewer", "10.0.0.1");
        }
        assertFalse(guard.isLimited("viewer", "10.0.0.1"));
        assertNull(registry.find("lake.auth.failed").counter());
    }

    @Test
    void 只给IP没有账号时只限该IP不全局锁死() {
        // external 模式下「缺身份头 / 错误共享密钥」只有 IP 可用，不能生成全局账号桶
        AtomicLong clock = new AtomicLong(0);
        AuthAttemptGuard guard = guard(new LakeProperties(), new SimpleMeterRegistry(), clock);
        for (int i = 0; i < 5; i++) {
            guard.recordFailure(null, "10.0.0.7");
        }
        assertTrue(guard.isLimited(null, "10.0.0.7"));
        assertFalse(guard.isLimited(null, "10.0.0.8"), "一个 IP 错密钥不能锁死其他 IP");
    }
}
