package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * 口令失败的按 IP 滑动窗口限速。
 *
 * <p>只管「猜错口令」：缺凭据、权限不足都不计数。local 模式下过滤器、登录页、
 * 登录态回显共用同一份状态，否则公开登录端点会把限速绕过去。</p>
 *
 * <p>{@code nanoTime} 保证时钟回拨不会让窗口突然失效；每个 IP 存的是不可变时间戳快照，
 * 读时无锁，写用 {@code compute} 按 key 串行，不会因为并发遍历抱异常。</p>
 */
@Component
public class AuthAttemptGuard {

    /** 追踪 IP 上限：超了就清空，demo 场景宁可短暂放开也不让内存无界增长 */
    private static final int MAX_TRACKED_IPS = 4096;

    private final LakeProperties properties;
    private final LakeMetrics metrics;
    private final LongSupplier clockNanos;
    private final ConcurrentHashMap<String, List<Long>> failuresByIp = new ConcurrentHashMap<>();

    // 有两个构造器（另一个是测试注入时钟用的），必须显式告诉 Spring 用哪个；
    // 否则容器找不到默认构造器，启动时报 No default constructor found。
    @Autowired
    public AuthAttemptGuard(LakeProperties properties, LakeMetrics metrics) {
        this(properties, metrics, System::nanoTime);
    }

    /** 包内可见：测试注入可控时钟，不必真的等一个窗口过去 */
    AuthAttemptGuard(LakeProperties properties, LakeMetrics metrics, LongSupplier clockNanos) {
        this.properties = properties;
        this.metrics = metrics;
        this.clockNanos = clockNanos;
    }

    /** 该 IP 是否已用满窗口；命中时调用方直接 429，不再做口令比较。 */
    public boolean isLimited(String ip) {
        if (maxFailures() <= 0) {
            return false;
        }
        return recent(ip, clockNanos.getAsLong()).size() >= maxFailures();
    }

    /** 记一次口令失败并累加指标；调用方随后按 {@link #isLimited(String)} 返回 401 或 429。 */
    public void recordFailure(String ip) {
        if (maxFailures() <= 0) {
            return;
        }
        metrics.authFailed();
        long now = clockNanos.getAsLong();
        if (failuresByIp.size() >= MAX_TRACKED_IPS) {
            failuresByIp.clear();
        }
        failuresByIp.compute(key(ip), (ignored, previous) -> {
            List<Long> window = previous == null ? new ArrayList<>() : new ArrayList<>(previous);
            window.removeIf(timestamp -> timestamp < now - windowNanos());
            window.add(now);
            return List.copyOf(window);
        });
    }

    /** 口令正确：清掉该 IP 的失败记录，别让用户被自己前面的手滑锁在门外。 */
    public void clear(String ip) {
        failuresByIp.remove(key(ip));
    }

    private List<Long> recent(String ip, long now) {
        List<Long> window = failuresByIp.get(key(ip));
        if (window == null) {
            return List.of();
        }
        long cutoff = now - windowNanos();
        return window.stream().filter(timestamp -> timestamp >= cutoff).toList();
    }

    private static String key(String ip) {
        return ip == null ? "-" : ip;
    }

    private int maxFailures() {
        return properties.getSecurity().getMaxAuthFailuresPerWindow();
    }

    private long windowNanos() {
        return TimeUnit.SECONDS.toNanos(Math.max(1, properties.getSecurity().getAuthFailureWindowSeconds()));
    }
}
