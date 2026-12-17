package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.LakeMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * 认证失败的滑动窗口限速：按「账号 + IP」与「IP」两个维度计数，任一超限即拒绝（G04_DESIGN §3.1.5）。
 *
 * <p>只按账号会让攻击者用随机用户名绕过；只按 IP 会让 NAT 后的正常用户互相锁死，所以两个维度都要有，
 * 命中任一即 429。只管「认证失败」：缺凭据、权限不足都不计数。local 模式下过滤器、登录页、
 * 登录态回显共用同一份状态，否则公开登录端点会把限速绕过去；external 模式下错误共享密钥 /
 * 缺失或非法身份头 / 未知角色只按 IP 计数（网关契约没有可信账号维度，传 null 账号避免跨 IP
 * 全局锁死），local 凭据失败按账号 + IP 计数——否则网关密钥可被在线爆破。</p>
 *
 * <p>{@code nanoTime} 保证时钟回拨不会让窗口突然失效；每个桶存的是不可变时间戳快照，
 * 读时无锁，写用 {@code compute} 按 key 串行，不会因为并发遍历抛异常。</p>
 */
@Component
public class AuthAttemptGuard {

    /** 追踪桶上限：满了先清过期桶，再淘汰最旧的一条；绝不整表清空（整表清空会重置全部限速计数） */
    private static final int MAX_TRACKED_BUCKETS = 4096;
    private static final String ACCOUNT_PREFIX = "acct:";
    private static final String IP_PREFIX = "ip:";

    private final LakeProperties properties;
    private final LakeMetrics metrics;
    private final LongSupplier clockNanos;
    private final ConcurrentHashMap<String, List<Long>> failuresByBucket = new ConcurrentHashMap<>();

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

    /** 账号或 IP 任一维度已用满窗口；命中时调用方直接 429，不再做凭据比较。 */
    public boolean isLimited(
            String account,
            String ip) {
        if (maxFailures() <= 0) {
            return false;
        }
        long now = clockNanos.getAsLong();
        for (String bucket : buckets(account, ip)) {
            if (recent(bucket, now).size() >= maxFailures()) {
                return true;
            }
        }
        return false;
    }

    /** 记一次认证失败并累加指标；调用方随后按 {@link #isLimited(String, String)} 返回 401 或 429。 */
    public void recordFailure(
            String account,
            String ip) {
        if (maxFailures() <= 0) {
            return;
        }
        metrics.authFailed();
        long now = clockNanos.getAsLong();
        for (String bucket : buckets(account, ip)) {
            makeRoomFor(bucket, now);
            failuresByBucket.compute(bucket, (ignored, previous) -> {
                List<Long> window = previous == null ? new ArrayList<>() : new ArrayList<>(previous);
                window.removeIf(timestamp -> timestamp < now - windowNanos());
                window.add(now);
                return List.copyOf(window);
            });
        }
    }

    /**
     * 凭据正确：只清这个账号的失败记录，别让用户被自己前面的手滑锁在门外。
     *
     * <p>IP 维度故意保留：否则攻击者只要拿一个合法低权限账号登录一次，就能把该 IP 的
     * IP 级失败计数清零，绕过针对随机用户名 / 错密钥的限速。</p>
     */
    public void clear(String account) {
        if (account == null || account.isBlank()) {
            return;
        }
        failuresByBucket.remove(ACCOUNT_PREFIX + account);
    }

    /** 新增桶前控制容量：先清过期，仍满则只淘汰最旧的一条，不整表清空 */
    private void makeRoomFor(
            String bucket,
            long now) {
        if (failuresByBucket.containsKey(bucket) || failuresByBucket.size() < MAX_TRACKED_BUCKETS) {
            return;
        }
        long cutoff = now - windowNanos();
        failuresByBucket.entrySet().removeIf(entry -> entry.getValue().stream()
                .allMatch(timestamp -> timestamp < cutoff));
        if (failuresByBucket.size() < MAX_TRACKED_BUCKETS) {
            return;
        }
        String oldestBucket = null;
        long oldestTimestamp = Long.MAX_VALUE;
        for (Map.Entry<String, List<Long>> entry : failuresByBucket.entrySet()) {
            List<Long> window = entry.getValue();
            long lastTimestamp = window.isEmpty() ? Long.MIN_VALUE : window.getLast();
            if (lastTimestamp < oldestTimestamp) {
                oldestTimestamp = lastTimestamp;
                oldestBucket = entry.getKey();
            }
        }
        if (oldestBucket != null) {
            failuresByBucket.remove(oldestBucket);
        }
    }

    private List<Long> recent(
            String bucket,
            long now) {
        List<Long> window = failuresByBucket.get(bucket);
        if (window == null) {
            return List.of();
        }
        long cutoff = now - windowNanos();
        return window.stream().filter(timestamp -> timestamp >= cutoff).toList();
    }

    private static List<String> buckets(
            String account,
            String ip) {
        List<String> buckets = new ArrayList<>(2);
        if (account != null && !account.isBlank()) {
            buckets.add(ACCOUNT_PREFIX + account);
        }
        if (ip != null && !ip.isBlank()) {
            buckets.add(IP_PREFIX + ip);
        }
        return buckets;
    }

    private int maxFailures() {
        return properties.getSecurity().getMaxAuthFailuresPerWindow();
    }

    private long windowNanos() {
        return TimeUnit.SECONDS.toNanos(Math.max(1, properties.getSecurity().getAuthFailureWindowSeconds()));
    }
}
