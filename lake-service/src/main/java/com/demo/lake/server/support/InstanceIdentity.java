package com.demo.lake.server.support;

import java.security.SecureRandom;

/**
 * 本实例标识：审计链的 {@code chain_id} 与排障用的 {@code instance_id}（G04_DESIGN §3.8.3）。
 *
 * <p>形态是 hostname + pid + 短随机：多实例各写各的链（{@code chain_id = instance_id}），
 * 跨实例不冲突，也不需要跨实例锁。进程内只算一次，重启就换新的链（旧链仍可校验）。</p>
 */
public final class InstanceIdentity {

    private static final String INSTANCE_ID = build();

    private InstanceIdentity() {
    }

    public static String id() {
        return INSTANCE_ID;
    }

    private static String build() {
        String host = System.getenv("HOSTNAME");
        if (host == null || host.isBlank()) {
            host = "localhost";
        }
        long pid = ProcessHandle.current().pid();
        int random = new SecureRandom().nextInt(0x10000);
        String raw = host + "-" + pid + "-" + String.format("%04x", random);
        return raw.length() <= 64 ? raw : raw.substring(0, 64);
    }
}
