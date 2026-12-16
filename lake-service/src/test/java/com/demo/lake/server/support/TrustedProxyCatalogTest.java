package com.demo.lake.server.support;

import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 可信代理列表：CIDR 匹配、默认不信任、非法条目忽略、只接受 IP 字面量。 */
class TrustedProxyCatalogTest {

    private static TrustedProxyCatalog catalog(String... entries) {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setTrustedProxies(List.of(entries));
        return new TrustedProxyCatalog(properties);
    }

    @Test
    void 默认不信任任何代理() {
        TrustedProxyCatalog empty = catalog();
        assertTrue(empty.isEmpty());
        assertFalse(empty.contains("10.0.0.1"));
    }

    @Test
    void CIDR与单IP都能命中() {
        TrustedProxyCatalog catalog = catalog("10.0.0.0/8", "172.16.0.1", "192.168.1.0/24");
        assertTrue(catalog.contains("10.1.2.3"));
        assertTrue(catalog.contains("172.16.0.1"));
        assertTrue(catalog.contains("192.168.1.77"));
        assertFalse(catalog.contains("172.16.0.2"));
        assertFalse(catalog.contains("192.168.2.1"));
        assertFalse(catalog.contains("not-an-ip"));
        assertFalse(catalog.contains(null));
    }

    @Test
    void 非法条目忽略且不影响其它条目() {
        TrustedProxyCatalog catalog = catalog("10.0.0.0/33", "hostname.local", "  ", "10.1.0.0/16");
        assertFalse(catalog.isEmpty());
        assertTrue(catalog.contains("10.1.9.9"));
        assertFalse(catalog.contains("10.0.0.1"));
    }

    @Test
    void IP字面量解析拒绝主机名() {
        assertTrue(TrustedProxyCatalog.parseIp("127.0.0.1") != null);
        assertTrue(TrustedProxyCatalog.parseIp("[::1]") != null);
        assertTrue(TrustedProxyCatalog.parseIp("example.com") == null);
        assertTrue(TrustedProxyCatalog.parseIp("") == null);
    }
}
