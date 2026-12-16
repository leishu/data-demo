package com.demo.lake.server.support;

import com.demo.lake.server.config.LakeProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;

/**
 * 可信代理白名单（G04_DESIGN §3.1.5）：{@code lake.security.trusted-proxies} 的 CIDR 列表。
 *
 * <p>默认空 = **不信任任何代理**：这时 {@code Forwarded} / {@code X-Forwarded-For} 一律不解析，
 * 客户端地址就是 socket 地址。只有直连方命中这里的请求，才会采用转发头里的客户端地址；
 * 否则客户端自带一个 {@code X-Forwarded-For: 1.2.3.4} 就能伪造审计里的 IP。</p>
 *
 * <p>解析失败（写法不对的条目）只打警告并跳过，不阻止启动：可信代理列表配错不该让服务起不来，
 * 副作用只是该条目对应的代理不被信任（回退到 socket 地址，来源标 {@code socket}）。</p>
 */
@Component
@Slf4j
public class TrustedProxyCatalog {

    private final List<Cidr> cidrs;

    public TrustedProxyCatalog(LakeProperties properties) {
        List<String> configured = properties.getSecurity().getTrustedProxies();
        List<Cidr> parsed = new ArrayList<>();
        if (configured != null) {
            for (String entry : configured) {
                Cidr cidr = parse(entry);
                if (cidr == null) {
                    if (entry != null && !entry.isBlank()) {
                        log.warn("lake.security.trusted-proxies 条目不是合法 CIDR，已忽略: {}", entry);
                    }
                    continue;
                }
                parsed.add(cidr);
            }
        }
        this.cidrs = List.copyOf(parsed);
    }

    /** 空列表 = 不信任任何代理（默认） */
    public boolean isEmpty() {
        return cidrs.isEmpty();
    }

    /** 给定 IP 是否命中可信代理（解析不了就是 false：可疑地址一律不信） */
    public boolean contains(String ip) {
        byte[] raw = parseIp(ip);
        if (raw == null) {
            return false;
        }
        for (Cidr cidr : cidrs) {
            if (cidr.matches(raw)) {
                return true;
            }
        }
        return false;
    }

    private static Cidr parse(String entry) {
        if (entry == null || entry.isBlank()) {
            return null;
        }
        String value = entry.trim();
        int slash = value.indexOf('/');
        String addressPart = slash < 0 ? value : value.substring(0, slash);
        byte[] address = parseIp(addressPart);
        if (address == null) {
            return null;
        }
        int prefix = address.length * 8;
        if (slash >= 0) {
            try {
                prefix = Integer.parseInt(value.substring(slash + 1).trim());
            } catch (NumberFormatException e) {
                return null;
            }
            if (prefix < 0 || prefix > address.length * 8) {
                return null;
            }
        }
        return new Cidr(address, prefix);
    }

    /** 只接受 IP 字面量：带字母的非十六进制字符（主机名）直接拒绝，避免触发 DNS 解析 */
    static byte[] parseIp(String ip) {
        if (ip == null || ip.isBlank()) {
            return null;
        }
        String value = ip.trim();
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        if (!value.matches("[0-9A-Fa-f:.]+")) {
            return null;
        }
        boolean hasColon = value.indexOf(':') >= 0;
        if (!hasColon && !value.matches("\\d{1,3}(\\.\\d{1,3}){3}")) {
            return null;
        }
        try {
            // 字面量 IP：InetAddress.getByName 不会走 DNS
            return InetAddress.getByName(value).getAddress();
        } catch (Exception e) {
            return null;
        }
    }

    private record Cidr(byte[] address, int prefix) {
        boolean matches(byte[] candidate) {
            if (candidate.length != address.length) {
                return false;
            }
            int fullBytes = prefix / 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidate[i] != address[i]) {
                    return false;
                }
            }
            int remainder = prefix % 8;
            if (remainder == 0) {
                return true;
            }
            int mask = 0xFF << (8 - remainder) & 0xFF;
            return (candidate[fullBytes] & mask) == (address[fullBytes] & mask);
        }
    }
}
