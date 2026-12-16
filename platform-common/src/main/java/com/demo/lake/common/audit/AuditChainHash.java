package com.demo.lake.common.audit;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.TreeMap;

/**
 * 审计哈希链的 canonical 序列化与 SHA-256（docs/G04_DESIGN.md §3.7.3）。
 *
 * <p>放在 platform-common 是因为两侧都要算同一种哈希：lake-service 写事件（{@code AuditChainService}），
 * spark-batch 的 {@code AuditRetentionJob} 写 {@code audit.purged} 证据行；两份实现一旦漂移，
 * 校验就会把合法事件报成断链。</p>
 *
 * <p>canonical 规则：字段顺序固定，null 统一成空串，时间用 epoch 毫秒，布尔用小写 true/false。
 * 覆盖所有会被查询引用的列（含 chain_id / seq / roles / client_ip / request_id / instance_id /
 * legal_hold）：只哈希一部分时，改 IP、改角色或改序号不会被发现。</p>
 */
public final class AuditChainHash {

    /** seq=1 的 prev_hash：64 个 0 */
    public static final String GENESIS_HASH = "0".repeat(64);

    private AuditChainHash() {
    }

    /** canonical 序列化：顺序固定，null 统一成空串 */
    public static String canonical(
            String eventId,
            String chainId,
            Long seq,
            long atMs,
            String event,
            String actor,
            String roles,
            String clientIp,
            String requestId,
            String outcome,
            String sqlFp,
            String fieldsJson,
            String instanceId,
            boolean legalHold,
            String prevHash) {
        return String.join("\n",
                blank(eventId),
                blank(chainId),
                seq == null ? "" : String.valueOf(seq),
                String.valueOf(atMs),
                blank(event),
                blank(actor),
                blank(roles),
                blank(clientIp),
                blank(requestId),
                blank(outcome),
                blank(sqlFp),
                blank(fieldsJson),
                blank(instanceId),
                String.valueOf(legalHold),
                blank(prevHash));
    }

    /** SHA-256(canonical)，64 位小写十六进制 */
    public static String hash(String canonicalText) {
        return sha256Hex(canonicalText);
    }

    public static String sha256Hex(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(64);
            for (byte item : digest) {
                hex.append(String.format("%02x", item));
            }
            return hex.toString();
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 不可用", e);
        }
    }

    /**
     * 规范化 JSON：key 按字典序、无多余空白（哈希链直接消费这份字符串，顺序必须稳定）。
     *
     * <p>只处理扁平的 {@code Map<String, String>}（审计事件的 fields 就是这个形状）；
     * 不依赖 Jackson，spark-batch 侧也能用。</p>
     */
    public static String canonicalJson(Map<String, String> fields) {
        StringBuilder out = new StringBuilder("{");
        if (fields != null && !fields.isEmpty()) {
            TreeMap<String, String> sorted = new TreeMap<>(fields);
            boolean first = true;
            for (Map.Entry<String, String> entry : sorted.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                appendJsonString(out, entry.getKey());
                out.append(':');
                appendJsonString(out, entry.getValue() == null ? "-" : entry.getValue());
            }
        }
        return out.append('}').toString();
    }

    private static void appendJsonString(
            StringBuilder out,
            String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        out.append(String.format("\\u%04x", (int) ch));
                    } else {
                        out.append(ch);
                    }
                }
            }
        }
        out.append('"');
    }

    private static String blank(String value) {
        return value == null ? "" : value;
    }
}
