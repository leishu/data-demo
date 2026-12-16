package com.demo.lake.server.observability.model;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * 审计列表的 keyset 游标：{@code at_ms:event_id} 的 base64（G04_DESIGN §3.8.4）。
 *
 * <p>客户端只当作不透明字符串回传；服务端解不开就当没有传游标（回到第一页），
 * 不报 400——游标是服务端自己签发的分页位置，不是业务参数。</p>
 */
public record AuditCursor(long atMs, String eventId) {

    /** 编码成不透明游标 */
    public String encode() {
        String raw = atMs + ":" + eventId;
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    /** 解码游标；空 / 非法格式返回 null（按第一页处理） */
    public static AuditCursor decode(String encoded) {
        if (encoded == null || encoded.isBlank()) {
            return null;
        }
        try {
            String raw = new String(Base64.getUrlDecoder().decode(encoded.trim()), StandardCharsets.UTF_8);
            int colon = raw.indexOf(':');
            if (colon <= 0 || colon == raw.length() - 1) {
                return null;
            }
            long atMs = Long.parseLong(raw.substring(0, colon));
            return new AuditCursor(atMs, raw.substring(colon + 1));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
