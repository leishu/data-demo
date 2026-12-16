package com.demo.lake.server.observability.model;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 审计哈希链校验结果（G04_DESIGN §3.7.6）：连续时为 {@code ok=true}，
 * 断链时带上第一个断点的链、序号、期望哈希与实际哈希。
 */
public record AuditChainVerifyView(
        @Schema(description = "true = 窗口内所有链连续且哈希一致")
        boolean ok,
        @Schema(description = "校验的链数")
        int chainsChecked,
        @Schema(description = "校验的事件行数")
        int rowsChecked,
        @Schema(description = "断点所在链；连续时为 null")
        String chainId,
        @Schema(description = "断点序号；连续时为 null")
        Long seq,
        @Schema(description = "期望的 prev_hash / hash；连续时为 null")
        String expectedHash,
        @Schema(description = "实际值；连续时为 null")
        String actualHash,
        @Schema(description = "断链原因：hash-mismatch / prev-hash-mismatch / seq-gap / fields-mismatch；连续时为 null")
        String reason) {

    public static AuditChainVerifyView continuous(
            int chainsChecked,
            int rowsChecked) {
        return new AuditChainVerifyView(true, chainsChecked, rowsChecked, null, null, null, null, null);
    }

    public static AuditChainVerifyView broken(
            int chainsChecked,
            int rowsChecked,
            String chainId,
            long seq,
            String expectedHash,
            String actualHash,
            String reason) {
        return new AuditChainVerifyView(false, chainsChecked, rowsChecked, chainId, seq, expectedHash,
                actualHash, reason);
    }
}
