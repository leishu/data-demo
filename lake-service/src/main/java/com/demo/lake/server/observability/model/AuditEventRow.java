package com.demo.lake.server.observability.model;

/**
 * {@code lake_audit.events} 的一行（G04_DESIGN §3.8.2）。
 *
 * <p>链列（{@code chainId / seq / prevHash / hash}）由 {@code AuditEventStore} 在入库时写入，
 * 入队前为 null；{@code withChain} 返回补齐链列后的行。</p>
 *
 * <p>{@code fieldsJson} 是规范化后的 JSON（key 排序、无多余空白）：哈希链直接消费这份字符串，
 * 同一条事件在不同序列化顺序下哈希才稳定（§3.7.3）。</p>
 */
public record AuditEventRow(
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
        String prevHash,
        String hash,
        boolean legalHold) {

    public AuditEventRow withChain(
            String chain,
            long sequence,
            String previousHash,
            String chainHash) {
        return new AuditEventRow(eventId, chain, sequence, atMs, event, actor, roles, clientIp, requestId,
                outcome, sqlFp, fieldsJson, instanceId, previousHash, chainHash, legalHold);
    }
}
