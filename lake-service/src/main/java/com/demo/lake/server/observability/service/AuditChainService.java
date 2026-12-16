package com.demo.lake.server.observability.service;

import com.demo.lake.common.audit.AuditChainHash;
import com.demo.lake.server.observability.model.AuditChainVerifyView;
import com.demo.lake.server.observability.model.AuditEventRow;
import com.demo.lake.server.observability.store.AuditEventStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 审计哈希链（G04_DESIGN §3.7.3 / §3.7.6）：写入时算 {@code hash}，校验时逐条重算并定位第一个断点。
 *
 * <p>canonical 序列化与 SHA-256 在 platform-common 的 {@link AuditChainHash}：spark-batch 的
 * {@code AuditRetentionJob} 写 {@code audit.purged} 证据行时用同一份算法，两侧漂移就会被报断链。</p>
 *
 * <p>保留期清理后的对齐（§3.7.5）：到期清理会删掉链的前缀，剩下的第一条 {@code prev_hash} 指向
 * 已经不在库里的那一行。清理作业每批写一条 {@code audit.purged} 事件，记录被删区间的最后一条
 * {@code (seq, hash)}；校验时先查库里的 seq-1 行，查不到就用这条记录对齐，否则「按保留期删旧数据」
 * 会被误判成「有人删了证据」。</p>
 *
 * <p>没有外部锚点时这条链只能发现「库内被改」；拥有超级用户的人可以把整条链重算一遍，
 * 所以最小版**不能对外宣称防篡改**（外部锚点 / WORM 是 G04.7 的后半）。</p>
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AuditChainService {

    /** seq=1 的 prev_hash：64 个 0 */
    public static final String GENESIS_HASH = AuditChainHash.GENESIS_HASH;

    /** 清理作业写的证据事件名；fields_json 里带被删区间的 chain_id / last_seq / last_hash */
    public static final String PURGED_EVENT = AuditEventStore.PURGED_EVENT;

    private final AuditEventStore store;

    /** canonical 序列化：字段顺序固定，null 统一成空串 */
    public static String canonical(AuditEventRow row) {
        return AuditChainHash.canonical(
                row.eventId(), row.chainId(), row.seq(), row.atMs(), row.event(), row.actor(),
                row.roles(), row.clientIp(), row.requestId(), row.outcome(), row.sqlFp(),
                row.fieldsJson(), row.instanceId(), row.legalHold(), row.prevHash());
    }

    /** SHA-256(canonical)，64 位小写十六进制；行里必须已经带好 prev_hash */
    public static String hash(AuditEventRow row) {
        return AuditChainHash.hash(canonical(row));
    }

    public static String sha256Hex(String text) {
        return AuditChainHash.sha256Hex(text);
    }

    /**
     * 校验一个 UTC 日标签窗口 {@code [from 00:00Z, to+1 00:00Z)} 内的所有链。
     *
     * <p>按 chain_id 逐链、按 seq 逐条重算：首条的 prev_hash 与 seq-1 的行（不在窗口内就查库）对齐，
     * 后续每条要求 seq 连续、prev_hash 等于上一条 hash、重算 hash 等于库里的 hash。
     * 发现断点立即返回，不自动「修复」（自动修复会掩盖攻击）。</p>
     */
    public AuditChainVerifyView verify(
            LocalDate from,
            LocalDate to) {
        long fromMs = from.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        long toMs = to.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        List<String> chainIds = store.chainIdsInWindow(fromMs, toMs);
        // 清理边界：chain_id -> (last_seq -> last_hash)，来自 audit.purged 证据事件
        Map<String, Map<Long, String>> purgedBoundaries = purgedBoundaries();
        int rowsChecked = 0;
        for (String chainId : chainIds) {
            List<AuditEventRow> rows = store.chainRowsInWindow(chainId, fromMs, toMs);
            String expectedPrev = expectedPrevHash(chainId, rows, purgedBoundaries);
            Long previousSeq = rows.isEmpty() ? null : rows.getFirst().seq() - 1;
            for (AuditEventRow row : rows) {
                rowsChecked++;
                if (previousSeq != null && row.seq() != null && row.seq() != previousSeq + 1) {
                    return AuditChainVerifyView.broken(chainIds.size(), rowsChecked, chainId, row.seq(),
                            String.valueOf(previousSeq + 1), String.valueOf(row.seq()), "seq-gap");
                }
                if (!blank(expectedPrev).equals(blank(row.prevHash()))) {
                    return AuditChainVerifyView.broken(chainIds.size(), rowsChecked, chainId, row.seq(),
                            blank(expectedPrev), blank(row.prevHash()), "prev-hash-mismatch");
                }
                String recomputed = hash(row);
                if (!recomputed.equals(blank(row.hash()))) {
                    return AuditChainVerifyView.broken(chainIds.size(), rowsChecked, chainId, row.seq(),
                            recomputed, blank(row.hash()), "hash-mismatch");
                }
                String fieldsEventId = AuditEventStore.parseFields(row.fieldsJson()).get("event_id");
                if (fieldsEventId != null && !fieldsEventId.equals(blank(row.eventId()))) {
                    return AuditChainVerifyView.broken(chainIds.size(), rowsChecked, chainId, row.seq(),
                            blank(row.eventId()), fieldsEventId, "fields-mismatch");
                }
                expectedPrev = row.hash();
                previousSeq = row.seq();
            }
        }
        return AuditChainVerifyView.continuous(chainIds.size(), rowsChecked);
    }

    /** 从 audit.purged 证据事件里取每条链的清理边界（同链多次清理取最大 last_seq） */
    private Map<String, Map<Long, String>> purgedBoundaries() {
        Map<String, Map<Long, String>> boundaries = new HashMap<>();
        for (Map<String, String> fields : store.purgeMarkers()) {
            String chainId = fields.get("chain_id");
            String lastSeqText = fields.get("last_seq");
            String lastHash = fields.get("last_hash");
            if (chainId == null || chainId.isBlank() || lastSeqText == null || lastHash == null) {
                continue;
            }
            long lastSeq;
            try {
                lastSeq = Long.parseLong(lastSeqText.trim());
            } catch (NumberFormatException e) {
                continue;
            }
            boundaries.computeIfAbsent(chainId, ignored -> new HashMap<>()).put(lastSeq, lastHash);
        }
        return boundaries;
    }

    /**
     * 窗口首条的上一条哈希：seq=1 用 genesis；seq>1 时先查库里的 seq-1 行，
     * 查不到再找 {@code audit.purged} 记录的清理边界；两者都没有说明链头被删（断链）。
     */
    private String expectedPrevHash(
            String chainId,
            List<AuditEventRow> rows,
            Map<String, Map<Long, String>> purgedBoundaries) {
        if (rows.isEmpty()) {
            return GENESIS_HASH;
        }
        AuditEventRow first = rows.getFirst();
        long seq = first.seq() == null ? 1 : first.seq();
        if (seq <= 1) {
            return GENESIS_HASH;
        }
        String inDatabase = store.hashAt(chainId, seq - 1).orElse(null);
        if (inDatabase != null) {
            return inDatabase;
        }
        Map<Long, String> boundaries = purgedBoundaries.get(chainId);
        if (boundaries != null) {
            String purged = boundaries.get(seq - 1);
            if (purged != null) {
                return purged;
            }
        }
        return "";
    }

    private static String blank(String value) {
        return value == null ? "" : value;
    }
}
