package com.demo.lake.server.export.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.controller.SemanticController;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.export.model.ExportApprovalRequest;
import com.demo.lake.server.export.model.ExportApprovalView;
import com.demo.lake.server.export.model.ExportDecisionRequest;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.SqlRedactor;
import com.demo.lake.server.query.service.InvalidQueryException;
import com.demo.lake.server.query.service.SqlGuard;
import com.demo.lake.server.support.StateDbDdl;
import com.demo.lake.server.support.StateDbTables;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * 数据导出二次审批（PRD Q7）：申请 → 独立审批人决策 → 一次性带水印下载。
 *
 * <p>安全边界：</p>
 * <ul>
 *   <li>审批单绑定申请人、导出类型与请求指纹，防止「拿一张批文导出别的数据」或借用他人的批文；</li>
 *   <li>审批人不能审批自己的申请（{@code self-approval-allowed=false}），职责分离；</li>
 *   <li>批准后有时效，下载成功后原子消费，重复下载直接拒绝；</li>
 *   <li>申请 / 决策 / 消费都写审计事件，与 {@code query.export} / {@code semantic.export} 用 approval_id 串联。</li>
 * </ul>
 *
 * <p>状态机：{@code PENDING -> APPROVED -> CONSUMED / EXPIRED} 或 {@code PENDING -> REJECTED}。
 * 落 {@link StateDbTables#EXPORT_APPROVALS}，重启与多实例共享，不进 EPHEMERAL。</p>
 */
@Service
@Slf4j
public class ExportApprovalService {

    /** 导出请求携带已批准审批单的请求头 */
    public static final String HEADER_APPROVAL = "X-Export-Approval";

    public static final String TYPE_QUERY = "QUERY";
    public static final String TYPE_SEMANTIC = "SEMANTIC";
    public static final String ROLE_APPROVER = "EXPORT_APPROVER";

    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_APPROVED = "APPROVED";
    private static final String STATUS_CONSUMED = "CONSUMED";
    private static final String STATUS_REJECTED = "REJECTED";
    private static final String STATUS_EXPIRED = "EXPIRED";

    private static final int MAX_TEXT = 500;
    private static final int MAX_META = 400;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final LakeProperties properties;
    private final AuditService auditService;

    public ExportApprovalService(
            @Qualifier("stateJdbc")
            JdbcTemplate jdbc,
            @Qualifier("stateTx")
            TransactionTemplate tx,
            LakeProperties properties,
            AuditService auditService) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.properties = properties;
        this.auditService = auditService;
    }

    @PostConstruct
    public void init() {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.execute(StateDbDdl.exportApprovals());
        } catch (RuntimeException e) {
            log.warn("导出审批表初始化失败，导出将因无法校验审批单而拒绝: {}", e.getMessage());
        }
        for (String index : StateDbDdl.exportApprovalsIndexes()) {
            try {
                jdbc.execute(index);
            } catch (RuntimeException e) {
                log.debug("导出审批索引跳过: {}", e.getMessage());
            }
        }
    }

    /** 即席 SQL 的请求指纹：先按只读守卫规范化（去注释/结尾分号），再与导出控制器同口径取指纹。 */
    public static String queryFingerprint(String rawSql, boolean allowWrites) {
        String sql;
        try {
            sql = SqlGuard.requireReadOnly(rawSql, allowWrites);
        } catch (InvalidQueryException e) {
            throw new ApiException(e.code(), e.getMessage());
        }
        return AuditService.fingerprint(sql);
    }

    /** 语义请求的指纹：与 /api/semantics/export 审计里记的 request_fp 完全一致。 */
    public static String semanticFingerprint(SemanticController.SemanticRequest request) {
        if (request == null || request.metric() == null || request.metric().isBlank()) {
            throw new ApiException(ErrorCode.SEMANTIC_QUERY_INVALID, "语义导出申请缺少 metric");
        }
        return SemanticController.requestFingerprint(request);
    }

    /** 提交导出审批申请：只落指纹与脱敏摘要，不保存 SQL 原文。 */
    public ExportApprovalView create(
            String actor,
            ExportApprovalRequest request,
            AuditContext context) {
        if (request == null) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批申请不能为空");
        }
        String type = normalizeType(request.exportType());
        String reason = cleanText(request.reason(), "申请理由", true);
        String fingerprint;
        String meta;
        if (TYPE_QUERY.equals(type)) {
            fingerprint = queryFingerprint(request.sql(), properties.getQuery().isAllowWrites());
            String normalized = SqlGuard.requireReadOnly(request.sql(), properties.getQuery().isAllowWrites());
            String redacted = SqlRedactor.redact(normalized);
            meta = trimMeta("sql=" + redacted + ";max_rows=" + request.maxRows());
        } else {
            fingerprint = semanticFingerprint(new SemanticController.SemanticRequest(
                    request.metric(), request.dimensions(), request.filters(), request.limit(), request.engine()));
            meta = trimMeta("metric=" + nullToEmpty(request.metric())
                    + ";dimensions=" + request.dimensions()
                    + ";filters=" + request.filters()
                    + ";limit=" + request.limit());
        }
        String approvalId = UUID.randomUUID().toString();
        long now = System.currentTimeMillis();
        jdbc.update("""
                        INSERT INTO lake_batch.export_approvals
                        (approval_id, requester, approver, export_type, request_fp, request_meta, reason,
                         decision, status, decision_note, created_ms, decided_ms, expires_ms, consumed_ms)
                        VALUES (?, ?, NULL, ?, ?, ?, ?, 'PENDING', 'PENDING', NULL, ?, NULL, NULL, NULL)
                        """,
                approvalId, actor, type, fingerprint, meta, reason, now);
        auditService.record("export.approval.requested", actor, Map.of(
                "approval_id", approvalId,
                "export_type", type,
                "request_fp", fingerprint,
                "outcome", "pending"), context);
        return new ExportApprovalView(approvalId, actor, null, type, fingerprint, meta, reason,
                STATUS_PENDING, STATUS_PENDING, null, now, null, null, null);
    }

    /** 审批决策：仅 EXPORT_APPROVER 可调用；乐观锁防止并发重复决策。 */
    public ExportApprovalView decide(
            String approver,
            String approvalId,
            ExportDecisionRequest decision,
            AuditContext context) {
        if (decision == null || approvalId == null || approvalId.isBlank()) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "缺少审批单号或决策");
        }
        String note = decision.note() == null ? "" : decision.note().trim();
        if (note.length() > MAX_TEXT) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批意见不能超过 500 字符");
        }
        return inTransaction(() -> {
            ExportApprovalView current = find(approvalId);
            if (current == null) {
                throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单不存在");
            }
            if (!STATUS_PENDING.equals(current.status())) {
                throw new ApiException(ErrorCode.EXPORT_APPROVAL_CONFLICT, "审批单已决策或已失效");
            }
            if (!properties.getExport().isSelfApprovalAllowed() && approver.equals(current.requester())) {
                throw new ApiException(ErrorCode.EXPORT_APPROVAL_CONFLICT, "不能审批自己提交的导出申请");
            }
            long now = System.currentTimeMillis();
            String nextStatus = decision.approve() ? STATUS_APPROVED : STATUS_REJECTED;
            Long expiresMs = decision.approve()
                    ? now + Math.max(1, properties.getExport().getApprovalTtlSeconds()) * 1000L : null;
            int updated = jdbc.update("""
                            UPDATE lake_batch.export_approvals
                            SET approver = ?, decision = ?, status = ?, decision_note = ?,
                                decided_ms = ?, expires_ms = ?
                            WHERE approval_id = ? AND status = 'PENDING'
                            """,
                    approver, nextStatus, nextStatus, note, now, expiresMs, approvalId);
            if (updated != 1) {
                throw new ApiException(ErrorCode.EXPORT_APPROVAL_CONFLICT, "审批单已被其他审批人处理");
            }
            auditService.record("export.approval.decided", approver, Map.of(
                    "approval_id", approvalId,
                    "requester", current.requester(),
                    "decision", nextStatus,
                    "note", note,
                    "outcome", nextStatus), context);
            return new ExportApprovalView(approvalId, current.requester(), approver, current.exportType(),
                    current.requestFp(), current.requestMeta(), current.reason(),
                    nextStatus, nextStatus, note, current.createdMs(), now, expiresMs, null);
        });
    }

    /**
     * 导出前校验审批单。审批关闭时返回 {@link Approval#anonymous()}；开启时校验归属、范围、时效与状态。
     *
     * <p>授权在这里校验，真正消费放到导出文件生成成功之后（{@link #consume}），
     * 这样查询或写文件失败不会白白作废一张审批单。</p>
     */
    public Approval authorize(
            String actor,
            String exportType,
            String requestFp,
            String approvalId,
            AuditContext context) {
        return authorizeWithFingerprint(actor, exportType, approvalId, () -> requestFp, context);
    }

    /**
     * 先校验审批单头（存在、归属、类型、状态、时效），全部通过后才调用
     * {@code requestFingerprint} 做内容绑定校验。
     *
     * <p>这样缺少/无效审批单会在 SQL 校验与配额之前直接 403，不向未授权调用方
     * 泄露 SQL 或语义参数的校验细节；指纹只在需要比较内容时才计算。</p>
     */
    public Approval authorizeWithFingerprint(
            String actor,
            String exportType,
            String approvalId,
            Supplier<String> requestFingerprint,
            AuditContext context) {
        if (!properties.getExport().isApprovalRequired()) {
            return Approval.anonymous();
        }
        if (approvalId == null || approvalId.isBlank()) {
            auditService.record("export.approval.denied", actor, Map.of(
                    "export_type", exportType, "reason", "missing-approval"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_REQUIRED, "导出需要先获得审批");
        }
        ExportApprovalView approval = find(approvalId.trim());
        long now = System.currentTimeMillis();
        if (approval == null
                || !actor.equals(approval.requester())
                || !exportType.equals(approval.exportType())
                || !STATUS_APPROVED.equals(approval.decision())) {
            auditService.record("export.approval.denied", actor, Map.of(
                    "approval_id", approvalId, "export_type", exportType,
                    "reason", "scope-mismatch"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单与当前导出申请不匹配");
        }
        if (STATUS_EXPIRED.equals(approval.status())
                || (approval.expiresMs() != null && approval.expiresMs() <= now)) {
            if (!STATUS_EXPIRED.equals(approval.status())) {
                jdbc.update("UPDATE lake_batch.export_approvals SET status = 'EXPIRED' "
                        + "WHERE approval_id = ? AND status = 'APPROVED'", approvalId);
            }
            auditService.record("export.approval.denied", actor, Map.of(
                    "approval_id", approvalId, "reason", "expired"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单已过期，请重新申请");
        }
        if (!STATUS_APPROVED.equals(approval.status())) {
            auditService.record("export.approval.denied", actor, Map.of(
                    "approval_id", approvalId, "reason", "not-approved"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单不可用或已被使用");
        }
        String requestFp = requestFingerprint.get();
        if (!requestFp.equals(approval.requestFp())) {
            auditService.record("export.approval.denied", actor, Map.of(
                    "approval_id", approvalId, "export_type", exportType,
                    "request_fp", requestFp, "reason", "scope-mismatch"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单与当前导出申请不匹配");
        }
        return new Approval(approval.approvalId(), approval.requester(), approval.approver(),
                approval.exportType(), approval.requestFp());
    }

    /** 导出文件生成成功后原子消费审批单；并发重复下载只有一个能成功。 */
    public void consume(
            String approvalId,
            String actor,
            AuditContext context) {
        if (approvalId == null || approvalId.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        int updated = jdbc.update(
                "UPDATE lake_batch.export_approvals SET status = 'CONSUMED', consumed_ms = ? "
                        + "WHERE approval_id = ? AND status = 'APPROVED' AND expires_ms > ?",
                now, approvalId, now);
        if (updated != 1) {
            auditService.record("export.approval.denied", actor, Map.of(
                    "approval_id", approvalId, "reason", "already-consumed"), context);
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "审批单已被使用或已过期");
        }
        auditService.record("export.approval.consumed", actor, Map.of(
                "approval_id", approvalId, "outcome", "success"), context);
    }

    /** 审批列表：审批人额外可看所有待审单；普通用户只看自己的申请。 */
    public List<ExportApprovalView> list(
            String actor,
            boolean approver,
            int limit) {
        int safeLimit = Math.min(200, Math.max(1, limit));
        String sql = approver
                ? "SELECT * FROM lake_batch.export_approvals "
                        + "WHERE status = 'PENDING' OR requester = ? ORDER BY created_ms DESC LIMIT ?"
                : "SELECT * FROM lake_batch.export_approvals "
                        + "WHERE requester = ? ORDER BY created_ms DESC LIMIT ?";
        List<ExportApprovalView> views = new ArrayList<>();
        long now = System.currentTimeMillis();
        jdbc.query(sql, (rs, rowNum) -> map(rs, now), actor, safeLimit)
                .forEach(views::add);
        return views;
    }

    private ExportApprovalView find(String approvalId) {
        List<ExportApprovalView> rows = jdbc.query(
                "SELECT * FROM lake_batch.export_approvals WHERE approval_id = ?",
                (rs, rowNum) -> map(rs, System.currentTimeMillis()), approvalId);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    private static ExportApprovalView map(ResultSet rs, long now) throws SQLException {
        String status = rs.getString("status");
        Long expiresMs = nullableLong(rs, "expires_ms");
        if (STATUS_APPROVED.equals(status) && expiresMs != null && expiresMs <= now) {
            status = STATUS_EXPIRED;
        }
        return new ExportApprovalView(
                rs.getString("approval_id"),
                rs.getString("requester"),
                rs.getString("approver"),
                rs.getString("export_type"),
                rs.getString("request_fp"),
                rs.getString("request_meta"),
                rs.getString("reason"),
                rs.getString("decision"),
                status,
                rs.getString("decision_note"),
                rs.getLong("created_ms"),
                nullableLong(rs, "decided_ms"),
                expiresMs,
                nullableLong(rs, "consumed_ms"));
    }

    private static Long nullableLong(ResultSet rs, String column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private <T> T inTransaction(java.util.function.Supplier<T> action) {
        return tx == null ? action.get() : tx.execute(status -> action.get());
    }

    private static String normalizeType(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "缺少导出类型");
        }
        String type = raw.trim().toUpperCase(java.util.Locale.ROOT);
        if (!TYPE_QUERY.equals(type) && !TYPE_SEMANTIC.equals(type)) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, "不支持的导出类型: " + raw);
        }
        return type;
    }

    private static String cleanText(
            String raw,
            String name,
            boolean required) {
        String text = raw == null ? "" : raw.trim();
        if (required && text.isEmpty()) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, name + "不能为空");
        }
        if (text.length() > MAX_TEXT) {
            throw new ApiException(ErrorCode.EXPORT_APPROVAL_INVALID, name + "不能超过 500 字符");
        }
        return text;
    }

    private static String trimMeta(String meta) {
        return meta.length() <= MAX_META ? meta : meta.substring(0, MAX_META) + "...";
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /** 授权结果：水印与导出审计需要审批人和审批单号，审批关闭时为空。 */
    public record Approval(
            String approvalId,
            String requester,
            String approver,
            String exportType,
            String requestFp) {
        public static Approval anonymous() {
            return new Approval(null, null, null, null, null);
        }

        public boolean approved() {
            return approvalId != null;
        }
    }
}
