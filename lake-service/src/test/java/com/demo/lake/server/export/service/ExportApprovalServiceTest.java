package com.demo.lake.server.export.service;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.export.model.ExportApprovalRequest;
import com.demo.lake.server.export.model.ExportApprovalView;
import com.demo.lake.server.export.model.ExportDecisionRequest;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.support.StateDbDdl;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 导出审批状态机（PRD Q7）：申请、职责分离、范围绑定、时效、一次性消费与列表隔离。 */
class ExportApprovalServiceTest {

    private JdbcTemplate jdbc;
    private LakeProperties properties;
    private ExportApprovalService service;
    private AuditBuffer buffer;

    @BeforeEach
    void setUp() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:export-approval-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute(StateDbDdl.schemaBatch());
        jdbc.execute(StateDbDdl.exportApprovals());
        properties = new LakeProperties();
        buffer = new AuditBuffer();
        service = new ExportApprovalService(jdbc, null, properties, new AuditService(buffer));
        service.init();
    }

    private static ExportApprovalRequest queryRequest(String sql, String reason) {
        return new ExportApprovalRequest("QUERY", sql, 100, null, null, null, null, null, reason);
    }

    private ExportApprovalView requestAndApprove(
            String requester,
            String approver,
            String sql) {
        ExportApprovalView created = service.create(
                requester, queryRequest(sql, "月度复盘"), AuditContext.system());
        return service.decide(approver, created.approvalId(),
                new ExportDecisionRequest(true, "同意"), AuditContext.system());
    }

    @Test
    void 申请批准授权消费完整闭环且一次性() {
        String sql = "select dt, gmv from gold_daily_revenue where note = 'PII secret value'";
        String fp = ExportApprovalService.queryFingerprint(sql, false);
        ExportApprovalView approved = requestAndApprove("viewer", "approver", sql);

        assertEquals("APPROVED", approved.decision());
        assertEquals("approver", approved.approver());
        assertNotNull(approved.expiresMs());
        assertEquals(fp, approved.requestFp());
        // 脱敏摘要里不落 SQL 字面量原文
        assertFalse(approved.requestMeta().contains("PII secret value"));

        ExportApprovalService.Approval authorization = service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, fp, approved.approvalId(), AuditContext.system());
        assertEquals("approver", authorization.approver());
        assertEquals(approved.approvalId(), authorization.approvalId());

        service.consume(approved.approvalId(), "viewer", AuditContext.system());
        assertEquals("CONSUMED", service.list("viewer", false, 10).getFirst().status());

        ApiException secondUse = assertThrows(ApiException.class,
                () -> service.authorize("viewer", ExportApprovalService.TYPE_QUERY, fp,
                        approved.approvalId(), AuditContext.system()));
        assertEquals(ErrorCode.EXPORT_APPROVAL_INVALID, secondUse.code());
        assertTrue(buffer.recent(10).stream().anyMatch(e -> "export.approval.requested".equals(e.event())));
        assertTrue(buffer.recent(10).stream().anyMatch(e -> "export.approval.decided".equals(e.event())));
        assertTrue(buffer.recent(10).stream().anyMatch(e -> "export.approval.consumed".equals(e.event())));
    }

    @Test
    void 禁止自审且拒绝后不能授权() {
        ExportApprovalView created = service.create(
                "approver", queryRequest("select 1", "自用"), AuditContext.system());
        ApiException self = assertThrows(ApiException.class,
                () -> service.decide("approver", created.approvalId(),
                        new ExportDecisionRequest(true, ""), AuditContext.system()));
        assertEquals(ErrorCode.EXPORT_APPROVAL_CONFLICT, self.code());

        ExportApprovalView rejected = service.decide("other-approver", created.approvalId(),
                new ExportDecisionRequest(false, "不需要"), AuditContext.system());
        assertEquals("REJECTED", rejected.decision());
        ApiException conflict = assertThrows(ApiException.class,
                () -> service.decide("other-approver", created.approvalId(),
                        new ExportDecisionRequest(true, "改主意"), AuditContext.system()));
        assertEquals(ErrorCode.EXPORT_APPROVAL_CONFLICT, conflict.code());

        ApiException unauthorized = assertThrows(ApiException.class,
                () -> service.authorize("approver", ExportApprovalService.TYPE_QUERY,
                        created.requestFp(), created.approvalId(), AuditContext.system()));
        assertEquals(ErrorCode.EXPORT_APPROVAL_INVALID, unauthorized.code());
    }

    @Test
    void 审批单绑定申请人导出类型与请求指纹() {
        String sql = "select dt from gold_daily_revenue";
        ExportApprovalView approved = requestAndApprove("viewer", "approver", sql);
        String fp = approved.requestFp();

        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.authorize(
                "analyst", ExportApprovalService.TYPE_QUERY, fp, approved.approvalId(), AuditContext.system()));
        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.authorize(
                "viewer", ExportApprovalService.TYPE_SEMANTIC, fp, approved.approvalId(), AuditContext.system()));
        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, "other-fp", approved.approvalId(), AuditContext.system()));
        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, fp, "unknown-id", AuditContext.system()));
        assertCode(ErrorCode.EXPORT_APPROVAL_REQUIRED, () -> service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, fp, null, AuditContext.system()));
    }

    @Test
    void 过期审批单自动标记过期并拒绝() {
        String sql = "select 1";
        ExportApprovalView created = service.create(
                "viewer", queryRequest(sql, "测试过期"), AuditContext.system());
        service.decide("approver", created.approvalId(),
                new ExportDecisionRequest(true, ""), AuditContext.system());
        jdbc.update("UPDATE lake_batch.export_approvals SET expires_ms = ? WHERE approval_id = ?",
                System.currentTimeMillis() - 1000L, created.approvalId());

        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, created.requestFp(),
                created.approvalId(), AuditContext.system()));
        assertEquals("EXPIRED", service.list("viewer", false, 10).getFirst().status());
    }

    @Test
    void 审批列表按申请人隔离且审批人可看待审单() {
        ExportApprovalView mine = service.create(
                "viewer", queryRequest("select 1", "我的申请"), AuditContext.system());
        ExportApprovalView theirs = service.create(
                "analyst", queryRequest("select 2", "别人的申请"), AuditContext.system());

        List<ExportApprovalView> viewerList = service.list("viewer", false, 50);
        assertEquals(1, viewerList.size());
        assertEquals(mine.approvalId(), viewerList.getFirst().approvalId());

        List<ExportApprovalView> approverList = service.list("approver", true, 50);
        assertEquals(2, approverList.size());
        assertTrue(approverList.stream().anyMatch(v -> v.approvalId().equals(mine.approvalId())));
        assertTrue(approverList.stream().anyMatch(v -> v.approvalId().equals(theirs.approvalId())));
    }

    @Test
    void 关闭审批时授权返回匿名凭据() {
        properties.getExport().setApprovalRequired(false);
        ExportApprovalService.Approval authorization = service.authorize(
                "viewer", ExportApprovalService.TYPE_QUERY, "fp", null, AuditContext.system());
        assertFalse(authorization.approved());
        assertNull(authorization.approvalId());
    }

    @Test
    void 申请理由必填且SQL必须只读() {
        assertCode(ErrorCode.EXPORT_APPROVAL_INVALID, () -> service.create(
                "viewer", queryRequest("select 1", "  "), AuditContext.system()));
        assertCode(ErrorCode.QUERY_SQL_INVALID, () -> service.create(
                "viewer", queryRequest("delete from gold_daily_revenue", "清理"), AuditContext.system()));
    }

    private static void assertCode(ErrorCode expected, Runnable action) {
        ApiException actual = assertThrows(ApiException.class, action::run);
        assertEquals(expected, actual.code());
    }
}
