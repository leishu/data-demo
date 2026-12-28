package com.demo.lake.server.export.controller;

import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import com.demo.lake.server.export.model.ExportApprovalRequest;
import com.demo.lake.server.export.model.ExportApprovalView;
import com.demo.lake.server.export.model.ExportDecisionRequest;
import com.demo.lake.server.export.service.ExportApprovalService;
import com.demo.lake.server.security.ApiPrincipal;
import com.demo.lake.server.support.StateDbDdl;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 导出审批接口层：申请、列表隔离与决策响应。 */
class ExportApprovalControllerTest {

    private ExportApprovalController controller;

    @BeforeEach
    void setUp() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:export-approval-controller-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        jdbc.execute(StateDbDdl.schemaBatch());
        jdbc.execute(StateDbDdl.exportApprovals());
        LakeProperties properties = new LakeProperties();
        ExportApprovalService service = new ExportApprovalService(
                jdbc, null, properties, new AuditService(new AuditBuffer()));
        service.init();
        controller = new ExportApprovalController(service, Schedulers.immediate());
    }

    @Test
    void 申请人提交审批再由审批人批准() {
        ExportApprovalRequest request = new ExportApprovalRequest(
                "QUERY", "select dt from gold_daily_revenue", 10, null, null, null, null, null, "周报");
        ExportApprovalView created = controller.create(
                request, new ApiPrincipal("viewer", List.of("QUERY")), null).block();
        assertEquals("PENDING", created.decision());
        assertEquals("viewer", created.requester());

        List<ExportApprovalView> pending = controller.list(50,
                new ApiPrincipal("approver", List.of("QUERY", "EXPORT_APPROVER"))).block();
        assertEquals(1, pending.size());

        ExportApprovalView decided = controller.decide(
                created.approvalId(), new ExportDecisionRequest(true, "同意"),
                new ApiPrincipal("approver", List.of("QUERY", "EXPORT_APPROVER")), null).block();
        assertEquals("APPROVED", decided.decision());
        assertEquals("approver", decided.approver());

        List<ExportApprovalView> mine = controller.list(50,
                new ApiPrincipal("viewer", List.of("QUERY"))).block();
        assertEquals(1, mine.size());
        assertEquals("APPROVED", mine.getFirst().status());
        assertFalse(mine.getFirst().requestMeta().isBlank());
        assertTrue(mine.getFirst().expiresMs() > System.currentTimeMillis());
    }
}
