package com.demo.lake.server.controller;

import com.demo.lake.common.quality.QualityChecks;
import com.demo.lake.server.governance.model.QualityCheckView;
import com.demo.lake.server.governance.service.QualityOwnerService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 已登记检查项接口：分母来自注册表，责任人来自资产目录，阈值是注册表默认值。 */
class GovernanceControllerChecksTest {

    private final GovernanceController controller = new GovernanceController(
            null, null, null, null, new QualityOwnerService(), null, null);

    @Test
    void 返回注册表全部检查项并带责任人() {
        List<QualityCheckView> checks = controller.dqChecks().block();

        assertEquals(QualityChecks.ALL.size(), checks.size());
        QualityCheckView unique = checks.stream()
                .filter(check -> "silver_unique".equals(check.name()))
                .findFirst()
                .orElseThrow();
        assertEquals("订单号唯一性", unique.label());
        assertEquals("ERROR", unique.severity());
        assertEquals("DAY", unique.scope());
        assertEquals("silver_orders", unique.table());
        assertEquals(0.0, unique.threshold());
        assertEquals("数据平台组", unique.owner());
        assertTrue(checks.stream().allMatch(check -> check.owner() != null && !check.owner().isBlank()));
    }
}
