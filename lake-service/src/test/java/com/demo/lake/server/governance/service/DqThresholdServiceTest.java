package com.demo.lake.server.governance.service;

import com.demo.lake.server.exception.ApiException;
import com.demo.lake.server.exception.ErrorCode;
import com.demo.lake.server.governance.model.DqThresholdUpdateRequest;
import com.demo.lake.server.governance.model.DqThresholdView;
import com.demo.lake.server.governance.store.JdbcDqThresholdStore;
import com.demo.lake.server.observability.model.AuditContext;
import com.demo.lake.server.observability.service.AuditService;
import com.demo.lake.server.observability.store.AuditBuffer;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 阈值配置：合并默认值/覆盖值、校验、审计与生效覆盖表。 */
class DqThresholdServiceTest {

    private final Map<String, JdbcDqThresholdStore.ThresholdOverride> overrides = new HashMap<>();
    private final AuditBuffer buffer = new AuditBuffer();

    private final JdbcDqThresholdStore store = new JdbcDqThresholdStore(null) {
        @Override
        public Map<String, ThresholdOverride> findAll() {
            return new HashMap<>(overrides);
        }

        @Override
        public void upsert(
                String checkName,
                double threshold,
                String reason,
                String updatedBy,
                long updatedMs) {
            overrides.put(checkName,
                    new ThresholdOverride(checkName, threshold, reason, updatedBy, updatedMs));
        }

        @Override
        public void delete(String checkName) {
            overrides.remove(checkName);
        }
    };

    private final DqThresholdService service = new DqThresholdService(
            store, new QualityOwnerService(), new AuditService(buffer), Schedulers.immediate());

    @Test
    void 默认列出十二项且覆盖后合并生效值与责任人() {
        List<DqThresholdView> defaults = service.thresholds().block();
        assertEquals(12, defaults.size());
        DqThresholdView unique = defaults.stream()
                .filter(view -> "silver_unique".equals(view.check()))
                .findFirst()
                .orElseThrow();
        assertFalse(unique.overridden());
        assertEquals(0.0, unique.defaultThreshold());
        assertEquals(0.0, unique.effectiveThreshold());
        assertEquals("数据平台组", unique.owner());

        DqThresholdView updated = service.update(
                "silver_unique",
                new DqThresholdUpdateRequest(0.05, "允许上游少量重复"),
                "operator",
                AuditContext.system()).block();
        assertTrue(updated.overridden());
        assertEquals(0.05, updated.effectiveThreshold());
        assertEquals("operator", updated.updatedBy());
        assertEquals("允许上游少量重复", updated.reason());
        assertEquals(0.05, service.effectiveOverrides().get("silver_unique"));
        assertEquals("dq.threshold.update", buffer.recent(1).getFirst().event());
        assertEquals("0.05", buffer.recent(1).getFirst().fields().get("threshold"));
        assertEquals("operator", buffer.recent(1).getFirst().actor());
    }

    @Test
    void 删除覆盖恢复默认并留审计() {
        service.update("silver_unique", new DqThresholdUpdateRequest(0.05, "先调高"), "operator",
                AuditContext.system()).block();

        DqThresholdView restored = service.reset("silver_unique", "回滚", "operator", AuditContext.system()).block();
        assertFalse(restored.overridden());
        assertEquals(0.0, restored.effectiveThreshold());
        assertTrue(service.effectiveOverrides().isEmpty());
        assertEquals("true", buffer.recent(1).getFirst().fields().get("reset"));
    }

    @Test
    void 恢复默认的空理由写默认审计理由() {
        service.update("silver_unique", new DqThresholdUpdateRequest(0.05, "先调高"), "operator",
                AuditContext.system()).block();

        service.reset("silver_unique", "  ", "operator", AuditContext.system()).block();

        assertEquals("恢复默认阈值", buffer.recent(1).getFirst().fields().get("reason"));
        assertEquals("true", buffer.recent(1).getFirst().fields().get("reset"));
    }

    @Test
    void 非法阈值缺理由与未知检查项被拒绝() {
        ApiException negative = assertThrows(ApiException.class,
                () -> service.update("silver_unique", new DqThresholdUpdateRequest(-0.1, "负值"), "operator",
                        AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, negative.code());

        ApiException blankReason = assertThrows(ApiException.class,
                () -> service.update("silver_unique", new DqThresholdUpdateRequest(0.1, " "), "operator",
                        AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, blankReason.code());

        ApiException unknown = assertThrows(ApiException.class,
                () -> service.update("not_a_check", new DqThresholdUpdateRequest(0.1, "原因"), "operator",
                        AuditContext.system()).block());
        assertEquals(ErrorCode.GOV_QUALITY_CHECK_UNKNOWN, unknown.code());

        ApiException nan = assertThrows(ApiException.class,
                () -> service.update("silver_unique", new DqThresholdUpdateRequest(Double.NaN, "NaN"), "operator",
                        AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, nan.code());

        ApiException infinite = assertThrows(ApiException.class,
                () -> service.update("silver_unique", new DqThresholdUpdateRequest(Double.POSITIVE_INFINITY, "Inf"),
                        "operator", AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, infinite.code());

        ApiException tooLong = assertThrows(ApiException.class,
                () -> service.update("silver_unique", new DqThresholdUpdateRequest(0.1, "x".repeat(501)), "operator",
                        AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, tooLong.code());

        ApiException resetTooLong = assertThrows(ApiException.class,
                () -> service.reset("silver_unique", "x".repeat(501), "operator", AuditContext.system()).block());
        assertEquals(ErrorCode.CLIENT_BAD_REQUEST, resetTooLong.code());
    }
}
