package com.demo.lake.server.controller;

import com.demo.lake.server.governance.model.DqThresholdUpdateRequest;
import com.demo.lake.server.governance.model.DqThresholdView;
import com.demo.lake.server.governance.service.DqThresholdService;
import com.demo.lake.server.observability.model.AuditContext;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 阈值接口契约：GET 列表、PUT 修改、DELETE 的 reason 可选。 */
class GovernanceControllerThresholdsTest {

    private DqThresholdView view(boolean overridden) {
        return new DqThresholdView("silver_unique", "订单号唯一性", "ERROR", "DAY", "silver_orders",
                "数据平台组", 0.0, overridden ? 0.05 : 0.0, overridden,
                overridden ? "理由" : null, overridden ? "operator" : null, overridden ? 1L : null);
    }

    private DqThresholdService stub(List<String> calls) {
        return new DqThresholdService(null, null, null, Schedulers.immediate()) {
            @Override
            public Mono<List<DqThresholdView>> thresholds() {
                return Mono.just(List.of(view(true), view(false)));
            }

            @Override
            public Mono<DqThresholdView> update(
                    String checkName,
                    DqThresholdUpdateRequest request,
                    String actor,
                    AuditContext context) {
                calls.add("put:" + checkName + ":" + request.threshold() + ":" + request.reason() + ":" + actor);
                return Mono.just(view(true));
            }

            @Override
            public Mono<DqThresholdView> reset(
                    String checkName,
                    String reason,
                    String actor,
                    AuditContext context) {
                calls.add("delete:" + checkName + ":" + reason + ":" + actor);
                return Mono.just(view(false));
            }
        };
    }

    @Test
    void 列表修改与恢复默认接口转交服务层() {
        List<String> calls = new ArrayList<>();
        GovernanceController controller = new GovernanceController(
                null, null, null, null, null, stub(calls), null);

        assertEquals(2, controller.dqThresholds().block().size());
        controller.updateDqThreshold("silver_unique",
                new DqThresholdUpdateRequest(0.05, "允许少量重复"),
                () -> "operator", null).block();
        controller.resetDqThreshold("silver_unique", null, () -> "operator", null).block();

        assertEquals(List.of(
                "put:silver_unique:0.05:允许少量重复:operator",
                "delete:silver_unique:null:operator"), calls);
    }

    @Test
    void 恢复默认理由允许为空并原样透传() {
        List<String> calls = new ArrayList<>();
        GovernanceController controller = new GovernanceController(
                null, null, null, null, null, stub(calls), null);

        controller.resetDqThreshold("silver_unique", "", null, null).block();

        assertTrue(calls.getFirst().startsWith("delete:silver_unique:"));
        assertTrue(calls.getFirst().endsWith(":anonymous"));
    }
}
