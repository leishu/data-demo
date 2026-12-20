package com.demo.lake.server.pipeline.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** PipelineStatus 的逐条口径：先命中先返回，UNKNOWN 不等于 NO_DATA。 */
class PipelineStatusTest {

    @Test
    void landingDistinguishesUnscannedReadFailedEmptyReadyAndPartial() {
        assertEquals(PipelineStatus.UNKNOWN, PipelineStatus.landing(false, true, 0, false));
        assertEquals(PipelineStatus.UNKNOWN, PipelineStatus.landing(true, false, 0, false),
                "读取落地目录失败是未知，不是上游无数据");
        assertEquals(PipelineStatus.UNKNOWN, PipelineStatus.landing(true, false, 3, true));
        assertEquals(PipelineStatus.NO_DATA, PipelineStatus.landing(true, true, 0, false));
        assertEquals(PipelineStatus.OK, PipelineStatus.landing(true, true, 3, true));
        assertEquals(PipelineStatus.PARTIAL, PipelineStatus.landing(true, true, 3, false));
    }

    @Test
    void downstreamUsesOwnRowsThenUpstreamEvidenceThenRedResidual() {
        assertEquals(PipelineStatus.OK, PipelineStatus.downstream(2, false, false));
        assertEquals(PipelineStatus.PARTIAL, PipelineStatus.downstream(2, true, true));
        assertEquals(PipelineStatus.OK, PipelineStatus.downstream(2, true, false));
        assertEquals(PipelineStatus.MISSING, PipelineStatus.downstream(0, true, false));
        assertEquals(PipelineStatus.NO_DATA, PipelineStatus.downstream(0, false, true));
    }

    @Test
    void overallClosesCountsAndAppliesPriority() {
        assertEquals(PipelineStatus.OK,
                PipelineStatus.overall(List.of(PipelineStatus.OK, PipelineStatus.OK,
                        PipelineStatus.OK, PipelineStatus.OK)));
        assertEquals(PipelineStatus.MISSING,
                PipelineStatus.overall(List.of(PipelineStatus.MISSING, PipelineStatus.PARTIAL,
                        PipelineStatus.UNKNOWN, PipelineStatus.OK)));
        assertEquals(PipelineStatus.PARTIAL,
                PipelineStatus.overall(List.of(PipelineStatus.PARTIAL, PipelineStatus.UNKNOWN,
                        PipelineStatus.NO_DATA, PipelineStatus.OK)));
        assertEquals(PipelineStatus.NO_DATA,
                PipelineStatus.overall(List.of(PipelineStatus.NO_DATA, PipelineStatus.NO_DATA,
                        PipelineStatus.NO_DATA, PipelineStatus.NO_DATA)));
        assertEquals(PipelineStatus.UNKNOWN,
                PipelineStatus.overall(List.of(PipelineStatus.UNKNOWN, PipelineStatus.NO_DATA,
                        PipelineStatus.NO_DATA, PipelineStatus.NO_DATA)));
        assertEquals(PipelineStatus.UNKNOWN,
                PipelineStatus.overall(List.of(PipelineStatus.OK, PipelineStatus.NO_DATA,
                        PipelineStatus.NO_DATA, PipelineStatus.NO_DATA)),
                "混合已知态（OK + NO_DATA）不能算完成或全无数据");
        assertEquals(PipelineStatus.UNKNOWN, PipelineStatus.overall(List.of()),
                "空 cells 列表按未知处理，不能当作四层全 OK");
    }

    @Test
    void allOkRequiresEveryLayerOk() {
        assertTrue(PipelineStatus.allOk(List.of(PipelineStatus.OK, PipelineStatus.OK,
                PipelineStatus.OK, PipelineStatus.OK)));
        assertFalse(PipelineStatus.allOk(List.of(PipelineStatus.OK, PipelineStatus.NO_DATA,
                PipelineStatus.OK, PipelineStatus.OK)));
        assertFalse(PipelineStatus.allOk(List.of()), "空列表不能当作四层全 OK");
    }
}
