package com.demo.lake.server.pipeline.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** PipelineStatus 的逐条口径：先命中先返回，UNKNOWN 不等于 NO_DATA。 */
class PipelineStatusTest {

    @Test
    void landingDistinguishesUnscannedEmptyReadyAndPartial() {
        assertEquals(PipelineStatus.UNKNOWN, PipelineStatus.landing(false, 0, false));
        assertEquals(PipelineStatus.NO_DATA, PipelineStatus.landing(true, 0, false));
        assertEquals(PipelineStatus.OK, PipelineStatus.landing(true, 3, true));
        assertEquals(PipelineStatus.PARTIAL, PipelineStatus.landing(true, 3, false));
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
                        PipelineStatus.NO_DATA, PipelineStatus.NO_DATA)));
    }

    @Test
    void allOkRequiresEveryLayerOk() {
        assertTrue(PipelineStatus.allOk(List.of(PipelineStatus.OK, PipelineStatus.OK,
                PipelineStatus.OK, PipelineStatus.OK)));
        assertFalse(PipelineStatus.allOk(List.of(PipelineStatus.OK, PipelineStatus.NO_DATA,
                PipelineStatus.OK, PipelineStatus.OK)));
    }
}
