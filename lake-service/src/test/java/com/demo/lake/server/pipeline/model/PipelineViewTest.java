package com.demo.lake.server.pipeline.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** 角色 → 默认视图：运维职责优先；拿不到角色时回退矩阵（与接口默认 14 天一致）。 */
class PipelineViewTest {

    @Test
    void operatorRolesDefaultToMatrix() {
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of("BATCH")));
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of("OPS")));
        // operator 同时有 QUERY 与 BATCH：只要带运维职责，就以矩阵为默认，
        // 否则每天第一眼看到的是一张月历、还要手动切回来
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of("QUERY", "BATCH")));
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of("BATCH", "OPS")));
    }

    @Test
    void consumerRolesDefaultToCalendar() {
        assertEquals(PipelineView.CALENDAR, PipelineView.defaultFor(List.of("QUERY")));
        assertEquals(PipelineView.CALENDAR, PipelineView.defaultFor(List.of("QUERY", "ANALYST")));
        assertEquals(PipelineView.CALENDAR, PipelineView.defaultFor(List.of("AUDITOR")));
    }

    @Test
    void missingOrUnknownRolesFallBackToMatrix() {
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of()));
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(null));
        // 未知角色不猜成月历：默认矩阵是接口文档写死的窗口（近 14 个业务日）
        assertEquals(PipelineView.MATRIX, PipelineView.defaultFor(List.of("SOMETHING_ELSE")));
    }

    @Test
    void parseTreatsBlankAsUnspecifiedAndIsCaseInsensitive() {
        assertNull(PipelineView.parse(null));
        assertNull(PipelineView.parse("  "));
        assertEquals(PipelineView.CALENDAR, PipelineView.parse("calendar"));
        assertEquals(PipelineView.MATRIX, PipelineView.parse(" Matrix "));
    }
}
