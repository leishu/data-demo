package com.demo.lake.server.governance.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** owner 解析：按检查项的精确表名查资产目录，查不到必须落 "-" 而不是抛异常。 */
class QualityOwnerServiceTest {

    private final QualityOwnerService service = new QualityOwnerService();

    @Test
    void 已知检查项按表名查出目录里的责任人() {
        assertEquals("数据平台组", service.ownerOf("silver_unique"));
        assertEquals("数据平台组", service.ownerOf("silver_bronze_reconcile"));
        assertEquals("经营分析组", service.ownerOf("silver_gold_reconcile"));
        assertEquals("经营分析组", service.ownerOf("gold_share_anomaly"));
    }

    @Test
    void 未知检查项与空名返回保底横杠() {
        assertEquals("-", service.ownerOf("not_a_check"));
        assertEquals("-", service.ownerOf(null));
        assertEquals("-", service.ownerOf(""));
    }
}
