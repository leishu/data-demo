package com.demo.lake.batch.job;

import com.demo.lake.common.quality.QualityCheck;
import com.demo.lake.common.quality.QualityChecks;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 阈值覆盖参数解析与套用：不连 Spark，纯单测。 */
class QualityThresholdArgsTest {

    @Test
    void 空参数返回空覆盖() {
        assertTrue(QualityJob.parseThresholds(null).isEmpty());
        assertTrue(QualityJob.parseThresholds("  ").isEmpty());
    }

    @Test
    void 解析多项覆盖并套回注册表检查项() {
        Map<String, Double> overrides = QualityJob.parseThresholds("silver_unique=0.05, gold_refund_rate=1.5");
        assertEquals(2, overrides.size());
        List<QualityCheck> effective = QualityJob.applyThresholds(QualityChecks.ALL, overrides);

        QualityCheck unique = effective.stream()
                .filter(check -> "silver_unique".equals(check.name()))
                .findFirst()
                .orElseThrow();
        assertEquals(0.05, unique.threshold());
        QualityCheck refund = effective.stream()
                .filter(check -> "gold_refund_rate".equals(check.name()))
                .findFirst()
                .orElseThrow();
        assertEquals(1.5, refund.threshold());
        // 未覆盖的检查项保持默认阈值
        QualityCheck notNull = effective.stream()
                .filter(check -> "silver_not_null".equals(check.name()))
                .findFirst()
                .orElseThrow();
        assertEquals(0.0, notNull.threshold());
        // 注册表常量不能被改
        assertEquals(0.0, QualityChecks.SILVER_UNIQUE.threshold());
    }

    @Test
    void 未知检查项与非法数值被拒绝() {
        assertThrows(IllegalArgumentException.class, () -> QualityJob.parseThresholds("not_a_check=0.1"));
        assertThrows(IllegalArgumentException.class, () -> QualityJob.parseThresholds("silver_unique=abc"));
        assertThrows(IllegalArgumentException.class, () -> QualityJob.parseThresholds("silver_unique=-0.1"));
        assertThrows(IllegalArgumentException.class, () -> QualityJob.parseThresholds("silver_unique"));
    }
}
