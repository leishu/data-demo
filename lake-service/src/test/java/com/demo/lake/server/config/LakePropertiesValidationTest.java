package com.demo.lake.server.config;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 启动配置自检：timeout-seconds 低于 5 会破坏报表预算与配额租约的关系 */
class LakePropertiesValidationTest {

    @Test
    void timeout秒数小于5拒绝启动5与60通过() {
        LakeProperties invalid = new LakeProperties();
        invalid.getQuery().setTimeoutSeconds(4);
        IllegalStateException error = assertThrows(IllegalStateException.class, invalid::validate);
        assertTrue(error.getMessage().contains("timeout-seconds"), error.getMessage());

        LakeProperties five = new LakeProperties();
        five.getQuery().setTimeoutSeconds(5);
        assertDoesNotThrow(five::validate);

        LakeProperties sixty = new LakeProperties();
        sixty.getQuery().setTimeoutSeconds(60);
        assertDoesNotThrow(sixty::validate);
    }
}
