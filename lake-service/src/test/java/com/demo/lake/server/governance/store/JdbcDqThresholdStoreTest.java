package com.demo.lake.server.governance.store;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 阈值覆盖表：写入/读取/删除。用 H2 内存库验证 DDL 与标准 UPDATE/INSERT 路径；
 * 生产 PostgreSQL 16 未在本单测覆盖（SQL 不用 H2 专有 MERGE ... KEY，已改为双库通用写法）。
 */
class JdbcDqThresholdStoreTest {

    private static JdbcDqThresholdStore store() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:dq_thresholds_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        JdbcDqThresholdStore store = new JdbcDqThresholdStore(new JdbcTemplate(ds));
        store.init();
        return store;
    }

    @Test
    void upsert后能读回并按检查项删除() {
        JdbcDqThresholdStore store = store();

        store.upsert("silver_unique", 0.01, "上游允许少量重复", "operator", 1700000000000L);
        Map<String, JdbcDqThresholdStore.ThresholdOverride> rows = store.findAll();
        assertEquals(1, rows.size());
        JdbcDqThresholdStore.ThresholdOverride row = rows.get("silver_unique");
        assertEquals(0.01, row.threshold());
        assertEquals("上游允许少量重复", row.reason());
        assertEquals("operator", row.updatedBy());
        assertEquals(1700000000000L, row.updatedMs());

        // 同一检查项再次写入是覆盖不是重复行
        store.upsert("silver_unique", 0.02, "调整", "operator2", 1700000001000L);
        assertEquals(1, store.findAll().size());
        assertEquals(0.02, store.findAll().get("silver_unique").threshold());

        store.delete("silver_unique");
        assertTrue(store.findAll().isEmpty());
    }
}
