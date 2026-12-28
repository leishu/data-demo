package com.demo.lake.server.controller;

import com.demo.lake.common.batch.JobMeta;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.server.batch.model.JobView;
import com.demo.lake.server.config.LakeProperties;
import com.demo.lake.server.security.ApiPrincipal;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueryControllerConfigTest {

    /** config() 只读配置，不碰 Trino：QueryService 传 null 即可 */
    private Map<String, Object> config(List<String> allowedJobs, ApiPrincipal principal) {
        LakeProperties properties = new LakeProperties();
        properties.getBatch().setAllowedJobs(allowedJobs);
        return new QueryController(null, null, null, null, PlatformConfig.load(), properties, null,
                ExportTestSupport.noApproval())
                .config(principal).block();
    }

    private Map<String, Object> config(List<String> allowedJobs) {
        return config(allowedJobs, new ApiPrincipal("operator", List.of("QUERY", "BATCH")));
    }

    @Test
    @SuppressWarnings("unchecked")
    void 配置接口下发作业卡片() {
        Map<String, Object> batch = (Map<String, Object>) config(LakeJobs.CHOICES).get("batch");
        List<JobView> jobs = (List<JobView>) batch.get("jobs");

        assertEquals(LakeJobs.METAS.size(), jobs.size());
        JobView init = jobs.getFirst();
        assertEquals(LakeJobs.INIT, init.name());
        assertEquals("建库建表", init.title());
        assertEquals(JobMeta.PIPELINE, init.group());
        assertFalse(init.cliOnly());
        assertEquals(LakeJobs.CHOICES, (List<String>) batch.get("allowedJobs"));
        assertTrue(batch.containsKey("commandTemplate"));
        assertTrue(batch.containsKey("ingestSource"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void 普通查询账号看不到内部拓扑() {
        Map<String, Object> config = config(LakeJobs.CHOICES,
                new ApiPrincipal("viewer", List.of("QUERY")));

        assertFalse(config.containsKey("platform"));
        assertFalse(config.containsKey("warehouse"));
        assertFalse(config.containsKey("writeMode"));
        assertFalse(config.containsKey("trinoUrl"));
        assertFalse(((Map<String, Object>) config.get("query")).containsKey("poolSize"));
        assertFalse(((Map<String, Object>) config.get("batch")).containsKey("commandTemplate"));
        assertFalse(((Map<String, Object>) config.get("batch")).containsKey("ingestSource"));
        // 页面仍要用的字段保留
        assertEquals("iceberg", config.get("catalog"));
        assertTrue(((Map<String, Object>) config.get("query")).containsKey("maxRows"));
        assertTrue(((Map<String, Object>) config.get("batch")).containsKey("jobs"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void 不含BATCH的角色即使带OPS也看不到内部拓扑() {
        // configMap 的内部拓扑只看 BATCH：只要不含 BATCH，即使带 OPS 也不回显拓扑。
        // 默认 admin([BATCH,OPS]) 满足 configMap 的 BATCH 判断，但 /api/config 在
        // ApiAuthWebFilter 层要求 QUERY，因此真实请求 403（见 ApiAuthWebFilterTest）。
        for (List<String> roles : List.of(
                List.of("OPS"), List.of("QUERY", "OPS"), List.of("QUERY", "ANALYST"))) {
            Map<String, Object> config = config(LakeJobs.CHOICES, new ApiPrincipal("u", roles));
            assertFalse(config.containsKey("platform"), "roles=" + roles);
            assertFalse(config.containsKey("warehouse"), "roles=" + roles);
            assertFalse(config.containsKey("writeMode"), "roles=" + roles);
            assertFalse(config.containsKey("trinoUrl"), "roles=" + roles);
            assertFalse(((Map<String, Object>) config.get("query")).containsKey("poolSize"), "roles=" + roles);
            assertFalse(((Map<String, Object>) config.get("batch")).containsKey("commandTemplate"), "roles=" + roles);
            assertFalse(((Map<String, Object>) config.get("batch")).containsKey("ingestSource"), "roles=" + roles);
        }
    }

    @Test
    void 关闭鉴权时保持全量回显() {
        LakeProperties properties = new LakeProperties();
        properties.getSecurity().setEnabled(false);
        Map<String, Object> config =
                new QueryController(null, null, null, null, PlatformConfig.load(), properties, null,
                ExportTestSupport.noApproval())
                        .config(null).block();
        assertTrue(config.containsKey("trinoUrl"));
        assertTrue(config.containsKey("platform"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void 白名单收窄后卡片同步减少() {
        Map<String, Object> batch = (Map<String, Object>) config(List.of(LakeJobs.INIT, LakeJobs.ALL)).get("batch");
        List<JobView> jobs = (List<JobView>) batch.get("jobs");

        assertEquals(List.of(LakeJobs.INIT, LakeJobs.ALL), jobs.stream().map(JobView::name).toList());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cliOnly作业带标签下发() {
        Map<String, Object> batch = (Map<String, Object>) config(List.of(LakeJobs.VERIFY_SQL)).get("batch");
        List<JobView> jobs = (List<JobView>) batch.get("jobs");

        assertEquals(1, jobs.size());
        assertEquals(LakeJobs.VERIFY_SQL, jobs.getFirst().name());
        assertTrue(jobs.getFirst().cliOnly());
    }
}
