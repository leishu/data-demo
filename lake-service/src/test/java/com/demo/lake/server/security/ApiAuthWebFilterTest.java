package com.demo.lake.server.security;

import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 鉴权过滤器的纯函数部分：Basic 解析、口令匹配、路径 → 角色映射 */
class ApiAuthWebFilterTest {

    @Test
    void basic凭据解析支持冒号和大小写scheme() {
        String encoded = Base64.getEncoder().encodeToString("operator:p:ss".getBytes(StandardCharsets.UTF_8));
        ApiAuthWebFilter.Credentials creds = ApiAuthWebFilter.parseBasic("basic " + encoded);
        assertEquals("operator", creds.username());
        assertEquals("p:ss", creds.password());

        assertNull(ApiAuthWebFilter.parseBasic("Bearer abc"));
        assertNull(ApiAuthWebFilter.parseBasic("Basic !!!not-base64"));
    }

    @Test
    void noop口令前缀与定长比较() {
        assertTrue(ApiAuthWebFilter.passwordMatches("{noop}demo", "demo"));
        assertFalse(ApiAuthWebFilter.passwordMatches("{noop}demo", "Demo"));
        assertFalse(ApiAuthWebFilter.passwordMatches(null, "demo"));
    }

    @Test
    void 接口按最小权限分角色() {
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/stream", HttpMethod.POST));
        // P1/P2 新增入口：历史/收藏/模板/导出都要求 QUERY 角色
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/export", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/history", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/favorites", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/favorites", HttpMethod.POST));
        assertEquals(List.of("QUERY"),
                ApiAuthWebFilter.requiredRoles("/api/query/favorites/1", HttpMethod.DELETE));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/templates", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/query/templates/render", HttpMethod.POST));
        // 语义层六个入口（目录/单指标/渲染/查询/批量/导出）都落 QUERY 分支
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics/gmv", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics/render", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics/query", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics/query/batch", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/semantics/export", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/config", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/governance/assets", HttpMethod.GET));
        // 治理总览只读聚合（含审计异常）：AUDITOR 单独角色也可读
        assertEquals(List.of("QUERY", "AUDITOR"),
                ApiAuthWebFilter.requiredRoles("/api/governance/overview", HttpMethod.GET));
        // 质量阈值：读配置 QUERY，改阈值/恢复默认 BATCH
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/governance/dq/thresholds", HttpMethod.GET));
        assertEquals(List.of("BATCH"),
                ApiAuthWebFilter.requiredRoles("/api/governance/dq/thresholds/silver_unique", HttpMethod.PUT));
        assertEquals(List.of("BATCH"),
                ApiAuthWebFilter.requiredRoles("/api/governance/dq/thresholds/silver_unique", HttpMethod.DELETE));
        // 经营报表三个入口都要求 QUERY 角色
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/reports/overview", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/reports/merchants", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/reports/categories", HttpMethod.GET));
        // 采样按角色切脱敏视图：auditor 读基础表明文，必须能进这个端点
        assertEquals(List.of("QUERY", "AUDITOR"),
                ApiAuthWebFilter.requiredRoles("/api/tables/silver_orders/sample", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/tables", HttpMethod.GET));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/batch/runs", HttpMethod.GET));
        // 列表查询改成 POST + body 收拢参数后仍是只读接口，不能因此要求 BATCH
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/batch/runs", HttpMethod.POST));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/api/batch/runs/run-1/cancel", HttpMethod.POST));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/api/batch/init", HttpMethod.POST));
        // P1 回填批次：创建 BATCH、列表 QUERY；告警历史 QUERY、确认/评估 BATCH
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/batch/backfill-batches", HttpMethod.GET));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/api/batch/backfill-batches", HttpMethod.POST));
        assertEquals(List.of("QUERY"), ApiAuthWebFilter.requiredRoles("/api/pipeline/alerts", HttpMethod.POST));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/api/pipeline/alerts/evaluate", HttpMethod.POST));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/api/pipeline/alerts/a1/ack", HttpMethod.POST));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/actuator/metrics", HttpMethod.GET));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles("/actuator/loggers", HttpMethod.GET));
        // 改日志级别是运维特权：BATCH 只能读，POST 必须 OPS
        assertEquals(List.of("OPS"), ApiAuthWebFilter.requiredRoles("/actuator/loggers", HttpMethod.POST));
        assertEquals(List.of("OPS"), ApiAuthWebFilter.requiredRoles("/actuator/loggers/com.demo.lake", HttpMethod.POST));
        assertEquals(List.of("AUDITOR"), ApiAuthWebFilter.requiredRoles("/api/audit/sql/abc", HttpMethod.GET));
        assertEquals(List.of("AUDITOR"),
                ApiAuthWebFilter.requiredRoles("/api/audit/report/export", HttpMethod.POST));
        // 事件列表同时放 QUERY / AUDITOR：auditor 只有 AUDITOR 角色，也要能看列表
        assertEquals(List.of("QUERY", "AUDITOR"), ApiAuthWebFilter.requiredRoles("/api/audit", HttpMethod.GET));
        // PRD Q7 导出审批：决策是独立审批人特权；申请与列表申请人/审批人都能进
        assertEquals(List.of("QUERY", "EXPORT_APPROVER"),
                ApiAuthWebFilter.requiredRoles("/api/exports/approvals", HttpMethod.POST));
        assertEquals(List.of("QUERY", "EXPORT_APPROVER"),
                ApiAuthWebFilter.requiredRoles("/api/exports/approvals", HttpMethod.GET));
        assertEquals(List.of("EXPORT_APPROVER"),
                ApiAuthWebFilter.requiredRoles("/api/exports/approvals/a1/decision", HttpMethod.POST));
        assertTrue(ApiAuthWebFilter.requiredRoles("/api/unknown", HttpMethod.GET).isEmpty());
    }

    @Test
    void external模式解析网关身份头() {
        LakeProperties.Security conf = new LakeProperties().getSecurity();
        assertFalse(ApiAuthWebFilter.isExternal(conf));
        conf.setMode("EXTERNAL");
        assertTrue(ApiAuthWebFilter.isExternal(conf));
        conf.setMode("garbage");
        assertFalse(ApiAuthWebFilter.isExternal(conf));

        assertEquals("alice", ApiAuthWebFilter.firstNonBlank("", " alice ", "bob"));
        assertNull(ApiAuthWebFilter.firstNonBlank("", null));
        assertEquals(List.of("QUERY", "BATCH"),
                ApiAuthWebFilter.parseForwardedRoles(" QUERY, BATCH,QUERY, "));
        assertTrue(ApiAuthWebFilter.parseForwardedRoles(null).isEmpty());
        assertTrue(ApiAuthWebFilter.isValidIdentity("alice_01.x-ops"));
        assertFalse(ApiAuthWebFilter.isValidIdentity(""));
        assertFalse(ApiAuthWebFilter.isValidIdentity("a".repeat(65)));
        assertFalse(ApiAuthWebFilter.isValidIdentity("alice\nX-Forwarded-Roles: OPS"));
        assertFalse(ApiAuthWebFilter.isValidIdentity("alice bob"));
    }

    @Test
    void 编码路径与matrix参数按解码后口径匹配角色() {
        assertEquals("/api/audit/sql/e1", ApiAuthWebFilter.canonicalPath("/api/%61udit/sql/e1"));
        assertEquals("/api/audit/sql/e1", ApiAuthWebFilter.canonicalPath("/api/audit;v=1/sql/e1"));
        assertEquals(List.of("AUDITOR"), ApiAuthWebFilter.requiredRoles(
                ApiAuthWebFilter.canonicalPath("/api/%61udit/sql/e1"), HttpMethod.GET));
        assertEquals(List.of("BATCH"), ApiAuthWebFilter.requiredRoles(
                ApiAuthWebFilter.canonicalPath("/api/%62atch/runs/r1/cancel"), HttpMethod.POST));
        assertNull(ApiAuthWebFilter.canonicalPath("/ui/../api/audit/sql/e1"));
        assertNull(ApiAuthWebFilter.canonicalPath("/api/%2e%2e/audit/sql/e1"));
        assertNull(ApiAuthWebFilter.canonicalPath("/api/audit/sql/a%2Fb"));
        assertNull(ApiAuthWebFilter.canonicalPath("/api//audit/sql/e1"));
        assertNull(ApiAuthWebFilter.canonicalPath("/api/%zz"));
    }

    @Test
    void 静态页面和探针公开其它接口私有() {
        assertTrue(ApiAuthWebFilter.isPublic("/"));
        assertTrue(ApiAuthWebFilter.isPublic("/ui/assets/index.js"));
        // 落地页的跳转脚本：CSP 不允许内联脚本，它必须能被匿名取到，否则 / 永远停在加载态
        assertTrue(ApiAuthWebFilter.isPublic("/entry.js"));
        assertTrue(ApiAuthWebFilter.isPublic("/actuator/health"));
        assertTrue(ApiAuthWebFilter.isPublic("/actuator/health/liveness"));
        assertFalse(ApiAuthWebFilter.isPublic("/actuator/metrics"));
        assertFalse(ApiAuthWebFilter.isPublic("/api/config"));
    }
}
