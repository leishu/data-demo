package com.demo.lake.server.support;

import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.common.sql.SqlTemplate;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 状态库 DDL 模板的守卫：模板漂移、表名与 Java 常量不一致都会在这里挂掉。 */
class StateDbDdlTest {

    /** 模板里唯一带占位符的是恢复重置模板的 ${now_ms}；统一渲染后再校验结构与语句切分。 */
    private static final Map<String, String> TEMPLATE_VARS = Map.of("now_ms", "1700000000000");

    @Test
    void everyTemplateLoadsAndSplitsIntoStatements() {
        for (String resource : StateDbDdl.all()) {
            String script = SqlScript.readResource(resource);
            assertFalse(script.trim().isEmpty(), resource + " 为空");
            String rendered = SqlTemplate.renderResource(resource, TEMPLATE_VARS);
            assertFalse(SqlTemplate.hasUnresolved(rendered), resource + " 残留未解析占位符");
            assertFalse(SqlScript.split(rendered).isEmpty(), resource + " 没有可执行语句");
        }
    }

    @Test
    void tableNamesMatchJavaConstants() {
        assertTrue(StateDbDdl.schemaBatch().contains(StateDbTables.BATCH_SCHEMA));
        assertTrue(StateDbDdl.schemaAudit().contains(StateDbTables.AUDIT_SCHEMA));
        assertTrue(StateDbDdl.serverLocks().contains(StateDbTables.SERVER_LOCKS));
        assertTrue(StateDbDdl.queryLeases().contains(StateDbTables.QUERY_LEASES));
        assertTrue(StateDbDdl.queryEvents().contains(StateDbTables.QUERY_EVENTS));
        assertTrue(StateDbDdl.queryWindows().contains(StateDbTables.QUERY_WINDOWS));
        assertTrue(StateDbDdl.queryCounters().contains(StateDbTables.QUERY_COUNTERS));
        assertTrue(StateDbDdl.batchCounters().contains(StateDbTables.BATCH_COUNTERS));
        assertTrue(StateDbDdl.pipelineLocks().contains(StateDbTables.PIPELINE_LOCKS));
        assertTrue(StateDbDdl.batchRuns().contains(StateDbTables.BATCH_RUNS));
        assertTrue(StateDbDdl.idempotency().contains(StateDbTables.IDEMPOTENCY));
        assertTrue(StateDbDdl.batchLogLines().contains(StateDbTables.BATCH_LOG_LINES));
        assertTrue(StateDbDdl.queryText().contains(StateDbTables.QUERY_TEXT));

        List<String> indexes = StateDbDdl.queryIndexes();
        assertTrue(indexes.size() == 4);
        assertTrue(indexes.getFirst().contains(StateDbTables.QUERY_EVENTS));
        assertTrue(indexes.get(1).contains(StateDbTables.QUERY_EVENTS));
        assertTrue(indexes.get(2).contains(StateDbTables.QUERY_LEASES));
        assertTrue(indexes.get(3).contains(StateDbTables.QUERY_WINDOWS));
        assertTrue(StateDbDdl.batchRunsIndex().contains(StateDbTables.BATCH_RUNS));
        assertTrue(StateDbDdl.batchRunsStatusIndex().contains(StateDbTables.BATCH_RUNS));
    }

    @Test
    void addHandleColumnDefinitionMatchesCreateTable() {
        String definition = StateDbDdl.batchRunsAddHandle().trim();
        assertTrue(definition.equals("handle VARCHAR(255)"), "迁移列定义变了: " + definition);
        assertTrue(StateDbDdl.batchRuns().contains(definition), "建表与迁移的列定义不一致");
        assertFalse(definition.contains(";"), "列定义片段不能带分号");
    }

    @Test
    void 新增列定义与建表保持一致() {
        // G02 加的三列也必须同时出现在 CREATE TABLE 里：否则新装环境要靠 ensureColumn 补，
        // 建表语句就不再是「最新结构」的单一事实源，老库升级路径和新装路径也会不一致
        for (String definition : List.of(
                StateDbDdl.batchRunsAddQueued().trim(),
                StateDbDdl.batchRunsAddRecoverable().trim(),
                StateDbDdl.batchRunsAddLogicalDate().trim(),
                StateDbDdl.batchRunsAddRunKind().trim(),
                StateDbDdl.batchRunsAddFailureClass().trim(),
                StateDbDdl.batchRunsAddRunSeq().trim())) {
            assertTrue(StateDbDdl.batchRuns().contains(definition), "建表与迁移的列定义不一致: " + definition);
            assertFalse(definition.contains(";"), "列定义片段不能带分号");
        }
    }

    @Test
    void 审计事件表与索引在模板与常量中一致且不在临时态集合() {
        String ddl = StateDbDdl.auditEvents();
        assertTrue(ddl.contains(StateDbTables.AUDIT_EVENTS), "建表模板要落在 " + StateDbTables.AUDIT_EVENTS);
        // 链列在建表时就一次到位（G04.8 写 chain_id + seq，G04.7 填 prev_hash + hash）
        for (String column : List.of("event_id", "chain_id", "seq", "at_ms", "event", "actor", "roles",
                "client_ip", "request_id", "outcome", "sql_fp", "fields_json", "instance_id",
                "prev_hash", "hash", "legal_hold")) {
            assertTrue(ddl.contains(column), "建表缺列 " + column);
        }
        assertTrue(ddl.contains("UNIQUE (chain_id, seq)"), "必须有 (chain_id, seq) 唯一约束兜底链顺序");

        List<String> indexes = StateDbDdl.auditEventsIndexes();
        assertTrue(indexes.size() == 6, "审计事件索引应为 6 条，实际 " + indexes.size());
        for (String index : indexes) {
            assertTrue(index.contains(StateDbTables.AUDIT_EVENTS), "索引要落在 " + StateDbTables.AUDIT_EVENTS);
        }
        // 审计是合规事实，恢复后必须保留：绝不能进 EPHEMERAL
        assertFalse(StateDbTables.EPHEMERAL.contains(StateDbTables.AUDIT_EVENTS));
    }

    @Test
    void 逻辑运行唯一索引覆盖三个维度加运行序号() {
        String index = StateDbDdl.batchRunsLogicalIndex();
        assertTrue(index.contains("UNIQUE"), "必须是唯一索引: " + index);
        assertTrue(index.contains(StateDbTables.BATCH_RUNS), "索引要落在 " + StateDbTables.BATCH_RUNS);
        // 不带 run_seq 的三列索引等价于「每类每天一条」，会把只读作业的第二次运行挡掉
        for (String column : List.of("job", "logical_date", "run_kind", "run_seq")) {
            assertTrue(index.contains(column), "索引缺列 " + column + ": " + index);
        }
        assertTrue(StateDbDdl.batchRunsDropLegacyLogicalIndex().contains("uq_batch_runs_logical"),
                "老库的三列索引必须显式删掉，否则新索引建了也不生效");
    }
}
