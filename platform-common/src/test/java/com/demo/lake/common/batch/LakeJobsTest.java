package com.demo.lake.common.batch;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LakeJobsTest {

    @Test
    void 元数据覆盖全部可选作业且顺序一致() {
        List<String> metaNames = LakeJobs.METAS.stream().map(JobMeta::name).collect(Collectors.toList());
        assertEquals(LakeJobs.CHOICES, metaNames);
    }

    @Test
    void 每个作业都有标题和描述() {
        for (JobMeta meta : LakeJobs.METAS) {
            assertFalse(meta.title().isBlank(), meta.name() + " 缺标题");
            assertFalse(meta.desc().isBlank(), meta.name() + " 缺描述");
            assertTrue(JobMeta.PIPELINE.equals(meta.group()) || JobMeta.OTHER.equals(meta.group()),
                    meta.name() + " 分组非法: " + meta.group());
        }
    }

    /** 页面卡片只由白名单决定，顺序按 METAS，不跟配置里写的顺序走 */
    @Test
    void 白名单决定可见卡片() {
        List<String> visible = LakeJobs.visible(List.of(LakeJobs.SHOW, LakeJobs.INIT, LakeJobs.ALL))
                .stream().map(JobMeta::name).collect(Collectors.toList());
        assertEquals(List.of(LakeJobs.INIT, LakeJobs.SHOW, LakeJobs.ALL), visible);
    }

    @Test
    void 空白名单与不认识的作业名都不出卡片() {
        assertTrue(LakeJobs.visible(null).isEmpty());
        assertTrue(LakeJobs.visible(List.of()).isEmpty());
        assertTrue(LakeJobs.visible(List.of("drop-everything")).isEmpty());
    }

    @Test
    void 展示开关与分组() {
        JobMeta verify = LakeJobs.visible(List.of(LakeJobs.VERIFY_SQL)).get(0);
        assertTrue(verify.cliOnly());
        assertFalse(verify.featured());
        assertEquals(JobMeta.OTHER, verify.group());

        JobMeta restoreVerify = LakeJobs.visible(List.of(LakeJobs.RESTORE_VERIFY)).get(0);
        assertTrue(restoreVerify.cliOnly(), "restore-verify 需要 --manifest，页面按钮置灰");
        assertFalse(restoreVerify.featured());
        assertEquals(JobMeta.OTHER, restoreVerify.group());

        JobMeta all = LakeJobs.visible(List.of(LakeJobs.ALL)).get(0);
        assertTrue(all.featured());
        assertFalse(all.cliOnly());

        JobMeta init = LakeJobs.visible(List.of(LakeJobs.INIT)).get(0);
        assertEquals(JobMeta.PIPELINE, init.group());
    }

    /** 次数由作业能力决定：只读/审计/DDL 一天可以多次，写业务表的一天一次 */
    @Test
    void 运行语义按作业能力声明() {
        assertEquals(RunSemantics.READ_ONLY, LakeJobs.semanticsOf(LakeJobs.SHOW));
        assertEquals(RunSemantics.READ_ONLY, LakeJobs.semanticsOf(LakeJobs.VERIFY_SQL));
        assertEquals(RunSemantics.READ_ONLY, LakeJobs.semanticsOf(LakeJobs.RESTORE_VERIFY));
        assertEquals(RunSemantics.AUDIT_WRITE, LakeJobs.semanticsOf(LakeJobs.QUALITY));
        assertEquals(RunSemantics.AUDIT_WRITE, LakeJobs.semanticsOf(LakeJobs.READINESS));
        assertEquals(RunSemantics.AUDIT_WRITE, LakeJobs.semanticsOf(LakeJobs.READINESS_SCAN));
        assertEquals(RunSemantics.DDL_IDEMPOTENT, LakeJobs.semanticsOf(LakeJobs.INIT));
        for (String writeJob : List.of(LakeJobs.INGEST, LakeJobs.TRANSFORM, LakeJobs.EVOLVE,
                LakeJobs.MAINTAIN, LakeJobs.RETENTION, LakeJobs.ALL, LakeJobs.AUDIT_RETENTION)) {
            assertEquals(RunSemantics.WRITE_BUSINESS, LakeJobs.semanticsOf(writeJob),
                    writeJob + " 会改业务表，不能按可重跑处理");
        }
    }

    /** 未登记/白名单外的作业名按最严处理：多给一次重跑，比误放开写入轻 */
    @Test
    void 未登记的作业按业务写入兜底() {
        assertEquals(RunSemantics.WRITE_BUSINESS, LakeJobs.semanticsOf("drop-everything"));
        assertEquals(RunSemantics.WRITE_BUSINESS, LakeJobs.semanticsOf(null));
    }

    @Test
    void 管道租约覆盖所有读写作业() {
        for (String job : List.of(LakeJobs.INIT, LakeJobs.INGEST, LakeJobs.TRANSFORM, LakeJobs.QUALITY,
                LakeJobs.MAINTAIN, LakeJobs.EVOLVE, LakeJobs.RETENTION, LakeJobs.ALL)) {
            assertEquals(LakeJobs.ORDERS_PIPELINE, LakeJobs.lockKeyOf(job), job + " 必须持有 orders 租约");
        }
        for (String job : List.of(LakeJobs.SHOW, LakeJobs.VERIFY_SQL, LakeJobs.RESTORE_VERIFY,
                LakeJobs.READINESS, LakeJobs.READINESS_SCAN, LakeJobs.AUDIT_RETENTION,
                LakeJobs.FIXTURE_SOURCE, "unknown")) {
            assertNull(LakeJobs.lockKeyOf(job), job + " 不写业务表，不应取锁");
        }
        assertNull(LakeJobs.lockKeyOf(null));
    }

    @Test
    void 每个作业都声明了运行语义() {
        for (JobMeta meta : LakeJobs.METAS) {
            assertNotNull(meta.semantics(), meta.name() + " 缺运行语义");
        }
    }
}
