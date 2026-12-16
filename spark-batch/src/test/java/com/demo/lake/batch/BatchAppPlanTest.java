package com.demo.lake.batch;

import com.demo.lake.batch.job.ReadinessScanJob;
import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.common.cli.Args;
import com.demo.lake.common.pipeline.PipelineLimits;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 锁住 --job all 的作业顺序：新作业要么是链路的一环，要么明确只在显式 --job 时跑。 */
class BatchAppPlanTest {

    @Test
    void all按建表加工质量维护巡检顺序跑() {
        List<String> plan = BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.ALL}));
        assertEquals(List.of(LakeJobs.INIT, LakeJobs.INGEST, LakeJobs.TRANSFORM,
                LakeJobs.QUALITY, LakeJobs.MAINTAIN, LakeJobs.SHOW), plan);
    }

    @Test
    void all带evolve时在加工之后插入演进() {
        List<String> plan = BatchApp.resolvePlan(
                Args.parse(new String[]{"--job", LakeJobs.ALL, "--evolve"}));
        assertEquals(List.of(LakeJobs.INIT, LakeJobs.INGEST, LakeJobs.TRANSFORM, LakeJobs.EVOLVE,
                LakeJobs.QUALITY, LakeJobs.MAINTAIN, LakeJobs.SHOW), plan);
    }

    @Test
    void 单作业模式不展开成全链路() {
        assertEquals(List.of(LakeJobs.QUALITY),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.QUALITY})));
        assertEquals(List.of(LakeJobs.RETENTION),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.RETENTION})));
    }

    /** 夹具生成器只给 CLI 用：不进 all、不进服务白名单，只能显式 --job fixture-source 触发 */
    @Test
    void 夹具生成器不进全链路与服务白名单() {
        assertFalse(LakeJobs.CHOICES.contains(LakeJobs.FIXTURE_SOURCE));
        assertFalse(BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.ALL}))
                .contains(LakeJobs.FIXTURE_SOURCE));
        assertEquals(List.of(LakeJobs.FIXTURE_SOURCE),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.FIXTURE_SOURCE})));
    }

    /** 库存扫描是观测链路：注册、进白名单，但不进 --job all（混进全链路只会多一步无意义的 listing） */
    @Test
    void 库存扫描可显式触发但不进全链路() {
        assertTrue(LakeJobs.NAMES.contains(LakeJobs.READINESS_SCAN));
        assertFalse(BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.ALL}))
                .contains(LakeJobs.READINESS_SCAN));
        assertEquals(List.of(LakeJobs.READINESS_SCAN),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.READINESS_SCAN})));
    }

    /** 恢复校验是只读后置步骤：注册、进白名单，但不进 --job all；backup 是脚本不是作业 */
    @Test
    void 恢复校验可显式触发但不进全链路() {
        assertTrue(LakeJobs.CHOICES.contains(LakeJobs.RESTORE_VERIFY));
        assertFalse(LakeJobs.NAMES.contains("backup"), "backup 不注册成批作业");
        assertFalse(BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.ALL}))
                .contains(LakeJobs.RESTORE_VERIFY));
        assertEquals(List.of(LakeJobs.RESTORE_VERIFY),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.RESTORE_VERIFY})));
    }

    /** 审计清理是破坏性维护：注册、进白名单但标 cliOnly，不进 --job all（也不取业务表租约） */
    @Test
    void 审计清理可显式触发但不进全链路() {
        assertTrue(LakeJobs.CHOICES.contains(LakeJobs.AUDIT_RETENTION));
        assertTrue(LakeJobs.visible(List.of(LakeJobs.AUDIT_RETENTION)).get(0).cliOnly());
        assertFalse(BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.ALL}))
                .contains(LakeJobs.AUDIT_RETENTION));
        assertEquals(List.of(LakeJobs.AUDIT_RETENTION),
                BatchApp.resolvePlan(Args.parse(new String[]{"--job", LakeJobs.AUDIT_RETENTION})));
    }

    /**
     * 常量同源：库存窗口与接口跨度的硬上限必须引用同一个 92。
     * 这条断言的作用不是测数，是防止作业里写 92、Controller 里再写 92——看起来对、实则复制两份。
     */
    @Test
    void 库存窗口与接口上限同源() {
        assertEquals(PipelineLimits.MAX_WINDOW_DAYS, ReadinessScanJob.DEFAULT_DAYS);
    }
}
