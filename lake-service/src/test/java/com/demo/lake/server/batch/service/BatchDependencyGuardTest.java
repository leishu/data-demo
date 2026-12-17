package com.demo.lake.server.batch.service;

import com.demo.lake.common.batch.LakeJobs;
import com.demo.lake.server.config.LakeProperties;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 依赖门配置守卫：配错必须启动失败，而不是等到第一次提交才 409。
 */
class BatchDependencyGuardTest {

    private static final Path DAG_FILE = Path.of("..", "scheduler", "airflow", "dag_lakehouse_daily.py");

    @Test
    void 前置作业拼错时启动失败() {
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, "transfrom"));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("白名单"), e.getMessage());
        assertTrue(e.getMessage().contains("transfrom"), e.getMessage());
    }

    @Test
    void 依赖成环时启动失败() {
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST,
                LakeJobs.INGEST, LakeJobs.TRANSFORM));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("成环"), e.getMessage());
    }

    @Test
    void 依赖自己时启动失败() {
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, LakeJobs.TRANSFORM));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("不能依赖自己"), e.getMessage());
    }

    @Test
    void 依赖写成空串时启动失败() {
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, " "));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("依赖为空"), e.getMessage());
    }

    @Test
    void 就绪门作业不在白名单时启动失败() {
        LakeProperties.Batch conf = batch(Map.of());
        conf.setReadinessJobs(List.of("ingestt"));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("就绪门作业不在白名单"), e.getMessage());
    }

    @Test
    void 与DAG顺序一致时放行() {
        Assumptions.assumeTrue(Files.isReadable(DAG_FILE), "仓库里没有 DAG 文件，跳过");
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST,
                LakeJobs.QUALITY, LakeJobs.TRANSFORM));
        conf.setWorkDir("..");
        assertDoesNotThrow(() -> new BatchDependencyGuard(conf).check());
    }

    /**
     * 质量阻断下游的配置写法：DAG 的 publish task 映射到作业 show（不是 publish），
     * 所以依赖门的键必须是 show，写 publish 会被白名单拦下。
     */
    @Test
    void 质量阻断下游的依赖门键是show而不是publish() {
        Assumptions.assumeTrue(Files.isReadable(DAG_FILE), "仓库里没有 DAG 文件，跳过");
        LakeProperties.Batch valid = batch(Map.of(LakeJobs.TRANSFORM, LakeJobs.INGEST,
                LakeJobs.QUALITY, LakeJobs.TRANSFORM, LakeJobs.SHOW, LakeJobs.QUALITY));
        valid.setWorkDir("..");
        assertDoesNotThrow(() -> new BatchDependencyGuard(valid).check());

        LakeProperties.Batch wrongKey = batch(Map.of(LakeJobs.SHOW, "publish"));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(wrongKey).check());
        assertTrue(e.getMessage().contains("白名单"), e.getMessage());
    }

    @Test
    void DAG的直接前置没配时启动失败() {
        Assumptions.assumeTrue(Files.isReadable(DAG_FILE), "仓库里没有 DAG 文件，跳过");
        // DAG 里 quality 的直接前置是 transform，配成 ingest 就是漏了这条边
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.QUALITY, LakeJobs.INGEST));
        conf.setWorkDir("..");
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new BatchDependencyGuard(conf).check());
        assertTrue(e.getMessage().contains("DAG"), e.getMessage());
    }

    @Test
    void 关掉编排后不校验() {
        LakeProperties.Batch conf = batch(Map.of(LakeJobs.TRANSFORM, "transfrom"));
        conf.setEnabled(false);
        assertDoesNotThrow(() -> new BatchDependencyGuard(conf).check());
    }

    private LakeProperties.Batch batch(Map<String, String> dependencies) {
        LakeProperties.Batch conf = new LakeProperties.Batch();
        conf.setDependencies(dependencies);
        return conf;
    }
}
