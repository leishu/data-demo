package com.demo.lake.server.observability.service;

import com.demo.lake.common.catalog.LakeViews;
import com.demo.lake.common.config.PlatformConfig;
import com.demo.lake.common.sql.SqlScript;
import com.demo.lake.server.config.LakeProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 建/刷新脱敏视图（{@code CREATE OR REPLACE VIEW}）。
 *
 * <p>视图定义走 platform-common 的 {@code sql/view/} 模板，和 DDL 一样是单一事实源；
 * 这里只负责执行。基础表还没建（没跑 init）或 Trino 没起时保留降级：服务照常启动，
 * 查询接口会按既有逻辑返回 503。</p>
 *
 * <p>首轮 DDL 也不在启动线程上做：Trino 慢或没起时不能把服务启动（以及 K8s readiness）拖住。
 * 整个建/补建过程在一条虚拟线程上按指数退避重试（间隔上限见 {@code lake.views.*}），
 * Trino / 基础表就绪后 viewer、analyst 的采样会自动恢复，不必重启服务或手动跑
 * {@code bin/init-views.sh}。视图全部建成后线程退出；停机时中断。</p>
 *
 * <p>不用 {@link com.demo.lake.server.query.service.QueryService}：那条路径有只读守卫，
 * 会把 CREATE VIEW 拦掉；这里是服务自己可信的内部 DDL，直接用用户 Trino 连接池。</p>
 */
@Component
@Slf4j
public class LakeViewDdl {

    private final JdbcTemplate jdbc;
    private final PlatformConfig platformConfig;
    private final LakeProperties properties;
    private final AtomicBoolean running = new AtomicBoolean();
    private volatile Thread worker;

    // 容器里有三个 JdbcTemplate（stateJdbc / trinoJdbc / internalTrinoJdbc）：视图 DDL 必须走用户 Trino 那个，
    // 所以不能用 Lombok 生成的构造器，这里显式标 @Qualifier。
    public LakeViewDdl(@Qualifier("trinoJdbc") JdbcTemplate jdbc, PlatformConfig platformConfig,
                       LakeProperties properties) {
        this.jdbc = jdbc;
        this.platformConfig = platformConfig;
        this.properties = properties;
    }

    @PostConstruct
    void start() {
        running.set(true);
        // 首轮也要异步：4 条 CREATE VIEW 串行走用户 Trino 池，慢起来会拖住整个 Spring 启动。
        worker = Thread.ofVirtual().name("lake-view-ddl").start(this::createAndRetry);
        log.info("脱敏视图后台初始化已启动（首次 {}ms，上限 {}ms）",
                properties.getViews().getRetryInitialDelayMs(), properties.getViews().getRetryMaxDelayMs());
    }

    @PreDestroy
    void stop() {
        running.set(false);
        Thread retryWorker = worker;
        if (retryWorker == null) {
            return;
        }
        retryWorker.interrupt();
        try {
            retryWorker.join(1_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        worker = null;
    }

    /** 包内可见，单测用：确认补建完成或停机后后台线程确实退出。 */
    boolean isRetrying() {
        Thread retryWorker = worker;
        return retryWorker != null && retryWorker.isAlive();
    }

    private void createAndRetry() {
        List<String> pending;
        try {
            pending = new ArrayList<>(LakeViews.all(platformConfig));
        } catch (RuntimeException e) {
            log.error("装载脱敏视图模板失败，后台初始化中止", e);
            return;
        }
        LakeProperties.Views conf = properties.getViews();
        long initialDelayMs = Math.max(1, conf.getRetryInitialDelayMs());
        long maxDelayMs = Math.max(initialDelayMs, conf.getRetryMaxDelayMs());
        long nextDelayMs = initialDelayMs;
        int round = 0;
        while (running.get() && !pending.isEmpty()) {
            // 首轮立即执行；之后的轮次才按退避等待
            if (round > 0 && (!sleep(nextDelayMs) || !running.get())) {
                return;
            }
            round++;
            int before = pending.size();
            for (Iterator<String> iterator = pending.iterator(); iterator.hasNext(); ) {
                String sql = iterator.next();
                if (execute(sql)) {
                    iterator.remove();
                    log.info("脱敏视图已就绪: {}", SqlScript.oneLine(sql, 120));
                }
            }
            if (pending.isEmpty()) {
                return;
            }
            // 有进展就回到初始间隔；连续失败才退避，最高不超过上限
            boolean progressed = pending.size() < before;
            nextDelayMs = progressed ? initialDelayMs : Math.min(maxDelayMs, nextDelayMs * 2);
            if (round == 1) {
                log.warn("脱敏视图有 {} 条未创建，后台退避补建中（首次 {}ms，上限 {}ms）",
                        pending.size(), initialDelayMs, maxDelayMs);
            } else {
                log.warn("脱敏视图仍未就绪（{} 条，{}ms 后再试）", pending.size(), nextDelayMs);
            }
        }
    }

    private static boolean sleep(long delayMs) {
        try {
            Thread.sleep(delayMs);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private boolean execute(String sql) {
        try {
            jdbc.execute(sql);
            return true;
        } catch (DataAccessException e) {
            log.debug("创建脱敏视图失败（表未建或 Trino 未就绪）: {}", e.getMessage());
            return false;
        }
    }
}
