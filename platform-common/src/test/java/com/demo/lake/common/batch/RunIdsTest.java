package com.demo.lake.common.batch;

import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RunIdsTest {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd-HH-mm");

    @Test
    void generate生成符合格式且时间落在展示时区() {
        String id = RunIds.generate();
        assertTrue(id.matches("run-\\d{4}-\\d{2}-\\d{2}-\\d{2}-\\d{2}-[0-9a-f]{12}"),
                "ID 形状不对: " + id);
        // 必须是展示时区（默认北京），不是 JVM 默认时区：在 UTC 容器里跑测试也要通过，
        // 否则 ID 上的时间与页面显示的开始时间差 8 小时（TIME_SEMANTICS.md 规则 6）
        Instant idTime = LocalDateTime.parse(id.substring(4, 20), TIME)
                .atZone(PlatformConfig.DEFAULT_DISPLAY_ZONE).toInstant();
        assertTrue(Duration.between(idTime, Instant.now()).abs().compareTo(Duration.ofMinutes(2)) <= 0,
                "ID 时间偏离展示时区当前时刻过远: " + idTime);
    }

    @Test
    void generate不受JVM默认时区影响() {
        // 把 JVM 默认时区拧到 UTC-8 也不能漂：时间部分只认展示时区
        java.util.TimeZone original = java.util.TimeZone.getDefault();
        try {
            java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Etc/GMT+8"));
            String id = RunIds.generate();
            Instant idTime = LocalDateTime.parse(id.substring(4, 20), TIME)
                    .atZone(PlatformConfig.DEFAULT_DISPLAY_ZONE).toInstant();
            assertTrue(Duration.between(idTime, Instant.now()).abs().compareTo(Duration.ofMinutes(2)) <= 0,
                    "ID 时间跟着 JVM 默认时区漂了: " + idTime);
        } finally {
            java.util.TimeZone.setDefault(original);
        }
    }

    @Test
    void generate在同一分钟内唯一() {
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            ids.add(RunIds.generate());
        }
        assertEquals(1000, ids.size());
    }

    @Test
    void resolve优先用命令行传入的ID() {
        assertEquals("given-id", RunIds.resolve(Args.parse(new String[]{"--run-id", "given-id"})));
    }

    @Test
    void resolveBackfill同一把key得到同一个runId() {
        Args first = Args.parse(new String[]{"--backfill-key", "oct-2026"});
        Args second = Args.parse(new String[]{"--backfill-key", "oct-2026"});
        assertEquals("backfill-oct-2026", RunIds.resolveBackfill(first));
        assertEquals("backfill-oct-2026", RunIds.resolveBackfill(second));
        assertEquals("backfill-oct-2026", first.get(RunIds.ARG));
    }

    @Test
    void resolveBackfill拒绝与日常runId混用() {
        Args args = Args.parse(new String[]{"--backfill-key", "oct-2026", "--run-id", "run-daily"});
        assertThrows(IllegalArgumentException.class, () -> RunIds.resolveBackfill(args));
    }

    @Test
    void 回填key长度受状态库runId列宽约束() {
        // backfill- 占 9 字符，key 最多 71 字符，拼出的 run_id 恰好 80 字符
        String maxKey = "k".repeat(RunIds.MAX_RUN_ID_LENGTH - "backfill-".length());
        assertEquals("backfill-" + maxKey,
                RunIds.resolveBackfill(Args.parse(new String[]{"--backfill-key", maxKey})));
        assertThrows(IllegalArgumentException.class,
                () -> RunIds.resolveBackfill(Args.parse(new String[]{"--backfill-key", maxKey + "x"})));
    }

    @Test
    void 显式runId原样透传由下游按列宽截断() {
        String longId = "r".repeat(100);
        assertEquals(longId, RunIds.resolve(Args.parse(new String[]{"--run-id", longId})));
    }
}
