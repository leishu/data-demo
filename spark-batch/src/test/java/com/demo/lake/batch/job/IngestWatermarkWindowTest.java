package com.demo.lake.batch.job;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 日常入湖窗口的纯函数测试：不启动 Spark，只锁「水位线 → 落地日窗口」的口径。
 *
 * <p>水位线语义：{@code max(source_dt)} 之后到 UTC 今天（两端都按 `dt=` 目录日）。
 * 显式 {@code --days} 仍然覆盖水位线；无水位线（空表/老表）回退默认 7 天。</p>
 */
class IngestWatermarkWindowTest {

    private static final LocalDate TODAY = LocalDate.of(2026, 12, 12);

    @Test
    void watermarkOnlyReadsDaysAfterTheLastIngestedDay() {
        List<LocalDate> window = IngestJob.dailyWindow(TODAY.minusDays(2), TODAY, null);
        assertEquals(List.of(TODAY.minusDays(1), TODAY), window);
    }

    @Test
    void watermarkCoveringTodayMeansNothingNew() {
        assertTrue(IngestJob.dailyWindow(TODAY, TODAY, null).isEmpty());
        assertTrue(IngestJob.dailyWindow(TODAY.plusDays(1), TODAY, null).isEmpty(),
                "水位线晚于今天（时钟漂移）也不应回读，避免把未来日当成缺口");
    }

    @Test
    void missingWatermarkFallsBackToDefaultWindow() {
        List<LocalDate> window = IngestJob.dailyWindow(null, TODAY, null);
        assertEquals(IngestJob.DEFAULT_WINDOW_DAYS, window.size());
        assertEquals(TODAY.minusDays(IngestJob.DEFAULT_WINDOW_DAYS - 1), window.get(0));
        assertEquals(TODAY, window.get(window.size() - 1));
    }

    @Test
    void explicitDaysOverridesTheWatermark() {
        List<LocalDate> window = IngestJob.dailyWindow(TODAY.minusDays(30), TODAY, 3);
        assertEquals(List.of(TODAY.minusDays(2), TODAY.minusDays(1), TODAY), window);
    }

    @Test
    void explicitDaysMustBePositive() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> IngestJob.dailyWindow(null, TODAY, 0));
        assertTrue(error.getMessage().contains("--days 必须大于 0"), error.getMessage());
    }

    @Test
    void redeliveredOlderDayWithNewerMtimeIsIncluded() {
        LocalDate watermark = TODAY;
        LocalDate redelivered = TODAY.minusDays(1);
        LocalDate alreadyIngested = TODAY.minusDays(2);
        java.util.Map<LocalDate, Long> arrivals = new java.util.LinkedHashMap<>();
        arrivals.put(redelivered, 2_000L);
        arrivals.put(alreadyIngested, 100L);
        java.util.Map<LocalDate, Long> lastIngest = new java.util.LinkedHashMap<>();
        lastIngest.put(redelivered, 1_000L); // 文件晚于上次入湖 → 重投
        lastIngest.put(alreadyIngested, 500L); // 文件早于上次入湖 → 不是重投
        assertEquals(List.of(redelivered),
                IngestJob.redeliveredDays(arrivals, lastIngest, Map.of(), Map.of(), watermark, TODAY));
    }

    @Test
    void redeliveredIgnoresFutureDaysAndNewerThanWatermark() {
        java.util.Map<LocalDate, Long> arrivals = new java.util.LinkedHashMap<>();
        arrivals.put(TODAY.plusDays(1), 9_000L);
        java.util.Map<LocalDate, Long> lastIngest = new java.util.LinkedHashMap<>();
        assertTrue(IngestJob.redeliveredDays(arrivals, lastIngest, Map.of(), Map.of(), TODAY, TODAY).isEmpty());
        // 水位线之后的新日期由日常窗口负责，重投探测不重复收
        arrivals.clear();
        arrivals.put(TODAY, 9_000L);
        assertTrue(IngestJob.redeliveredDays(arrivals, lastIngest, Map.of(), Map.of(),
                TODAY.minusDays(1), TODAY).isEmpty());
    }

    @Test
    void newLandingFileIsDetectedEvenWhenMarkerMtimeIsOlder() {
        // 同日后续追加文件但上游没更新 _SUCCESS：到达时间没变，靠文件名集合差异仍能识别
        LocalDate day = TODAY.minusDays(2);
        Map<LocalDate, Long> arrivals = Map.of(day, 1_000L);
        Map<LocalDate, Long> lastIngest = Map.of(day, 2_000L);
        Map<LocalDate, Set<String>> landingFiles = Map.of(day, Set.of("part-0.parquet", "part-1.parquet"));
        Map<LocalDate, Set<String>> ingestedFiles = Map.of(day, Set.of("part-0.parquet"));

        assertEquals(List.of(day),
                IngestJob.redeliveredDays(arrivals, lastIngest, landingFiles, ingestedFiles, TODAY, TODAY));
    }

    @Test
    void sameFilesWithOlderArrivalAreNotRedelivered() {
        // 时钟偏斜被封顶后，已知文件且到达时间不晚于上次入湖 → 不重复扫描
        LocalDate day = TODAY.minusDays(2);
        Map<LocalDate, Long> arrivals = Map.of(day, 1_000L);
        Map<LocalDate, Long> lastIngest = Map.of(day, 2_000L);
        Map<LocalDate, Set<String>> files = Map.of(day, Set.of("part-0.parquet"));

        assertTrue(IngestJob.redeliveredDays(arrivals, lastIngest, files, files, TODAY, TODAY).isEmpty());
    }

    @Test
    void untrustedFutureArrivalIsIgnoredInsteadOfClampedToNow() {
        long now = 1_000_000L;
        // 未来 mtime 说明时钟不可信：丢弃到达时间信号，不能截成 now（否则每轮都判定 arrivedLater）
        assertEquals(null, IngestJob.trustedArrivalMs(now + 10 * 60 * 1000L, now));
        // 哪怕只超前一点也按不可信处理：容差放行会让补跑在本地时钟追上之前反复重读同一批文件
        assertEquals(null, IngestJob.trustedArrivalMs(now + 1L, now));
        assertEquals(now, IngestJob.trustedArrivalMs(now, now));
        assertEquals(500L, IngestJob.trustedArrivalMs(500L, now));
        assertEquals(null, IngestJob.trustedArrivalMs(null, now));
    }

    @Test
    void landingProbeOnlyExpandsDetailForSuspiciousDays() {
        long now = 1_000_000L;
        // 已入湖且 marker/目录 mtime 早于上次入湖：稳定旧日，不递归列文件
        assertTrue(!IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(1_000L, false), 2_000L, now));
        // 到达信号晚于/等于上次入湖：可能追加或覆盖了文件，需要明细比对
        assertTrue(IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(3_000L, false), 2_000L, now));
        assertTrue(IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(2_000L, false), 2_000L, now));
        // 从未入湖、探针不确定、未来时钟：都需要明细兜底
        assertTrue(IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(1_000L, false), null, now));
        assertTrue(IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(1_000L, true), 2_000L, now));
        assertTrue(IngestJob.needsLandingDetail(
                new IngestJob.LandingProbe(now + 1L, false), 2_000L, now));
    }

    @Test
    void futureMtimeWithSameFilesDoesNotTriggerRepeatedRedelivery() {
        LocalDate day = TODAY.minusDays(2);
        // trustedArrivalMs 返回 null 后 arrivals 不含该日，仅剩文件名集合信号
        Map<LocalDate, Set<String>> files = Map.of(day, Set.of("part-0.parquet"));
        assertTrue(IngestJob.redeliveredDays(Map.of(), Map.of(day, 2_000L), files, files, TODAY, TODAY).isEmpty(),
                "同文件名集合且到达时间不可信时，不能每轮都当成重投日");
    }

    @Test
    void withDaysMergesAndSortsWithoutDuplicates() {
        List<LocalDate> merged = IngestJob.withDays(
                List.of(TODAY.minusDays(1), TODAY),
                List.of(TODAY.minusDays(3), TODAY.minusDays(1)));
        assertEquals(List.of(TODAY.minusDays(3), TODAY.minusDays(1), TODAY), merged);
    }
}
