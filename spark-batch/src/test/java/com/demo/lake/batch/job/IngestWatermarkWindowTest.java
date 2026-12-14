package com.demo.lake.batch.job;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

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
}
