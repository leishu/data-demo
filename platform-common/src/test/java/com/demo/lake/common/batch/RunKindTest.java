package com.demo.lake.common.batch;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 幂等键与失败分级的契约守卫。
 *
 * <p>这两条格式是跨模块约定：{@code bin/scheduled-batch.sh} 和 Airflow DAG 各自硬编码推导同一个键，
 * 谁单方面改了格式，同一次逻辑运行就会变成两条记录（回填叠数、日常重跑）。改这里必须同步改脚本。</p>
 */
class RunKindTest {

    @Test
    void 幂等键格式与调度脚本保持一致() {
        assertEquals("lake-ingest-2026-12-08", RunKind.DAILY.idempotencyKey("ingest", "2026-12-08"));
        assertEquals("lake-backfill-ingest-2026-12-08",
                RunKind.BACKFILL.idempotencyKey("ingest", "2026-12-08"));
    }

    @Test
    void 缺省运行类型是日常() {
        assertEquals(RunKind.DAILY, RunKind.from(null));
        assertEquals(RunKind.DAILY, RunKind.from(""));
        assertEquals(RunKind.DAILY, RunKind.from("  "));
        assertEquals(RunKind.DAILY, RunKind.from("DAILY"));
        assertEquals(RunKind.BACKFILL, RunKind.from("Backfill"));
        assertEquals(RunKind.BACKFILL, RunKind.from(" backfill "));
    }

    @Test
    void 未知运行类型直接拒绝() {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> RunKind.from("adhoc"));
        assertTrue(failure.getMessage().contains("daily / backfill"), failure.getMessage());
    }

    @Test
    void 退出码映射到失败分级() {
        // 0 与 null 是成功：没有失败分级，不能落成 MANUAL 把成功的运行标成需人工
        assertNull(FailureClass.fromExitCode(null));
        assertNull(FailureClass.fromExitCode(0));
        assertEquals(FailureClass.RETRYABLE, FailureClass.fromExitCode(3));
        assertEquals(FailureClass.BLOCKING, FailureClass.fromExitCode(4));
        assertEquals(FailureClass.MANUAL, FailureClass.fromExitCode(1));
        assertEquals(FailureClass.MANUAL, FailureClass.fromExitCode(2));
        // 进程被信号杀掉（OOM / SIGKILL）不是瞬时故障，重试无用
        assertEquals(FailureClass.MANUAL, FailureClass.fromExitCode(137));
    }
}
