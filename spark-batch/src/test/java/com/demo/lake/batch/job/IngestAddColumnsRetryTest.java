package com.demo.lake.batch.job;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 并发加列重试：多实例同时首次遇到同一新列时，后提交的 ADD COLUMNS 会失败；
 * 只要先提交的实例已经把列补齐，本次入湖就应继续，不能整个作业失败。
 */
class IngestAddColumnsRetryTest {

    @Test
    void 另一实例已补齐列时ADDCOLUMNS失败后继续() {
        AtomicInteger alterCalls = new AtomicInteger();
        AtomicInteger schemaReads = new AtomicInteger();
        List<String> latestDefinitions = new ArrayList<>(List.of("`channel` STRING", "`coupon` STRING"));

        IngestJob.retryAddColumns(
                List.of("`channel` STRING", "`coupon` STRING"),
                definitions -> {
                    alterCalls.incrementAndGet();
                    latestDefinitions.clear(); // 模拟另一个实例先提交：列已全部存在
                    throw new RuntimeException("Cannot add column, already exists");
                },
                () -> {
                    schemaReads.incrementAndGet();
                    return List.copyOf(latestDefinitions);
                });

        assertEquals(1, alterCalls.get());
        assertEquals(1, schemaReads.get());
    }

    @Test
    void 重读schema后仍缺列时抛出异常() {
        AtomicInteger alterCalls = new AtomicInteger();
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> IngestJob.retryAddColumns(
                        List.of("`channel` STRING"),
                        definitions -> {
                            alterCalls.incrementAndGet();
                            throw new RuntimeException("commit conflict");
                        },
                        () -> List.of("`channel` STRING")));

        assertEquals(2, alterCalls.get(), "应按重试次数上限尝试");
        assertTrue(error.getMessage().contains("ADD COLUMNS 重试后仍失败"), error.getMessage());
    }

    @Test
    void 首次ADDCOLUMNS成功时只执行一次() {
        AtomicInteger alterCalls = new AtomicInteger();

        IngestJob.retryAddColumns(
                List.of("`channel` STRING"),
                definitions -> alterCalls.incrementAndGet(),
                () -> {
                    throw new AssertionError("成功路径不应重读 schema");
                });

        assertEquals(1, alterCalls.get());
    }

    @Test
    void 没有缺失列时不执行ALTER() {
        AtomicInteger alterCalls = new AtomicInteger();

        IngestJob.retryAddColumns(
                List.of(),
                definitions -> alterCalls.incrementAndGet(),
                () -> {
                    throw new AssertionError("没有缺失列时不应重读 schema");
                });

        assertEquals(0, alterCalls.get());
    }
}
