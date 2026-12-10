package com.demo.lake.common.batch;

import java.util.Locale;

/**
 * 批作业的运行类型：日常调度 vs 历史回填。
 *
 * <p>这里只回答<b>归因</b>问题——这次运行算哪一天的数、是当天调度还是补历史。
 * 「同一逻辑日允许跑几次」不归它管，由作业自身的 {@link RunSemantics} 决定：
 * 只读/审计作业一天可以跑多次，业务写入作业同一逻辑日只有一条运行记录。</p>
 *
 * <p>{@link #idempotencyKey} 只为「不能重跑」的作业派生服务端幂等键；
 * 可重复执行的作业不派生（否则第二次会被自己的派生键当成重放），
 * 想重放就显式传 {@code Idempotency-Key}。</p>
 */
public enum RunKind {

    DAILY,
    BACKFILL;

    /** 从请求头/配置值解析，大小写不敏感；null 或空串默认 DAILY。 */
    public static RunKind from(String value) {
        if (value == null || value.isBlank()) {
            return DAILY;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "daily" -> DAILY;
            case "backfill" -> BACKFILL;
            default -> throw new IllegalArgumentException("未知运行类型: " + value + "，可选 daily / backfill");
        };
    }

    /** 推导幂等键：daily → lake-&lt;job&gt;-&lt;date&gt;；backfill → lake-backfill-&lt;job&gt;-&lt;date&gt;。 */
    public String idempotencyKey(
            String job,
            String logicalDate) {
        return switch (this) {
            case DAILY -> "lake-" + job + "-" + logicalDate;
            case BACKFILL -> "lake-backfill-" + job + "-" + logicalDate;
        };
    }
}
