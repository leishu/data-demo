package com.demo.lake.common.batch;

import java.util.Locale;

/**
 * 批作业的运行类型：日常增量 vs 历史回填。
 *
 * <p>同一逻辑日的 daily 与 backfill 可以并行且互不覆盖；
 * 服务侧按 {@code (job, logical_date, run_kind)} 做唯一约束与幂等键推导。</p>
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
