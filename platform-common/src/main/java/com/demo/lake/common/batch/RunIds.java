package com.demo.lake.common.batch;

import com.demo.lake.common.cli.Args;
import com.demo.lake.common.config.PlatformConfig;
import lombok.experimental.UtilityClass;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * 批作业运行 ID 的唯一解析入口。
 *
 * <p>优先级：{@code --run-id} &gt; 环境变量 {@code BATCH_RUN_ID} &gt; 本进程生成。
 * 被 lake-service 拉起时用服务端注入的 ID，{@code ops.batch_runs} 与 bronze 数据行里的
 * run_id 才会指向同一个批次。</p>
 *
 * <p>自编时形如 {@code run-2026-11-19-13-45-9a1aad3f9c2b}（时间部分按 {@code uuuu-MM-dd-HH-mm} 格式化）：
 * 分钟级时间戳只是给人看的，唯一性靠后面 12 位十六进制随机后缀（48 位熵，同一分钟内多次运行也不会撞）。
 * 服务端与 spark-batch 共用 {@link #generate()}，保证两边生成的 ID 格式一致。
 * {@code ops.batch_runs.started_ms} 才是权威时刻，ID 上的时间不参与任何判断。</p>
 *
 * <p><b>时间部分用展示时区</b>（{@link PlatformConfig#DEFAULT_DISPLAY_ZONE}，默认北京），不用
 * {@code ZoneId.systemDefault()}：作业跑在 UTC 的容器里是常态，跟页面渲染的北京时刻差 8 小时，
 * 值班对单子时人会以为批次跑错了时段。口径见 {@code docs/TIME_SEMANTICS.md}。</p>
 */
@UtilityClass
public final class RunIds {

    /** 服务端拉起作业时注入的环境变量名 */
    public static final String ENV = "BATCH_RUN_ID";

    /** 命令行参数名；BatchApp 解析后会回填到 Args，作业侧直接读同一个键 */
    public static final String ARG = "run-id";

    /**
     * 回填生成的 run_id 长度上限，与状态库各 run_id 列（batch_runs / idempotency /
     * batch_log_lines / backfill_batch_runs / batch_pipeline_locks.owner_run_id）统一为 VARCHAR(80)。
     * 仅约束 {@link #resolveBackfill} 派生的 ID；{@code --run-id} 自由传入时由下游按各自列宽截断
     * （见 AuditRetentionJob.MAX_RUN_ID_LENGTH）。
     */
    public static final int MAX_RUN_ID_LENGTH = 80;

    /** run id 的时间部分精确到分钟；用展示时区，让 ID 上的时间与页面显示的开始时间同源 */
    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("uuuu-MM-dd-HH-mm").withZone(PlatformConfig.DEFAULT_DISPLAY_ZONE);

    /** 随机后缀取 UUID 的前 12 位十六进制（48 位熵）；太短会让同一分钟内的批量生成撞 ID */
    private static final int SUFFIX_HEX_LENGTH = 12;

    public static String resolve(Args args) {
        String given = args.get(ARG);
        if (given != null && !given.isBlank()) {
            return given.trim();
        }
        String fromEnv = env(ENV);
        if (fromEnv != null) {
            return fromEnv;
        }
        return generate();
    }

    /**
     * 回填 run_id：用 --backfill-key 编成 backfill-&lt;key&gt;，同一把 key 重跑得到同一个 ID，
     * 作业侧据此先删旧行再写新行；不接受 --run-id，避免和日常增量混用命名空间。
     */
    public static String resolveBackfill(Args args) {
        if (args.has(ARG)) {
            throw new IllegalArgumentException("回填不能同时指定 --run-id，请用 --backfill-key 作为幂等键");
        }
        // 被 lake-service 拉起时以服务端 ID 为准：归档、状态库、日志必须指向同一次运行。
        // CLI 直跑没有该环境变量，仍按 --backfill-key 编出确定性 ID。
        String fromEnv = env(ENV);
        if (fromEnv != null) {
            args.put(ARG, fromEnv);
            return fromEnv;
        }
        int maxKeyLength = MAX_RUN_ID_LENGTH - "backfill-".length();
        String backfillKey = args.get("backfill-key");
        if (backfillKey == null
                || !backfillKey.matches("[A-Za-z0-9][A-Za-z0-9_-]{0," + (maxKeyLength - 1) + "}")) {
            throw new IllegalArgumentException(
                    "--backfill-key 只允许字母/数字/下划线/连字符，长度 1-" + maxKeyLength + "（保证 run_id 不超过 "
                            + MAX_RUN_ID_LENGTH + " 字符）");
        }
        String runId = "backfill-" + backfillKey;
        args.put(ARG, runId);
        return runId;
    }

    /** 按 {@code run-uuuu-MM-dd-HH-mm-xxxxxxxxxxxx} 生成一个新 ID：本地时区的分钟级时间戳 + 12 位随机后缀 */
    public static String generate() {
        return "run-" + TIME.format(Instant.now()) + "-"
                + UUID.randomUUID().toString().replace("-", "").substring(0, SUFFIX_HEX_LENGTH);
    }

    private static String env(String key) {
        String rawValue = System.getenv(key);
        return rawValue == null || rawValue.isBlank() ? null : rawValue.trim();
    }
}
