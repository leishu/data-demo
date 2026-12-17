package com.demo.lake.common.batch;

import lombok.experimental.UtilityClass;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 批作业名称的唯一来源。
 *
 * <p>作业名是一条跨模块契约：BatchApp 拿它做注册键、{@code --job} 拿它做取值、
 * lake-service 拿它做可触发白名单。名字散落在各模块时，改一次就要全仓搜索，漏一处
 * 就是页面点下去报「未知 job」，所以统一收敛到这里。</p>
 *
 * <p>这里只有名字，没有实现：common 不依赖 Spark。新增作业时先在本类加常量并串进
 * {@link #NAMES}，再去 spark-batch 注册实现、按需调整服务端白名单。</p>
 */
@UtilityClass
public final class LakeJobs {

    public static final String INIT = "init";
    public static final String INGEST = "ingest";
    /** 显式契约夹具生成器：只在 CLI 可用，不进 NAMES/CHOICES，服务层不能触发 */
    public static final String FIXTURE_SOURCE = "fixture-source";
    public static final String TRANSFORM = "transform";
    public static final String EVOLVE = "evolve";
    public static final String MAINTAIN = "maintain";
    public static final String SHOW = "show";
    public static final String VERIFY_SQL = "verify-sql";
    /** 恢复后只读校验：对比备份 manifest 与 live 表，不一致退出码 4（G03） */
    public static final String RESTORE_VERIFY = "restore-verify";
    public static final String QUALITY = "quality";
    public static final String RETENTION = "retention";
    /** 数据就绪信号：只读检查落地区，不写业务数据 */
    public static final String READINESS = "readiness";
    /** 落地库存扫描：扫落地区窗口内每天写 INVENTORY 行，不读文件内容（观测链路，不进 --job all） */
    public static final String READINESS_SCAN = "readiness-scan";
    /**
     * 审计事件保留期清理：唯一合法的删审计事件路径（G04_DESIGN §3.7.5）。
     *
     * <p>用独立维护账号 {@code lake_audit_maintenance} 直连审计库，不读不写任何 Iceberg 表；
     * 默认 dry-run，{@code --execute} 必带 {@code --approval}。不进 --job all。</p>
     */
    public static final String AUDIT_RETENTION = "audit-retention";

    /** 跑完整条链路的快捷方式：不是作业实现，但同样是 --job 的合法取值 */
    public static final String ALL = "all";

    /** 已注册的作业名，顺序即 --help 与页面里的展示顺序 */
    public static final List<String> NAMES = List.of(
            INIT, INGEST, TRANSFORM, EVOLVE, MAINTAIN, SHOW, VERIFY_SQL, RESTORE_VERIFY,
            QUALITY, RETENTION, READINESS, READINESS_SCAN, AUDIT_RETENTION);

    /** 允许作为 --job 取值的全部名字（{@link #NAMES} + {@link #ALL}），服务端白名单的默认值 */
    public static final List<String> CHOICES = choices();

    /** 管道租约的键：这些作业读写同一批 orders 表，必须串行 */
    public static final String ORDERS_PIPELINE = "orders";
    /**
     * 会读写 orders 这批业务表的作业才抢管道租约；只碰 ops 的巡检作业
     * （readiness / readiness-scan / show）不在此列。
     *
     * <p>quality 只写 {@code ops.dq_results}，但它<b>读</b> silver/gold，必须和 transform 互斥：
     * 与半写入的 silver 并发检查出来的 PASS 比不检查更危险。</p>
     */
    private static final Set<String> ORDERS_PIPELINE_JOBS = Set.of(
            INIT, INGEST, TRANSFORM, QUALITY, MAINTAIN, EVOLVE, RETENTION, ALL);

    /**
     * 作业所属的租约键；只读巡检、就绪检查等不写业务表的作业返回 null，不参与互斥。
     * 将来有第二条管道时在这里加映射，不要按作业名加锁（挡不住跨作业的读写交错）。
     */
    public static String lockKeyOf(
            String job) {
        if (job == null) {
            return null;
        }
        return ORDERS_PIPELINE_JOBS.contains(job.toLowerCase(Locale.ROOT)) ? ORDERS_PIPELINE : null;
    }

    /**
     * 作业的展示元数据，顺序与 {@link #CHOICES} 一致。
     *
     * <p>页面上的标题/描述/是否只能跑命令行都在这里，改作业名时文案跟着走，
     * 不会出现前端按旧名字查不到、把卡片默默丢掉的情况。</p>
     *
     * <p>{@link RunSemantics} 一并声明：它决定「同一逻辑日允许几条运行记录」，
     * 不是页面文案而是提交契约，所以必须和作业名挨着放。</p>
     */
    public static final List<JobMeta> METAS = List.of(
            JobMeta.pipeline(INIT, "建库建表",
                    "建业务库、三层 Iceberg 表（bronze/silver/gold）与 ops.batch_runs；"
                            + "全部 IF NOT EXISTS，幂等可重跑，不改已有表结构",
                    RunSemantics.DDL_IDEMPOTENT),
            JobMeta.pipeline(INGEST, "数据入湖",
                    "只读外部落地目录（--ingest-source，dt=YYYY-MM-DD/ 分区）写入 bronze；"
                            + "不再造数，目录缺失或 schema 与契约不兼容即失败",
                    RunSemantics.WRITE_BUSINESS),
            JobMeta.pipeline(TRANSFORM, "加工汇总",
                    "bronze 近 N 天按 order_id 取最新事件 MERGE 进 silver（只更新变化的行），"
                            + "再 INSERT OVERWRITE 重算 gold 的 GMV / 退款 / 净收入",
                    RunSemantics.WRITE_BUSINESS),
            JobMeta.other(EVOLVE, "Schema 演进",
                    "给 silver 增加 channel 列（APP/MINI_APP/WEB）并 UPDATE 回填；"
                            + "ADD COLUMNS 只改元数据，列已存在时自动跳过",
                    RunSemantics.WRITE_BUSINESS),
            JobMeta.pipeline(MAINTAIN, "表维护",
                    "默认只做安全压缩（--compact：合并小文件、重写 manifest）；"
                            + "--cleanup 才清过期快照/孤儿文件，且必须带 --approval 并过新鲜备份门",
                    RunSemantics.WRITE_BUSINESS),
            JobMeta.pipeline(SHOW, "数据概览",
                    "只读巡检：三层行数、gold 最近快照、bronze 提交历史与分区布局，"
                            + "外加 silver/gold 数据抽样",
                    RunSemantics.READ_ONLY),
            JobMeta.other(VERIFY_SQL, "SQL 校验",
                    "用 Spark 执行 --sql-file 指定的 ad-hoc 脚本（默认 01_daily_revenue.sql）；"
                            + "跳过 @trino-only 语句，其余做最小方言适配，有失败即作业失败",
                    RunSemantics.READ_ONLY).withCliOnly(),
            JobMeta.other(RESTORE_VERIFY, "恢复校验",
                    "只读读取 --manifest 指定的备份 manifest，先验同批次（metadata_id/batch == backup_id），"
                            + "再逐表对比 snapshot_id / 行数 / 分区数 / schema_hash 与 metrics 口径（min: gmv）；"
                            + "不一致抛 BlockingJobException（退出码 4），不写任何表",
                    RunSemantics.READ_ONLY).withCliOnly(),
            JobMeta.other(QUALITY, "数据质量",
                    "跑 12 项检查（唯一性/非空/金额范围/退款率/净收入一致性/行数波动/bronze 重复率，"
                            + "加跨层对账/域完整性/分布异常），结果写 ops.dq_results；"
                            + "ERROR 项失败即作业失败（--inject-faults 可注入重复单与负金额，"
                            + "--inject-missing-rows <n> 注入缺失行验对账阻断）",
                    RunSemantics.AUDIT_WRITE),
            JobMeta.other(RETENTION, "保留治理",
                    "按 GovernanceCatalog 的保留期列出/删除业务表的旧分区，默认 dry-run 只列不删；"
                            + "--execute 才真删，必须带 --approval 并过新鲜备份门，"
                            + "前后写 ops.retention_audit 审计事件，不改表结构",
                    RunSemantics.WRITE_BUSINESS),
            JobMeta.other(READINESS, "数据就绪",
                    "只读检查落地区分区/文件数/schema 是否就绪，结果写 ops.data_readiness；"
                            + "调度器通过 /api/batch/readiness/{job} 查询，不就绪时阻塞下游；"
                            + "与 readiness-scan（库存扫描）共用同一张表、check_kind 分开",
                    RunSemantics.AUDIT_WRITE),
            JobMeta.other(READINESS_SCAN, "库存扫描",
                    "扫落地区窗口内每天的 dt= 目录（--days，默认 92），每个目录一条 "
                            + "check_kind='INVENTORY' 的库存行（文件数/字节/到达时刻），"
                            + "目录不存在也写行；页面的 LANDING 矩阵靠它物化，不加进 --job all",
                    RunSemantics.AUDIT_WRITE),
            JobMeta.other(AUDIT_RETENTION, "审计清理",
                    "按保留期（--retention-days / platform.audit.event-retention-days）清理 "
                            + "lake_audit.events 里的旧事件，默认 dry-run 只统计；--execute 才真删，"
                            + "必须带 --approval；每批先写 audit.purged 证据事件（记录被删区间的 seq/hash）再删，"
                            + "legal_hold 行永不删；用维护账号 platform.audit-db.*，不动业务表",
                    RunSemantics.WRITE_BUSINESS).withCliOnly(),
            JobMeta.other(ALL, "全链路",
                    "按 init → ingest → transform → quality → maintain → show 顺序跑完整链路"
                            + "（加 --evolve 会插入 evolve），全程复用同一个 SparkSession",
                    RunSemantics.WRITE_BUSINESS).withFeatured());

    /**
     * 白名单 → 页面要渲染的卡片。
     *
     * <p>按 {@link #METAS} 的顺序返回，与配置里写的顺序无关：页面顺序是产品决定，
     * 不该因为有人把 yml 里的 allowed-jobs 调了个位置就变。白名单里不认识的作业名直接忽略。</p>
     */
    public static List<JobMeta> visible(List<String> allowed) {
        if (allowed == null || allowed.isEmpty()) {
            return List.of();
        }
        List<JobMeta> out = new ArrayList<>(allowed.size());
        for (JobMeta meta : METAS) {
            if (allowed.contains(meta.name())) {
                out.add(meta);
            }
        }
        return out;
    }

    /**
     * 作业的运行语义；未登记的作业名按最严的 {@link RunSemantics#WRITE_BUSINESS} 处理。
     *
     * <p>兜底成「业务写入」而不是「随便跑」：白名单是从配置读的，配错一个名字就放开
     * 「同一逻辑日跑多次」的风险，比少给一次重跑机会严重得多。</p>
     */
    public static RunSemantics semanticsOf(String job) {
        if (job != null) {
            for (JobMeta meta : METAS) {
                if (meta.name().equals(job)) {
                    return meta.semantics();
                }
            }
        }
        return RunSemantics.WRITE_BUSINESS;
    }

    private static List<String> choices() {
        List<String> names = new ArrayList<>(NAMES);
        names.add(ALL);
        return Collections.unmodifiableList(names);
    }
}
