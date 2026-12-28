package com.demo.lake.server.config;

import com.demo.lake.common.batch.LakeJobs;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 服务层自有配置（lake.*）。
 *
 * <p>注意与 {@link com.demo.lake.common.config.PlatformConfig} 的分工：平台配置（catalog / warehouse /
 * Trino 地址）仍然只有 platform-common 那一份来源，这里只放「服务怎么跑」的参数，避免两套配置打架。</p>
 *
 * <p>访问器由 Lombok 生成（JavaBean 风格，{@code getXxx}/{@code setXxx}）：Spring Boot 的
 * 宽松绑定依赖 setter，所以这两个注解是配置生效的必要条件，不能换成 {@code @Value} 或构造器绑定。</p>
 */
@ConfigurationProperties(prefix = "lake")
@Getter
@Setter
public class LakeProperties {

    /** 平台配置文件，相对路径按工作目录解析；不存在时退化为 classpath 默认值 + 环境变量 */
    private String confFile = "conf/platform.properties";

    // final：只允许改内层字段，不允许整体替换掉已绑定的对象
    private final Query query = new Query();
    private final Batch batch = new Batch();
    private final Security security = new Security();
    private final Audit audit = new Audit();
    private final Metrics metrics = new Metrics();
    private final Views views = new Views();
    private final Pipeline pipeline = new Pipeline();
    private final Export export = new Export();

    /** 启动自检：报表总预算与配额租约依赖 timeout-seconds >= 5，非法配置直接拒绝启动 */
    @PostConstruct
    public void validate() {
        if (query.getTimeoutSeconds() < 5) {
            throw new IllegalStateException(
                    "lake.query.timeout-seconds 不能小于 5（当前 " + query.getTimeoutSeconds() + "）");
        }
    }

    @Getter
    @Setter
    public static class Query {
        /** 单次返回行数上限，超出截断并标记 truncated */
        private int maxRows = 1000;
        /**
         * 单次结果最多保留多少字符（近似内存上界）。
         *
         * <p>行数上限管不住宽行：1000 行 × 1MB 的 JSON 也能把 JSON 响应或 SSE 的
         * BUFFER 撑到 GB 级。这里再按字符数设一道硬预算，同步与流式共用。</p>
         */
        private long maxResultChars = 16L * 1024 * 1024;
        /** 服务端兜底的查询超时（秒） */
        private int timeoutSeconds = 60;
        /** Hikari 连接池大小 */
        private int poolSize = 8;
        /** 内部轮询（运行历史/治理目录）专用 Trino 连接数：与用户查询池隔离，避免互相挤占 */
        private int internalPoolSize = 2;
        /** 报表元数据（M1/M2）专用 Trino 连接数，只给 ReportQueryExecutor 的元数据加载使用 */
        private int reportMetaPoolSize = 1;
        /** 报表商户/品类下拉专用 Trino 连接数，与元数据池、用户池、后台轮询池隔离 */
        private int reportOptionPoolSize = 3;
        /** 报表下拉轻量限流：每账号每秒令牌数与突发容量 */
        private int reportOptionRatePerSecond = 10;
        private int reportOptionBurst = 20;
        private int connectionTimeoutMs = 5000;
        /** 是否允许执行 DDL/DML —— 即席查询场景默认只读 */
        private boolean allowWrites = false;
        /**
         * 全局并发查询上限：应按 Trino coordinator 能同时跑的查询数配置，而不是按服务实例数放大。
         * 多开实例不会翻倍额度；配得超过下游容量只会把排队从服务挪到 Trino。
         */
        private int maxConcurrentQueries = 4;
        /** 单账号每分钟最多提交多少次查询（含 SSE 与表采样），滑动窗口 */
        private int maxQueriesPerMinute = 60;
        /** 并发名额最长等待时间，超时直接 429，不让请求一直挂在事件循环上 */
        private int acquireTimeoutMs = 3000;
        /** LISTEN/NOTIFY 不可用时的兜底轮询间隔（H2 / 连接断开期间），不是主唤醒机制 */
        private int quotaFallbackPollMs = 300;
    }

    @Getter
    @Setter
    public static class Batch {
        /** 关掉后拦截新提交/回填批次创建（403 BATCH_DISABLED）；列表/详情/取消等只读与运维接口不直接拦截 */
        private boolean enabled = true;
        /** {job} 会被替换成作业名；生产可换成 spark-submit --class ... 的完整命令 */
        private String commandTemplate = "bin/dev-batch.sh --job {job}";
        /**
         * 页面触发 ingest / all 时自动追加 {@code --ingest-source}；留空不追加。
         * 本地演示默认读契约夹具（先跑一次 fixture-source），生产改成真实落地区。
         * 命令模板里已经写了 {@code --ingest-source} 时不重复追加。
         */
        private String ingestSource = "";
        /** 子进程工作目录 */
        private String workDir = ".";
        /** 作业日志落盘目录 */
        private String logDir = "logs/batch";
        /** 单次作业超时（秒），超时后 destroy 子进程 */
        private int timeoutSeconds = 1800;
        /**
         * 允许触发的作业名白名单：命令是拼接出来的，必须卡死来源。
         * 默认值取 common 的作业名表，新增作业时不用回来再抄一遍。
         */
        private List<String> allowedJobs = LakeJobs.CHOICES;

        /** 全局同时在跑的作业数；超出的进入 QUEUED，由调度器按提交顺序放行 */
        private int maxConcurrentJobs = 2;
        /**
         * QUEUED 的深度上限（至少 1）：并发闸门只管并行数，不挡刷接口堆积。
         * 达到上限的提交直接 429，避免状态库被 QUEUED 记录塞满、同一作业排一长串互踩 warehouse。
         */
        private int maxQueuedJobs = 10;
        /** 调度器扫描 QUEUED 的间隔 */
        private int dispatchIntervalMs = 1000;
        /** 提交方式：local（本机子进程，默认）| kubernetes（K8s Job） */
        private String executor = "local";
        /** Kubernetes Job 提交参数（只在 executor=kubernetes 时用到） */
        private final Kubernetes kubernetes = new Kubernetes();
        /** 运行状态存储：复用 infra 的 Postgres，服务本身不再持有 RUNNING 状态 */
        private final State state = new State();

        /** 回填并发上限：回填占满后只放行日常，日常永远优先 */
        private int maxConcurrentBackfill = 2;
        /** 就绪信号有效期（分钟），过期视为 STALE */
        private int readinessTtlMinutes = 180;
        /** 需要就绪信号的 job 列表；默认不启用，避免本地控制台强依赖 Trino */
        private List<String> readinessJobs = List.of();
        /** job → 数据源名；未配置时退回 ingest-source 目录名，多上游时应显式指定 */
        private Map<String, String> readinessSources = new HashMap<>();
        /** 运行依赖：job -> 前置 job（逗号分隔），提交时检查前置是否 SUCCEEDED */
        private Map<String, String> dependencies = new HashMap<>();
        /**
         * 发布质量闸门：这些 job 提交前要求同逻辑日没有 ERROR 级质量失败（读 ops.dq_results）。
         * 默认卡发布作业 show；留空关闭（依赖门 quality: transform 仍生效）。
         */
        private List<String> qualityGateJobs = new ArrayList<>(List.of("show"));

        @Getter
        @Setter
        public static class Kubernetes {
            /** in-cluster 时用 <a href="https://kubernetes.default.svc">...</a>，本地调试可指到代理 */
            private String apiUrl = "https://kubernetes.default.svc";
            private String namespace = "default";
            private String image = "spark:4.1.4";
            private String serviceAccount = "default";
            /** 等待 Job 终态的最长时间（秒）；状态变化由 Watch API 推送，不再按间隔轮询 */
            private int timeoutSeconds = 1800;
        }

        @Getter
        @Setter
        public static class State {
            private String url = "jdbc:postgresql://localhost:5432/metastore";
            private String user = "hive";
            private String password = "hive";
            /**
             * 配额/调度/心跳/日志共用。P1 把配额与调度改成原子计数后，连接池不再挤在单行锁上：
             * 实测 64 线程下池 16 约 1650/s、p95 27ms，池 4 约 1280/s、p95 33ms，所以回到 16。
             * （P0 时期还是全局行锁时，池 4 反而优于 16；扩容结论随算法改变。）
             */
            private int poolSize = 16;
            /** 借不到连接时快速失败，别把 Netty/虚拟线程挂满 30 秒 */
            private int connectionTimeoutMs = 5_000;
            /** 心跳周期：更新本实例名下 RUNNING 记录的心跳时间 */
            private int heartbeatSeconds = 15;
            /** 超过这个时间没心跳的 RUNNING 记录视为实例失联，进入对账 */
            private int staleAfterSeconds = 120;
            /** 对账周期 */
            private int reconcileSeconds = 60;
            /** 状态库里日志行的保留天数 */
            private int logRetentionDays = 7;
            /** 服务侧终态（失联/停机/取消）等待湖表真实终态的窗口（分钟），过期后不再探测 */
            private int recoverableWindowMinutes = 360;
            /** 每轮对账最多探测多少条可恢复终态，避免积压时对 Trino 发大量查询 */
            private int recoverableBatch = 50;
            /** 每轮对账最多处理多少条失联 RUNNING，避免大批失联时对账时长无界 */
            private int staleBatch = 50;
            /** 连续多少个对账周期仍失联才落终态，避免 Trino 抖动误杀 */
            private int staleCycles = 3;
        }
    }

    /**
     * 合规用的查询原文保险箱：默认关闭。开启后原文经脱敏 + AES-GCM 加密单独存，
     * 普通审计日志里仍然只有指纹；没有密钥时启动失败（fail closed）。
     */
    @Getter
    @Setter
    public static class Audit {
        private boolean sqlCaptureEnabled = false;
        /** 写入前脱敏：字符串字面量掩码，日期/数字保留 */
        private boolean redact = true;
        /** 旧键：query_text 的保留天数，等价于 {@link #queryTextRetentionDays}（迁移期兼容别名） */
        private int retentionDays = 30;
        /**
         * 审计事件存储：{@code db}=写 lake_audit.events 为主、本机日志兜底（默认）；
         * {@code file}=只写本机日志与内存缓冲（回滚开关，G04_DESIGN §3.8.7）。
         */
        private String store = "db";
        /** 查询原文保险箱的保留天数；0 = 未设置，回退到旧键 lake.audit.retention-days */
        private int queryTextRetentionDays = 0;
        /** 写队列容量；满了丢弃普通事件并计数（高价值事件走同步写） */
        private int queueCapacity = 10_000;
        /** 单批 insert 条数；seq / hash 仍按单条计算 */
        private int batchSize = 50;
        /** 队列轮询最长等待（毫秒）：没凑满一批也会在这个时间内落库 */
        private int flushMs = 200;
        /** 高价值事件在请求线程里等待写入的超时（毫秒） */
        private int writeTimeoutMs = 200;
        /** 单页查询时间跨度上限（天）；超出返回 AUDIT_RANGE_TOO_WIDE */
        private int pageMaxDays = 90;
        /**
         * 启动时是否允许建表 / 建索引。生产应用账号 lake_audit_app 没有 CREATE 权限，
         * 必须由迁移账号建好表并把这项设为 false（只做 SELECT 探测）。
         */
        private boolean autoDdl = true;
        /**
         * 审计专用连接（角色 lake_audit_app，仅 INSERT / SELECT events）；
         * 留空时回退到 lake.batch.state（本地 demo 单账号）。
         */
        private Db db = new Db();

        /** db = 写 lake_audit.events（默认）；file = 只写本机日志与内存缓冲（回滚开关） */
        public boolean isEventStoreDb() {
            return store == null || !"file".equalsIgnoreCase(store.trim());
        }

        /** query_text 的生效保留天数：新键优先，旧键 retention-days 作迁移期别名 */
        public int effectiveQueryTextRetentionDays() {
            return queryTextRetentionDays > 0 ? queryTextRetentionDays : Math.max(1, retentionDays);
        }

        @Getter
        @Setter
        public static class Db {
            private String url = "";
            private String user = "";
            private String password = "";
            private int poolSize = 4;
            private int connectionTimeoutMs = 5_000;
        }
        /** 当前 AES-256 密钥（base64，32 字节），从环境变量注入，不进配置文件 */
        private String key = null;
        /** 当前密钥的编号，写进每条原文的 key_id 列 */
        private String keyId = "v1";
        /**
         * 历史密钥环：{@code LAKE_AUDIT_KEYS_V1 / V2 ...} 或 yml 里的 lake.audit.keys.v1。
         * 轮换时把旧密钥留在这里，老原文才读得出来；留空则只用上面的单密钥（兼容旧配置）。
         */
        private Map<String, String> keys = new HashMap<>();
    }

    /** 从 Iceberg 元数据表采集的表级指标（文件数 / 平均文件大小 / 快照数） */
    @Getter
    @Setter
    public static class Metrics {
        private final Iceberg iceberg = new Iceberg();
        private final Governance governance = new Governance();

        /**
         * 新鲜度 / 数据质量告警指标：从 Iceberg 快照时间与 ops.dq_results 定时算 gauge，
         * 交给 Prometheus 规则判定 SLA 超时与质量失败。
         */
        @Getter
        @Setter
        public static class Governance {
            private boolean enabled = true;
            private int intervalSeconds = 60;
        }

        @Getter
        @Setter
        public static class Iceberg {
            private boolean enabled = true;
            private int intervalSeconds = 60;
            /** 要采集的表名；默认三层业务表，可用 lake.metrics.iceberg.tables 覆盖 */
            private List<String> tables = List.of(
                    com.demo.lake.common.catalog.LakeTables.BRONZE_ORDERS,
                    com.demo.lake.common.catalog.LakeTables.SILVER_ORDERS,
                    com.demo.lake.common.catalog.LakeTables.GOLD_DAILY_REVENUE);
        }
    }

    /** 脱敏视图 DDL：Trino / 基础表晚就绪时后台补建的退避参数 */
    @Getter
    @Setter
    public static class Views {
        /** 首次重试延迟（毫秒） */
        private int retryInitialDelayMs = 5_000;
        /** 退避上限（毫秒）；达到后按固定间隔继续试，直到视图建成功或服务停机 */
        private int retryMaxDelayMs = 60_000;
    }

    /** 管道日历看板专属参数 */
    @Getter
    @Setter
    public static class Pipeline {
        /**
         * 看板结果缓存秒数：必须 > 前端轮询间隔（默认 120 vs 60s），
         * 否则每个轮询周期都会穿透到 Trino。
         */
        private int cacheSeconds = 120;
        /** 业务日 D 的落地目录应在 D+1 的这个 UTC 小时之前就绪；-1 = 不判到期。 */
        private int arrivalDeadlineHour = 6;
        /** lateMissing 在 D + 这个天数当天及之前仍为灰，下一天起才判 PARTIAL；0 = D 当天灰、D+1 起判。 */
        private int reconcileGraceDays = 2;
        /** 是否开启 SLA / 缺数 / 作业失败告警的事件化（后台评估 + 历史留存 + 通知） */
        private boolean alertEnabled = true;
        /** 告警评估周期（秒）；<=0 按 300 秒兜底，正数下限 30 秒，避免把 Trino 打爆 */
        private int alertEvaluationSeconds = 300;
        /** 每次评估回看的业务日天数（含今天） */
        private int alertWindowDays = 14;
        /** 告警通知 Webhook 地址；留空时只写日志与告警历史，不发起外部通知 */
        private String alertWebhookUrl = "";
        /** 告警 webhook 超时（毫秒） */
        private int alertWebhookTimeoutMs = 3000;
        /** 告警责任人路由：告警类型 -> 责任人；缺省键 default 兜底，仍缺省为 data-ops */
        private Map<String, String> alertOwners = new HashMap<>();
    }

    /**
     * 数据导出合规边界（PRD Q7）：二次审批 + 导出文件水印。
     *
     * <p>审批单绑定申请人、导出类型和请求指纹，只有独立角色 {@code EXPORT_APPROVER} 能批准；
     * 下载时按审批单一次性消费并在 Excel 中写入操作者溯源水印。默认全部开启，
     * 只有本地演示/兼容旧调用方时才把 {@code approval-required} 设成 false。</p>
     */
    @Getter
    @Setter
    public static class Export {
        /** 导出是否必须携带已批准的审批单；false 仅用于本地兼容，合规默认必须开 */
        private boolean approvalRequired = true;
        /** 审批单批准后的有效期（秒），超时未用自动失效 */
        private int approvalTtlSeconds = 1800;
        /** 是否允许审批人批准自己提交的申请（默认禁止，职责分离） */
        private boolean selfApprovalAllowed = false;
        /** 是否在导出的 Excel 中写入页眉/溯源水印 */
        private boolean watermarkEnabled = true;
        /** 水印上的机密提示文案 */
        private String watermarkNotice = "内部数据 · 仅限授权用途，禁止外传";
    }

    /**
     * demo 级鉴权：静态账号 + HTTP Basic，无会话、无外部依赖。
     *
     * <p>生产环境请关掉这里的 enabled，改由前面的网关/IdP 做认证和授权；
     * 明文口令只适合本机演示（noop 前缀表示没有哈希）。</p>
     */
    @Getter
    @Setter
    public static class Security {

        /** 默认接口角色允许列表（G04_DESIGN §3.1.2）：网关下发其它值一律丢弃并记审计 */
        public static final List<String> DEFAULT_ROLES = List.of(
                "QUERY", "ANALYST", "AUDITOR", "BATCH", "OPS", "EXPORT_APPROVER");

        private boolean enabled = true;
        private String realm = "lakehouse";
        /**
         * local=静态账号（demo 默认）；external=信任前置网关注入的身份头。
         * external 模式下必须配 shared-secret，否则所有请求都被拒绝（fail closed）。
         */
        private String mode = "local";
        /** external 模式下网关与服务的共享密钥，从 LAKE_SECURITY_SHARED_SECRET 注入，不进配置文件 */
        private String sharedSecret = null;
        /**
         * 滑动窗口内最多允许多少次认证失败（account+IP 与 IP 任一超限即 429）；设为 0 关闭限速。
         * local 模式的过滤器、登录页、登录态回显共用这一份计数；
         * external 模式下错误共享密钥 / 用户头异常也走同一份计数（G04_DESIGN §3.1.5）。
         */
        private int maxAuthFailuresPerWindow = 5;
        /** 认证失败计数窗口（秒） */
        private int authFailureWindowSeconds = 60;
        /**
         * 可信代理（CIDR 列表，默认空 = 不信任任何代理，也不解析转发头）。
         * 只有直连方命中这里的请求才会采用 Forwarded / X-Forwarded-For 里的客户端地址。
         */
        private List<String> trustedProxies = List.of();
        /**
         * 接口角色允许列表（G04.1）：网关下发的 X-Forwarded-Roles 只保留这里面的值，
         * 其它（包括 typos / 自封角色）一律丢弃并记 auth.denied{reason=unknown-role}。
         */
        private List<String> rolesAllowed = DEFAULT_ROLES;
        /**
         * viewer 只读；analyst 额外可看 merchant_id 明文；operator 能触发批作业；
         * auditor 看明文与保险箱；admin 是运维账号，额外持有 OPS 才能写 actuator。
         */
        private List<Account> accounts = List.of(
                new Account("viewer", "{noop}viewer", List.of("QUERY")),
                new Account("analyst", "{noop}analyst", List.of("QUERY", "ANALYST")),
                new Account("operator", "{noop}operator", List.of("QUERY", "BATCH")),
                new Account("auditor", "{noop}auditor", List.of("AUDITOR")),
                new Account("admin", "{noop}admin", List.of("BATCH", "OPS")));

        @Getter
        @Setter
        public static class Account {
            private String username;
            private String password;
            private List<String> roles = List.of();

            public Account() {
            }

            public Account(
                    String username,
                    String password,
                    List<String> roles) {
                this.username = username;
                this.password = password;
                this.roles = roles;
            }
        }
    }
}
