# ARCHITECTURE — 数据流与设计决策

面向 AI 编程助手的架构说明。README 是操作手册（怎么做），这篇是关键设计的“为什么”和模块边界。

## 1. 总体数据流

```
上游落地文件 (Parquet, 按 dt=YYYY-MM-DD 分目录)
        │   Spark: ingest（只读外部落地 → 入湖 ODS；不造数、不创建落地区）
        ▼
ODS  bronze_orders      (append, 按 event_time 分区)
        │   Spark: transform — MERGE bronze→silver（去重 + upsert，只更新变化的行）
        ▼
DWD  silver_orders      (一行一个订单)
        │   Spark: transform — INSERT OVERWRITE silver→gold（按 天×商户×品类 聚合）
        ▼
ADS  gold_daily_revenue
```

Iceberg 是存储/表格式层（format-version=2）；catalog：本地为 hadoop，集群为 hive(HMS)；storage：本地/MinIO(s3a)。三条命令即可本地跑通。

各接入点：

- 批作业入口：`bin/dev-batch.sh --job all` → `spark-batch/BatchApp` → 各 `job/*Job`（`InitJob` / `IngestJob` / `TransformJob` / `EvolveJob` / `QualityJob` / `MaintainJob` / `ShowJob` / `VerifySqlJob` / `RetentionJob`；另有 CLI 专用 `FixtureSourceJob` 生成显式契约夹具，不进 `all` 与服务白名单）；`all` 的顺序是 init → ingest → transform → quality → maintain → show（加 `--evolve` 在 transform 后插入 evolve），`verify-sql` 与 `retention` 只在显式 `--job` 时跑。`ShowJob` 的巡检输出同时给出三张业务表和四张 `ops` 元数据表（`batch_runs` / `dq_results` / `lineage_runs` / `retention_audit`）的行数，运维表没配保留策略，清不清靠这个数判断；`ops.layer_progress`（旧首次完成记账，已由 V13 迁移）与 `ops.layer_writes`（append-only 写入账本，一次 `(业务日, 层, 运行)` 实际写入一行）不进巡检——量级是「业务日 × 层 × 运行次数」，看一眼没意义，而且它们与业务表同寿命。
- 即席查询：`lake-adhoc`（官方 trino-jdbc 薄封装 + `${var}` 预处理 + 表格输出），`bin/trino-query.sh`。
- 服务路径：`lake-service`（REST / SSE + 语义层 + 配额 + 审计）。
- 数据到达与处理监控：`lake-service` 的 `PipelineCalendarService` 派生日期 × 层矩阵；
  `POST /api/pipeline/calendar` + `GET /api/pipeline/days/{date}`（P0-3），控制台 `#/pipeline` 只读消费（P0-4），不落第四份进度表；
  `view=MATRIX|CALENDAR` 是同一份 `days[]` 的两种排版（P2），省略时由 `PipelineView.defaultFor` 按角色取默认（运维类矩阵、只读类月历），视图同时决定缺省窗口；月历网格 `calendar.weeks` 是纯重排，不额外查库；
  上游库存由 `spark-batch` 的 `readiness-scan` 物化进 `ops.data_readiness`（`check_kind='INVENTORY'`）；
  「这天几点跑完、哪次运行写的」由 `transform` 在每层写完后记进 `ops.layer_writes`（按 `(logical_date, layer, run_id)` 幂等追加，首次完成单独标 `first_done`，`LayerWriteRecordWriter`），
  接口以 `completion.basis` 区分「首次完成」与「最近写入」，没有记账的历史日如实退回后者。

## 2. 时间模型（权威口径）

> 完整口径（六条硬规则、边界类型白名单、反例、机器门禁）见 [TIME_SEMANTICS.md](TIME_SEMANTICS.md)。
> 本节只讲数据侧（湖表）怎么存，展示侧怎么画不看这里。

- 会话时区钉死为 UTC：`spark.sql.session.timeZone=UTC`（PlatformConfig 的 sparkConf 生成）。
- **运行/元数据时间的权威表示是 epoch 毫秒**（`bigint`），编进 schema，不靠会话时区解释：`ops.batch_runs` 的 `started_ms/finished_ms`、`ops.dq_results.checked_ms`、`ops.lineage_runs.recorded_ms`、`ops.layer_progress.first_done_ms`、`ops.layer_writes.written_ms / recorded_ms` 都是绝对时刻，由 JVM 侧（`Instant.toEpochMilli()` / `System.currentTimeMillis()`）写入（`unix_millis` 只出现在 V1b 迁移里，用来把旧的 `started_at/finished_at` 墙钟回填成 epoch）。
- 业务表的 `event_time` 仍是 `TIMESTAMP`，靠上一条的 UTC 会话时区保证解释唯一。
- ODS/DWD 用 `days(event_time)` **隐藏分区**（不入湖日期）：迟到数据自动落到正确的历史分区；落地目录的 `dt=` 与 Iceberg 分区故意不绑定，`ingest` 只按事件时间路由。
- 第二分区字段是**身份分区**，不是第二个时间轴：`bronze_orders` 加 `source_dt`（按投递日查入湖量、KPI 的 `arrived*` 聚合），`silver_orders` 加 `dt`（月历按月汇总、gold 重建按日过滤）。两者与 `days(event_time)` 一对一，分区数不增长；旧文件保留旧 spec，靠 `maintain` 的 `rewrite_data_files` 逐步收敛（`InitJob.prepare*Partition` 负责幂等演进，判定靠 `TablePartitioning` 解析 `SHOW CREATE TABLE`）。
- 要回答「上游某天入湖了没有」，看 `bronze_orders.source_dt`（入湖时从 `source_file` 路径解析出的 `dt=` 目录名），**不看分区**：两者允许不一致——迟到数据分区落在历史业务日，`source_dt` 仍是投递日。没有这一列时，只能靠翻 `source_file` 字符串或 stdout 日志反推。

## 3. 关键设计决策（为什么这样选）

1. **写入一律 copy-on-write，不用 merge-on-read**（`platform.write-mode=copy-on-write` 是默认）。
   Trino 的 Iceberg connector 读 MoR 表跨引擎容易踩坑：Spark 写出的 delete file（position/equality delete）版本不齐时，Trino 做错误合并会**静默出错**。CoW 以写放大换零兼容问题；之后所有读端验证过，才有底气切回 `platform.write-mode=merge-on-read`。

2. **去重用 `MERGE` + `row_number()`，不做全量覆盖**。
   `WHEN MATCHED AND s.event_time > t.event_time` 只更新真正变了的行；`WHERE event_time >= current_date() - INTERVAL 7 DAYS` 让每次只碰最近几个分区。

3. **快照和文件要定期治理**：`rewrite_data_files`（合小文件）、`rewrite_manifests`（控制元数据规模）、`expire_snapshots`（清历史）。不管的话元数据目录会越滚越大，Trino 查询规划也变慢。

4. **语义层口径只维护一份**。
   `platform-common` 的 `SemanticCatalog` 定义 GMV / 净收入等指标；调用方只能选指标 + 白名单维度 + 过滤，服务端生成 SQL；`SemanticSqlRenderer` 同时产出 Trino / Spark 两种方言（引号风格不同、口径一致）。

5. **服务无状态，作业由调度器编排**。
   作业状态不放内存：提交落 `lake_batch.batch_runs` 的 `QUEUED` 记录，`JobDispatcher` 按提交顺序认领；并发名额（`lake.batch.max-concurrent-jobs`）在 `batch_counters` 上条件加一后认领、终态时减一，多实例共享；Postgres 用 `FOR UPDATE SKIP LOCKED` 取候选，不再有全局 DISPATCH 行锁。等锁有上限（`SET LOCAL lock_timeout`），`status, started_ms` 索引覆盖按状态计数与认领扫描。执行方式可切：`local`（本机子进程）/ `kubernetes`（K8s Job API + 终态归档 Pod 日志）。
   提交契约分两个正交维度：`logical_date` / `run_kind` 只做**归因**（算哪天、日常还是回填），
   「同一逻辑日能跑几次」由作业的 `RunSemantics` 决定——只读/审计/幂等 DDL 每次都新增一条运行
   （`run_seq` 递增），业务写入作业同日只有一条。依赖门判据是「上游这个逻辑日成功过」，
   不是「最新一条成功」，否则只读作业重跑失败会把已经放行的下游卡死。

6. **查询有配额，只读守卫严格白名单**。
   全局并发上限用 `query_counters` 的分片原子计数（`query_leases` 只做崩溃回收），单账号滑动窗口用 `query_windows` 的一秒桶计数，都在 Postgres 多实例共享；超限返回 **429**（不等待）。`SqlGuard` 默认只放行 `select/with/show/describe/desc/explain`（另有 `lake.query.allow-writes` 开关），特别看穿 `EXPLAIN ANALYZE`（Trino JDBC 的 `setReadOnly` 只是标记，内层语句没有服务端拦截）。

7. **服务层不侵入 Spark 代码**。
   Spring 只在 driver/服务侧；批处理 jar 走 `spark-submit` / `java -cp`，要序列化到 executor，塞 `ApplicationContext` 只会让集群问题更难查。

8. **阻塞 IO 一律 offload**（WebFlux 请求线程就是 Netty 事件循环）。
   Hikari 取连接、`rs.next()`、等子进程都要 `subscribeOn(blocking)` 到虚拟线程。

9. **治理档案是常量，不另起配置体系**。
    `platform-common` 的 `GovernanceCatalog` 和 `SemanticCatalog` / `LakeJobs` 一样是 Java 单一事实源：
    platform-common 被三个模块共用，为几行元数据引 YAML 解析只会多一份依赖和一份运行时失败可能。
    责任人 / 业务域 / 分层 / 敏感级别 / 保留天数 / 新鲜度 SLA 写错由 `GovernanceCatalogTest` 拦住。
    `/api/governance/assets` 只做装配：`information_schema` 说表在不在，目录说谁负责、什么级别，
    Iceberg 的 `$snapshots` 说多久没更新；三者不互相覆盖。

10. **长任务用 SSE，不用轮询**。查询结果和作业跟踪都是一条长连接推到底；客户端断开时服务端 `stmt.cancel()` / 停日志游标。

11. **调度计数与终态同一事务，服务侧终态只是可恢复快照**。
    `finish` / `markLost` 先锁 `batch_counters.running` 行，再把终态与 `used=used-1` 一起提交；
    第二步失败时第一步回滚，不会留下「终态落了、名额没还」的泄漏。QUEUED 记录取消时只改状态、
    不归还名额（它从未占用）。对账每轮还会按真实 RUNNING 数重算一次，兜底修掉历史脏数据。
    K8s watch 随服务进程消失、停机/取消 RUNNING 作业落 ABORTED 时用 `recoverable='Y'` 留标记：
    湖表 `ops.batch_runs` 的终态才是权威，对账（或详情首次探到终态）用湖表终态覆盖它并清标记。
    可恢复窗口与每轮探测条数由 `lake.batch.state.recoverable-window-minutes` /
    `recoverable-batch` 限制，避免积压时每分钟对 Trino 发大量查询。

12. **开始时刻与排队时刻分列**。`queued_ms` 保留入队时刻，`CLAIM_RUN` 把 `started_ms` 改写成真正
    开始执行的时刻；排队耗时与执行耗时不再混在一个字段里（失联终态的 duration 也才和正常终态同口径）。
    终态 SSE 在发 `End` 前循环读空日志（上限 100 批），本地执行器在进程退出后无上限 drain，
    K8s 执行器在终态写库前先等日志线程读到 EOF，避免积压超过 4MB / 两批 200 行或终态先到时尾部丢行。

13. **对外错误码是契约，HTTP 状态是传输语义**。`lake-service` 的 `exception/ErrorCode` 枚举是错误码的单一事实源：
    枚举名即对外 code（域前缀 + 原因，如 `QUERY_SQL_FAILED`、`BATCH_RUN_NOT_FOUND`），每个码同时声明
    HTTP 状态、默认文案、对外 `hint` 与只写日志的 `operatorHint`。领域异常实现 `CodedException` 自带 code 和
    结构化 `details`（如 Trino 的 `sqlState`），`ErrorMapper` 沿 cause 链取第一个命中项，统一产出
    `ApiError{code,status,message,hint,details,traceId}`。两条硬规则：**5xx 一律用固定文案，异常原文只进日志**；
    **对外 hint 不出现内部命令/路径/主机名**。code 发布后只增不改不删；前端与外部调用方只按 code 分支，
    不再匹配中文文案。

    所有出口（Controller 异常、鉴权过滤器短路、静态资源 404、SSE 首帧前失败）共用 `ApiErrorWriter` 手写 JSON，
    429 / 503 由它补 HTTP `Retry-After`；`RequestIdFilter` 在链首写入 `X-Request-Id` 与 exchange attribute，
    错误体 `traceId`、访问日志和响应头取同一个值。SSE 流已提交后只发一条 `error` 事件，字段与 JSON 错误体一致。
    业务代码一律抛带码的 `ApiException` 或实现 `CodedException` 的领域异常，不再用 `ResponseStatusException` 凑文案；
    `ErrorMapper` 里按状态分组的通用码只兜底框架自己抛出的异常。码表由 `GET /api/errors` 对外提供，
    `docs/ERROR_CODES.md` 由枚举生成并在 CI 比对，前端网络失败用本地伪码 `CLIENT_NETWORK`。
    日志侧约定：5xx 打 error 带堆栈；4xx 不打堆栈，但用 info 打出 `code / traceId / operatorHint`，
    保证默认日志级别下就能看到框架给的原始原因（英文 reason 绝不进响应体）。

14. **自助查询门户 P1/P2：个人数据按 actor 隔离，模板只做白名单替换**。
    `GET /api/query/history` 只聚合当前 actor 的 `query.execute` 审计事件（审计库读失败降级到本实例内存缓冲并标 `degraded=true`），
    SQL 原文仅在原文保险箱开启且原文归属人就是当前 actor 时按 `event_id` 读回；个人收藏写状态库
    `lake_batch.query_favorites`（`UNIQUE(actor, sql_fp)` 保幂等），所有读写都带 actor 条件，删除越权按 404 处理。
    参数化模板目录在 `platform-common` 的 `QueryTemplateCatalog`（SQL 资源外置在 `sql/templates/`），
    渲染器只接受目录声明的 `${var}` 与内置 `catalog/database`：日期渲染成 `DATE 'yyyy-MM-dd'`、字符串按单引号转义、
    数值只接受整数字面量；渲染结果仍过 `SqlGuard` 并走 `POST /api/query` 同一配额/审计链路。
    查询结果导出 `POST /api/query/export` 与语义导出 `POST /api/semantics/export` 复用 `ResultExportWriter`
    生成带溯源水印的 `.xlsx`（工作表背景斜向平铺水印、顶部高对比水印横幅、页眉/页脚、文档属性与隐藏 `__watermark` 表记导出人/审批人/审批单号/UTC 时间/请求指纹；金额/小数列千分位右对齐，整数计数列只右对齐不加千分位），
    写高价值事件 `query.export` / `semantic.export`（同步等写入，事件入队后才保存原文）。
    PRD Q7：默认须先经 `/api/exports/approvals` 申请并由独立角色 `EXPORT_APPROVER` 批准（禁止自审），
    导出带 `X-Export-Approval` 且按请求指纹绑定、1800s 有效、下载成功后一次性消费；
    审批状态落 `lake_batch.export_approvals`，另记 `export.approval.*` 审计。
    前端图表复用已有 ECharts 依赖按数值列自动生成柱状/折线。

## 4. 模块依赖关系

```
                platform-common
        （DDL / SQL / 配置 / CLI / 语义 / 作业注册表）
              ▲          ▲           ▲
              │          │           │
       spark-batch   lake-adhoc   lake-service
              ▲                      │
              └──── 子进程调用 ──────┘
                     （+ Trino / 状态库）

lake-ui：独立 Vue 前端，构建产物进 lake-service 静态资源，不参与 Maven 依赖图
```

- `spark-batch`、`lake-adhoc`、`lake-service` 都依赖 `platform-common`。
- `spark-batch` 与 `lake-service` **互不依赖**：批作业经子进程接入（`BatchController` → `BatchJobService` / `JobDispatcher` → `LocalProcessJobExecutor` / `KubernetesJobExecutor`；本地默认 command-template 是 `bin/dev-batch.sh --job {job}`，`ingest` / `all` 再按 `lake.batch.ingest-source` 自动补 `--ingest-source`）；服务侧不养 SparkSession。
- 改动成本预估：改 `platform-common` 影响所有模块；改 `spark-batch` 只动批；改 `lake-service` 只动服务；改 `lake-adhoc` 只动 Trino 封装。

## 5. 状态与账本（运行数据在哪里）

| 数据 | 位置 | 说明 |
|---|---|---|
| 运行状态 | Postgres `lake_batch.batch_runs` | 服务无状态；每 run 一条运行记录（run_id/job/status/耗时/日志路径） |
| 全局湖表归档 | `ops.batch_runs` | `BatchApp` 写终态；`--no-record` 可关 |
| 作业日志 | 本地 `logs/batch/{id}.log` / K8s Pod stdout | 每 run 尾部 2000 行 |
| 查询租约/配额 | Postgres `lake_batch.query_counters` / `query_leases` / `query_windows` | 分片原子计数占位；租约只记归属与过期时间，崩溃后按数据库时钟回收；限流按秒分桶 |
| 审计事件 | Postgres `lake_audit.events`（事实源，哈希链 + 分页）；`logs/audit.log` + 内存环形缓冲（兜底 / 降级读） | 只记身份/动作/结果 + SQL 指纹，不记 SQL 原文；外部锚点 / WORM 未做 |
| 查询原文保险箱（可选） | Postgres `lake_audit.query_text` | AES-256 加密；写入前经 `SqlRedactor` 对字面量脱敏 |

## 6. 外部系统的切换点（升级接入集群只需改 1-3 个配置项）

| 切换 | 配置项 |
|---|---|
| HMS + MinIO(S3)，Hive 表 | `platform.catalog.type=hive`、`platform.hive.uri`、`platform.warehouse=s3a://...`、`platform.s3.*` |
| Spark 提交方式 | `platform.spark.master=yarn` + `lake.batch.command-template`（换 yarn 只改这组） |
| Iceberg 存储包 | s3 模式需勾 `spark-batch/pom.xml` 的 `s3` profile |
| 配额/审计 | 通过 lake-service 启动配置（Basic Auth、quota） |

## 7. 常用术语

- **ODS/DWD/ADS**：写入→增量去重→汇总三层，对应表 `bronze_orders` / `silver_orders` / `gold_daily_revenue`。
- **run_id**：`ops.batch_runs` 的 run ID，也写进 `bronze_orders.run_id`，可直接定位数据来自哪次批次。
- **logical_date / run_kind / run_seq**：一次运行的归因三件套——算哪天的数、日常还是回填、当天第几次。
  「一天几条」由 `RunSemantics`（`LakeJobs.METAS` 里声明）决定，不是日期决定。
- **snapshot / 时间旅行**：Iceberg 快照，`$snapshots` 元数据表（Trino 访问要双引号），`FOR VERSION AS OF` / `FOR TIMESTAMP AS OF`。
- **TableRef / catalog.db.table**：所有作业与 DDL 的统一引用形式。
- **SSE / streaming**：查询与作业结果的长连接推送（`meta` → `rows` → `done`）。
- **quota**：查询并发/频率限制（429），放 Postgres。
- **queued_ms / started_ms**：入队时刻 / 真正开始执行的时刻；前者算排队耗时，后者算执行耗时。
- **recoverable**：`lake_batch.batch_runs` 上的标记，表示当前终态来自服务侧（失联/停机/取消），仍可被湖表终态覆盖。

## 8. 资产目录的数据来源

| 信息 | 来源 | 说明 |
|---|---|---|
| 表在不在、什么类型、字段注释 | Trino `information_schema` | 复用 `QueryService.listTablesQuiet()`（内部 Trino 客户端，不占用户额度），不另存一份表结构 |
| owner / 业务域 / 分层 / 敏感级别 / 保留天数 / 新鲜度 SLA | `GovernanceCatalog`（Java 常量） | 单测守卫；未登记的表照样显示，标成「未登记」 |
| 文件数 / 快照数 / 最近更新时间 | `IcebergTableMetrics.snapshot()` | 从 `$files` / `$snapshots` 定时采集，关闭采集时显示 UNKNOWN |

表浏览页的徽标与档案条都读 `/api/governance/assets`，不在前端硬编码负责人或级别。

## 9. 数据质量检查流

```
QualityJob --job quality [--inject-faults] [--inject-missing-rows <n>]
    │  逐项执行 sql/quality/*.sql（common 的 QualityChecks 是注册表）
    ▼
observed / threshold / detail ──写──> ops.dq_results（run_id + snapshot_id）
    │                                      │
    │ ERROR 项失败即抛异常 → BatchApp 落 FAILED ─┘
    └──────────────────────────────────────> GET /api/governance/dq → 治理页（点 run_id 跳作业日志）
```

设计约定：

- 所有检查统一产出「越大越差」的 `observed` 与允许上限 `threshold`，`observed > threshold` 即失败，
  Java 侧不需要为每种检查写一套比较逻辑；`detail` 存重复订单号/异常行示例作为证据。
- 检查项、级别、**口径范围（scope）、回看天数（lookbackDays）与阈值**只在 `QualityChecks` 登记，
  SQL 全外置到 `sql/quality/`（模板用 `${threshold}` 渲染，不再写死字面量）；
  范围谓词由 `QualitySql` 按 `scope` / `source` / `lookbackDays` 推导（gold 按 `dt`、silver/bronze 按
  `event_time`，`lookbackDays=2` 生成相邻两日窗口），新增检查项不必再改范围谓词的 switch；
  DDL 在 `sql/ddl/50_ops_dq_results.sql`，
  由 `LakeTables` 装载、`SqlResources` 登记，单测遍历保证没有漏模板。
- 日常模式给 `--days` 窗口内每个有数据（`bronze ∪ silver` 按 `event_time` 取日期并集）的日子各写一组检查（`logical_date=D`，silver/bronze 按
  `event_time ∈ [D, D+1)`、gold 按 `dt=D`）；没有数据的日子跳过、不写假 PASS。`FULL_TABLE` 项
  （`gold_row_count`）只跑一次全表口径（`logical_date=NULL`）；`lookbackDays=2` 的项（`gold_share_anomaly`）
  把 `dt BETWEEN D-1 AND D` 两日窗口拉进来。`--logical-date` 回填仍只检查该日。
- 跨层对账用**去重键**：`silver_bronze_reconcile` 的分母是 bronze 当日 `count(DISTINCT order_id)`，
  否则一次合法重投就会把该日比值永久钉在 ≥2；`silver_gold_reconcile` 两侧谓词与 gold 装载口径逐字对齐
  （silver 侧 `dt=D AND status <> 'CANCELLED'`）。
- `--inject-faults` 只往 silver 写脏数据（不重跑 transform，`dt` 与 `event_time` 都落在昨天），
  `--inject-missing-rows` 按 `event_time` 删 silver 昨天的 n 行；集成测试用真实 Spark 验证
  「干净数据全 PASS → 合法重投不误报 → 注入后失败并留下证据」这条闭环。
- 读侧按 `QualityScope` 选区：DAY 项只认 `logical_date IS NOT NULL`，FULL_TABLE 项只认 `logical_date IS NULL`，
  所以回填模式的跳过证据行不会冒充 PASS；趋势只支持 DAY 项（`/api/governance/dq/trend`）。
- 结果表读不到（没跑 init / Trino 不可用）时接口返回空列表，治理页照常打开。

## 10. 血缘与保留

```
写表作业（ingest/transform/evolve）
    └─ BatchApp 调 LineageWriter ──> ops.lineage_runs（run_id, table, snapshot_id）
sql/transform/*.sql 头部 @lineage 注释 ──LineageParser──> LineageCatalog（表级/列级声明）
                                                          │
                                    GET /api/governance/lineage?table=gold_daily_revenue
                                    → upstream: silver → bronze；runs: 哪次运行/哪个快照

retention 作业（默认 dry-run）
    ├─ 按 GovernanceCatalog.ASSETS 的 AssetDefinition.retentionDays 找旧分区 → 列出分区与行数
    ├─ ops.data_readiness 按 checked_ms 留最近 30 天（只删 INVENTORY，GATE 行不动）
    ├─ AUDIT retention.start / retention.done（stdout + ops.retention_audit）
    └─ 仅 --execute 时 DELETE，不 ALTER 业务表
```

关键取舍：

- 血缘分两层：**设计层**声明在转换 SQL 注释里（改 SQL 忘改声明由单测拦住），**运行层**在 `ops.lineage_runs`
  （快照 ID 来自 Iceberg 元数据表）。两者都不改业务表结构。
- 写入级血缘由 BatchApp 在**每个作业成功后**统一记录，按 `LineageCatalog.writtenTables(job)` 决定记录哪些表；
  只有 `ingest` / `transform` / `evolve` 登记了写入表——`init` 只建表、`maintain` 只重写文件/清快照，都不改数据语义，
  不产生运行层血缘。记账是旁路，失败只提示不改变作业退出码。
- 保留期是资产目录的一个字段（`AssetDefinition.retentionDays`），不在 retention 作业里重复维护；`--retention-days` 只作为演示/回归覆盖。
- `ops.data_readiness` 是时间序列，按 `checked_ms` 而不是 `logical_date` 清理：一次扫描写整个窗口，按业务日删会把最新一批仍需要的日期删掉。只删 `check_kind='INVENTORY'`，GATE 行是调度闸门信号、不能被库存 retention 误删。
- dry-run 是默认，且同样写前后审计事件——审计的是「评估过什么」，不只是「删过什么」。

## 11. 敏感列分级与治理告警

```
敏感列口径（MaskingCatalog 单一事实源）
   ├─ Trino 视图：platform-common/src/main/resources/sql/view/*_masked（analyst）/ *_restricted（viewer）
   │       └─ 服务采样按角色选目标；AUDITOR 走单独授权读基础表明文
   └─ rules.json 的 columns[].mask：误给基础表 SELECT 时仍兜底（masked_reader 演示）

资产新鲜度：AssetDefinition.freshnessSlaHours + IcebergTableMetrics.snapshot
质量结果：  ops.dq_results（quality 作业写）
        └─> GovernanceMetrics ─> /actuator/prometheus ─> infra/prometheus/rules/lake-slo.yml 告警
```

关键取舍：

- 视图读基础表的最新快照，不存数据副本；`--evolve` 加的可选列不进明细视图，聚合口径继续走 gold。
- 视图里做的是可区分的哈希/分桶，access-control 兜底掩码直接给 `***`：即使有人误把基础表
  授权给分析角色，也拿不到明文；而正常走视图时哈希仍有区分度。
- 服务只暴露 gauge 数字，SLA 阈值只在 Prometheus 规则里维护一份，避免 Java 与 YAML 两处漂移。
- 新鲜度没有快照时补 -1，规则用 `>= 0` 跳过 UNKNOWN；质量检查恢复时 gauge 清零，告警才会自动消。
