# AGENTS.md — AI 编程助手入口文档

本文件是 AI 编程助手在本仓库（data-demo / lakehouse-demo）里的标准入口。修改代码前先读：
更细的数据流与设计决策见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)，操作手册与排错都在 [README.md](README.md)。

## 1. 项目概览

Spark 做批处理、Iceberg 做存储与表格式层、Trino 做即席查询的湖仓脚手架，外面套一个 Spring Boot 4 服务层（查询接口 + 作业编排）。三条命令就能在本地跑通，不需要装 Hadoop / Docker。

**版本矩阵**：JDK 17（批处理产出 Java 17 字节码）/ 21（`lake-service`）；Spark 4.1.4（Scala 2.13）；Iceberg 1.11.0（`iceberg-spark-runtime-4.1_2.13`，表格式 v2）；Trino 476 JDBC；Spring Boot 4.2.0（WebFlux + Actuator）；日志 log4j2（批）/ logback（服务）；Hadoop 3.4.2（由 Spark 传递）；Lombok 1.18.34（provided）。

## 2. 目录与模块地图（Maven 多模块）

```
lakehouse-demo/
├── platform-common/          公共层（其他模块都依赖它）
│   └── src/main/java/com/demo/lake/common/
│       ├── config/PlatformConfig.java     配置归一化（-Dplatform.* > LAKE_* 环境变量 > conf/platform.properties > 默认值）
│       ├── catalog/LakeTables.java        三层表 DDL 装载 + 配置绑定
│       ├── catalog/TransformSql.java      MERGE / 汇总 SQL 装载
│       ├── catalog/Migrations.java        存量表结构迁移 SQL 装载
│       ├── catalog/TableRef.java          catalog.db.table
│       ├── catalog/TablePartitioning.java 解析 SHOW CREATE TABLE 的 PARTITIONED BY（ADD PARTITION FIELD 非幂等，只能读 DDL 判）
│       ├── sql/SqlScript.java             读脚本、按分号切分
│       ├── sql/SqlTemplate.java           ${var} 渲染（DDL/转换/迁移共用）
│       ├── sql/SqlResources.java          外置 SQL 模板注册表
│       ├── cli/Args.java / SqlParams.java CLI 参数 + ${var} 替换（供 lake-adhoc 调用）
│       ├── semantic/SemanticCatalog.java  GMV / 净收入等指标口径（Trino / Spark 双方言渲染）
│       └── batch/LakeJobs.java            作业名/页面文案/运行语义注册表（单一事实源）
│   └── src/main/resources/sql/
│       ├── ddl/                           建库/建表 + 表属性片段（_ 前缀为片段）
│       ├── transform/                     bronze→silver / silver→gold
│       ├── ingest/                        入湖 INSERT 模板（显式列清单）+ 入湖账（按 source_dt 汇总）
│       ├── migrate/                       V1–V14 迁移（V11/V12 为 bronze `source_dt` / silver `dt` 分区演进；V14 为 gold 补 `channel` 列）+ 列定义片段
│       ├── quality/                       12 项数据质量检查 SQL
│       └── view/                          Trino 脱敏视图模板
├── spark-batch/              批处理：init / ingest / transform / evolve / maintain / show / verify-sql / quality / retention / readiness / readiness-scan / audit-retention（+ CLI 专用 fixture-source）
│   └── src/main/java/com/demo/lake/batch/
│       ├── BatchApp.java                  作业入口
│       ├── SparkSessionFactory.java       SparkSession 组装
│       ├── RunRecordWriter.java           写终态到 ops.batch_runs
│       ├── IngestSourceGuard.java          入湖来源模式（external / fixture）与落地路径校验
│       ├── IngestSchemaGuard.java          入湖前 schema 契约：缺列/改类型拒绝，上游新列自动 ADD COLUMNS
│       └── job/{InitJob, IngestJob, FixtureSourceJob, TransformJob, EvolveJob, MaintainJob, ShowJob, VerifySqlJob, RestoreVerifyJob, QualityJob, RetentionJob, ReadinessJob, ReadinessScanJob, AuditRetentionJob}.java
│                                          IngestJob 只读外部落地目录（日常按 source_dt 水位线增量）；FixtureSourceJob 是显式测试替身，不进服务白名单；
│                                          ReadinessJob 是单日调度闸门（GATE 行），ReadinessScanJob 扫窗口库存（INVENTORY 行），共用 ReadinessWriter 写 12 列；
│                                          AuditRetentionJob 是唯一合法的删审计事件路径（直连 lake_audit.events，维护账号 platform.audit-db.*，默认 dry-run，--execute 必带 --approval，先写 audit.purged 再删）
├── lake-adhoc/               即席查询：官方 trino-jdbc 薄封装 + ${var} 预处理 + 表格输出
├── lake-service/             Spring Boot 4 服务（查询/作业 REST + SSE + 控制台）
│   └── src/main/java/com/demo/lake/server/
│       ├── controller/                    HTTP 入口（Auth / Audit / Batch / Errors / Governance / Pipeline / Query / Semantic）
│       ├── query/service/{SqlGuard, QueryService, QueryQuotaService, ...}  查询 + 只读守卫（模型在 query/model/）
│       ├── batch/service/                 作业调度（JobDispatcher / JobExecutor / 完成回调）
│       ├── batch/store/                   运行态/日志的 JDBC 存储（JdbcRunStateStore / JdbcLogStore）
│       ├── governance/{model,service}     资产目录 / 质量 / 血缘 / 保留审计
│       ├── observability/{model,store,service}  审计 / 指标（同 governance 分层；审计：AuditEventStore / AuditEventWriter / AuditQueryService / AuditChainService，模型 AuditEventRow / AuditContext / AuditQueryRequest / AuditPageView / AuditChainVerifyView；service 里还有 LakeViewDdl 脱敏视图后台建/补建）
│       ├── pipeline/{model,service}     数据到达与处理监控（PipelineCalendarService / PipelineStatus / PipelineView 视图与角色默认）
│       ├── support/{StateDbDdl, StateDbTables, DbLocks, ClientIdentity, TrustedProxyCatalog, InstanceIdentity}  状态库 DDL / 表名 / 跨实例锁 / 调用方身份与真实客户端地址 / 实例标识
│       ├── security/{ApiAuthWebFilter, AuthAttemptGuard}  HTTP Basic 与路径 → 角色映射 + 账号/IP 失败限速（external 也接入）
│       ├── health/{TrinoHealthIndicator, AuditHealthIndicator}  /actuator/health（trino / audit 组件）
│       ├── filter/{RequestIdFilter, WebAccessLogFilter, SecurityHeadersFilter}  traceId + 访问日志 + CSP
│       ├── exception/{ApiErrorWriter, ApiExceptionHandler, ErrorMapper, ApiError, ErrorCode, CodedException, ApiException}  统一错误响应
│       ├── config/LakeConfiguration.java  运行时配置（conf/platform.properties 回显）
│   └── src/main/resources/sql/state/     H2/Postgres 状态库 DDL（schema/表/索引/迁移）
├── lake-ui/                  Vue 3 控制台（独立工程，登录页 + 八个页面，含 PipelineView「到达与处理」，构建产物进 lake-service/.../static/ui/）
├── scheduler/                外部调度示例（Airflow / DolphinScheduler / crontab，非 Maven 模块）
├── sql/adhoc/                可丢给 Trino 的即席脚本（01_daily_revenue … 07_channel_mix）
├── .github/                  dependabot.yml + workflows/（ci / codeql / dependency-review）
│   ├── workflows/            ci.yml（构建/单测/E2E）+ codeql.yml + dependency-review.yml
│   └── codeql/               codeql-config.yml（扫描范围：排除 src/test）
└── bin/                      便捷脚本（build / build-ui / dev-batch / stack / smoke / security-smoke / audit-verify / infra / lake-service …）
```

**非 Maven 模块**（注意：父 pom 的 `<modules>` 只含 4 个）：`scheduler/`、`infra/`、`lake-ui/`、`sql/adhoc/` 是单独的目录。

## 3. 开发命令

```bash
# 完整构建 + 单测（整个 reactor 用 JDK 21 构建；spark 模块产出 Java 17 字节码）
bin/build.sh                  # 自动找 JDK 21；可用 export JAVA21_HOME=<dir> 指定

# 批作业快速验证（依赖 bin/build.sh 已生成的 classpath）
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties  # 显式契约夹具（测试替身）
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties              # init → ingest → transform → quality → maintain → show
bin/dev-batch.sh --job all --evolve --conf conf/platform.fixture.properties     # 额外跑 schema 演进（加 channel 列 + 回填）
bin/dev-batch.sh --job verify-sql --sql-file sql/adhoc/01_daily_revenue.sql

# 服务层（JDK 21，默认 8088）
bin/lake-service.sh build && bin/lake-service.sh start   # http://localhost:8088/

# 冒烟脚本（结束非零退出，可直接放 CI）
bin/smoke.sh
```

单独构建/测试（**单模块跑测试一律带 `-am`**，理由见下）：

```bash
bin/test.sh -pl platform-common           # 单测最快（platform-common 的全部单测都在这里）
bin/test.sh -pl spark-batch               # 只动批处理，用 JDK 17+ 也能
bin/test.sh -pl lake-service              # 必须 JDK 21（模块内已挂 enforcer）
bin/test.sh -pl lake-service -Dtest=BatchJobServiceTest   # 只跑一个类

mvn -pl platform-common -am test          # 不经脚本时的等价写法（自己保证 -am）
mvn -pl spark-batch -am package
mvn -pl lake-service -am package          # 必须 JDK 21
```

> **为什么必须 `-am`**：`mvn -pl lake-service test` 会把 `platform-common` 解析成 `~/.m2` 里的
> **旧快照**。轻则编译期「找不到新增的类/方法」，重则编译通过、跑的是上一次 install 的行为——
> 报 `NoClassDefFoundError: RunSemantics` 这种看起来像代码 bug、其实是构建缓存的错。
> `-am` 让上游模块在同一次 reactor 里现编，`target/classes` 直接进 classpath，
> 不用每次先 `mvn install`。`bin/test.sh` 已经把这个补上，且 `-Dtest` 时会顺带补
> `-Dsurefire.failIfNoSpecifiedTests=false`（否则上游模块「没匹配到」直接判失败）。

## 4. 代码与测试约定（观察到的，建议约束）

- **包结构**：按模块 + 领域分层，根包 `com.demo.lake`，子包 `common.*` / `batch.*` / `server.*`。
- **注释/文档主语言是中文**（javadoc、SQL 注释、日志消息）。
- **Lombok**：注解处理器在父 pom 的 `pluginManagement` 里显式声明（不依赖类路径隐式扫描）；`lombok.config` 里 `config.stopBubbling=true`（只作用于本项目）。
- **异常风格**：`PlatformConfig` 的约定——配置文件不存在或不可读抛 `IllegalArgumentException`（"配置文件不存在或不可读: ..."），必填配置缺失抛 `IllegalStateException`（"缺少必填配置: ..."）；中文消息。
- **日志**：CLI 批作业用 `System.out.println` / `System.out.printf("%n")` 打印步骤日志（如 `[transform] silver: 14000 -> 13987 行（新增 0）`）；服务层用 slf4j（logback）。批作业里不要引入服务层依赖（Spring 只在服务侧）。
- **SQL**：SQL 文本全部外置——湖表侧在 `platform-common/src/main/resources/sql/{ddl,transform,ingest,migrate,quality,view}/`（由 `LakeTables` / `TransformSql` / `IngestSql` / `Migrations` 装载），服务状态库侧在 `lake-service/src/main/resources/sql/state/`（由 `StateDbDdl` 装载、表名以 `StateDbTables` 为准）；不要在任何 Java 类里手写建表/迁移 DDL。新增模板要登记并补守卫单测（`SqlResourcesTest` / `StateDbDdlTest`）。spark-batch 不直接手写 MERGE，走 `TransformSql.mergeBronzeIntoSilver`；`@trino-only` 标记的语句在 Spark 侧跳过，只能在 Trino 侧校验。
- **测试**：JUnit 5；`platform-common` 是纯单测；`spark-batch` 集成测试真实建表/MERGE/加列（`IcebergLocalRoundTripTest`、`IcebergConcurrentWriteTest`）；修改共享逻辑时优先补平台级单测。

### 4.1 命名硬规则（AI 写任何类/变量前先对照）

完整决策树、后缀表、黑名单和正反例见 [docs/NAMING.md](docs/NAMING.md)；格式约定（方法签名换行、注解独占一行、一行一语句、复杂参数分行）见 [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)「方法签名格式」「注解独占一行」「Controller 请求方法的参数收拢」「日期参数用 LocalDate」「一行一条语句」「方法调用的复杂参数」；机器门禁在 `mvn validate`（Checkstyle：命名 + 格式）和 `bin/test.sh -pl lake-service`（ArchUnit）里。以下 11 条是必须记住的部分：

1. **新类型必须落到角色后缀表里的一个角色**（`Job/Service/Store/Catalog/Registry/View/Controller/Executor/Dispatcher/Watcher/Cursor/Writer/Metrics` 等）；表里没有 → 先在 PR 里提案，不许发明后缀（尤其禁用 `Manager/Helper/Util/Impl`）。
2. **字段/参数/局部变量禁用缩写黑名单**：`cfg / props / queries / svc / serv / mgr / repo / tmp / res / req / resp / val / obj / str / num / rv / cp / at`。先照抄同类范本：`LineageService`、`JdbcLogStore`、`QueryController`、`TransformJob`、`JobView`。
3. **单字母只留 `i/j`（下标循环）和 `e`（catch）**；数值带单位（`...Ms` / `...Nanos`），Map 变量名带键（`executorsByName`）。
4. **一个概念只用一个词**：`Store` 不再叫 `Repository/DAO`，`View` 不再叫 `DTO/VO`，`Job` 不再叫 `Task`；缩写白名单只有 `Id/Sql/Ddl/Dq/Api/Jdbc/Http/Url/Db`。
5. **改名和逻辑改动分开提交**；新增/改名的每个名字在交付说明里列出来并注明命中哪条规则。不要往 `config/checkstyle/naming-suppressions.xml` 里加新豁免。
6. **Controller 的 DTO 按角色取后缀**：请求体 `*Request`、嵌套条目 `*Item`、响应 `*View`；`@RequestBody` 参数名一律 `request`（不要 `body` / `dto` / `payload`）。
7. **lake-service 领域包只放 `model / service / store`**：`batch/governance/query/observability` 根包不放类，也不自造第四层；`controller/config/exception/filter/security/support/health` 是跨切面包，不套这套分层。
8. **方法参数 ≥3 个时签名换行、每行一个参数**（`record` 头不适用）；**一行只写一条语句**，`try-with-resources` 多资源每个独占一行；**方法调用参数含 lambda 时每参数一行**（无门禁，靠 review）。见 [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)「方法签名格式」「一行一条语句」「方法调用的复杂参数」。
9. **所有注解独占一行**：类/字段/方法/参数/局部变量上的注解，无论有参无参（含 `@Override`、`@PathVariable`），一律不与其他注解或声明同行；有门禁（`AnnotationLocation` + 参数注解正则）。见 [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)「注解独占一行」。
10. **Controller 请求方法业务参数 >2 收拢到 `*Request`**：`@RequestBody` 参数名一律 `request`；`Principal`/`ServerHttpRequest` 等容器注入不算业务参数；GET 要收拢就改 POST（fetch 禁止 GET 带 body），同步改前端/脚本与安全角色映射。有门禁（ArchUnit）。见 [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)「Controller 请求方法的参数收拢」。
11. **日期参数用 `LocalDate` 不用 String**：HTTP 边界（body/path/query）与 service 签名都用 `LocalDate`，不要在各处重复 `LocalDate.parse`；空白/null 由 service 派生缺省，非法日期由 `support/ApiDates` 统一映射到 BATCH_KEY_INVALID。见 [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)「日期参数用 LocalDate」。
12. **时间口径按 [docs/TIME_SEMANTICS.md](docs/TIME_SEMANTICS.md)**：存储与计算只用 UTC（`LocalDate.now()` / `ZoneId.systemDefault()` / `SimpleDateFormat` 一律不写）· 业务日 = UTC 日标签 · 北京时间只做展示与「今天」日界 · JDBC 边界传 `LocalDate`/`LocalDateTime` 不传 `Timestamp` · 绝对时刻用 epoch 毫秒 · 时区常量只有 `PlatformConfig.DEFAULT_DISPLAY_ZONE` 一处。门禁：`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest`。

## 5. 常见踩坑（已记录在 README 但 AI 每人都会重掉）

- **JDK 17+ 反射限制**：`.mvn/jvm.config` 已配 `--add-opens`，跑测试时由父 pom 的 surefire `argLine` 提供；若用 `spark-submit` 部署，写进 `spark.driver/executor.extraJavaOptions`。
- **Spark 4.1 是 Scala 2.13**：`scala.jdk.CollectionConverters` 已原生存在，不再需要 `scala-collection-compat`。
- **Spark 4.1 + Iceberg 1.11 的 `?` 参数绑定**：SPARK-59672（Iceberg 扩展 parser 丢参数）靠 `spark.sql.legacy.parameterSubstitution.constantsOnly=true` 兜底，别删这条配置；另外 `spark.sql.ansi.enabled=false` 与 s3a Magic Committer 关闭都是为保持 3.5 行为。Log4j/Slf4j 必须与 Spark 4.1.4 对齐（2.24.3 / 2.0.17）。
- **s3 依赖默认不下载**：`iceberg-aws-bundle`（约 30MB）和 `hadoop-aws`（约 270MB）只在 `spark-batch/pom.xml` 的 `s3` profile 里声明；若忽然解析失败，先确认 profile 未勾。
- **`hadoop catalog 不支持 namespace 元数据`**：CREATE DATABASE 不带 COMMENT（Iceberg 的 hadoop catalog 会报 metadata not supported）。
- **Trino 元数据表名带 `$`**：要双引号（`FROM iceberg.lake."silver_orders$snapshots"`）。
- **`platform.stack.properties` 是 stack.sh 生成的**（集群模式），不入库；`conf/platform.properties` 是纯人工配置，也不入库。
- **跑批前先构建**：`bin/dev-batch.sh` 是 `java -cp` 薄封装，依赖 `bin/build.sh` 生成的 jar 和 `spark-batch/target/classpath.txt`。
- **写入 SQL 不要用 `*` 或位置匹配**：MERGE 的 `UPDATE SET *` / `INSERT *` 在 silver 被 `--evolve` 加列（如 `channel`）后会报 `channel` 无法解析；`INSERT OVERWRITE table SELECT ...` 不写列列表时，gold 加列或列序调整同样会挂。`bronze_to_silver.sql` / `silver_to_gold.sql` 都必须显式列出列（`SqlResourcesTest` 有守卫）。

## 6. 修改前的校验思路（最小可粘性）

| 改了什么 | 跑哪条 |
|---|---|
| platform-common 代码 | `bin/test.sh -pl platform-common` |
| platform-common DDL/SQL | 重跑 `bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties` + `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties`（集成测试也覆盖真实建表） |
| spark-batch 作业逻辑 | `bin/test.sh -pl spark-batch` + `bin/dev-batch.sh --job <job>` |
| lake-service 行为 | `bin/test.sh -pl lake-service`（JDK 21）+ `bin/smoke.sh`；要打产物用 `bin/build.sh -pl lake-service -am` |
| lake-ui 页面 | `npm --prefix lake-ui run lint && npm --prefix lake-ui run typecheck && npm --prefix lake-ui run test && npm --prefix lake-ui run build`；本地联调用 `npm --prefix lake-ui run dev`（5173，/api 代理 8088）或 `npm --prefix lake-ui run mock`（无后端时 4173） |
| 改时间/时区/日界相关代码 | `bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest` + `bin/test.sh -pl lake-service`；规则见 [docs/TIME_SEMANTICS.md](docs/TIME_SEMANTICS.md) |
| 新增/改名类或变量 | `mvn -B -ntp validate`（Checkstyle 命名 + 格式门禁，含注解独占一行）+ `bin/test.sh -pl lake-service`（ArchUnit）；规则见 [docs/NAMING.md](docs/NAMING.md) / [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md) |
| 审计事件读写 / 审计库 / 链校验 | `bin/test.sh -pl lake-service -Dtest=AuditEventStoreTest,AuditEventWriterTest,AuditChainTest,AuditQueryServiceTest,AuditControllerTest,AuditAppendOnlyGuardTest`；真实服务：`bin/security-smoke.sh` + `bin/audit-verify.sh`（断链退出码 4）；DB 层 append-only 验收：`bin/infra.sh audit-roles && bin/audit-append-only-check.sh`（退出码 4 = 只追加被破坏；本地 `hive` 是超级用户，**不能**用它当验收） |
| 审计保留期清理（G04 audit-retention / 链校验对齐） | `bin/test.sh -pl spark-batch -Dtest=AuditRetentionJobTest,AuditAppPlanTest` + `bin/test.sh -pl lake-service -Dtest=AuditChainTest,AuditEventStoreTest`；真库：`bin/infra.sh audit-roles` + `LAKE_AUDIT__DB_URL=... LAKE_AUDIT__DB_USER=lake_audit_maintenance LAKE_AUDIT__DB_PASSWORD=... bin/dev-batch.sh --job audit-retention [--execute --approval <ticket>]` + `bin/audit-verify.sh`（删前缀后仍退出 0） |
| 备份/恢复脚本或门控（G03） | `bash -n bin/backup.sh bin/restore.sh` + `bin/backup.sh --scope full --dry-run` + `bin/restore.sh --backup <id> --backup-root <dir> --target <dir> --dry-run` + `bin/test.sh -pl spark-batch -Dtest=BackupManifestTest,BackupFreshnessGuardTest,MaintainJobTest,RetentionGateTest,RestoreVerifyJobTest` + `bin/test.sh -pl lake-service -Dtest=RestoreResetSqlTest,StateDbDdlTest`；台账与步骤见 [docs/BACKUP_RESTORE.md](docs/BACKUP_RESTORE.md) |

## 7. 相关文档指针（已存在）

- [README.md](README.md)：操作手册（快速开始、集群接入、CI、排错）
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：数据流 + 设计决策（CoW、UTC、语义层、只读守卫）
- [docs/TIME_SEMANTICS.md](docs/TIME_SEMANTICS.md)：时间口径的唯一权威（六条硬规则 + 边界速查表 + 反例；写时间相关代码前必读，门禁 `TimeSemanticsGuardTest`）
- [docs/PRODUCTION_GAP.md](docs/gap/PRODUCTION_GAP.md)：从 demo 到生产的差距分析（已覆盖能力 + P0/P1/P2 gap + 实施顺序）
- [docs/G01_DESIGN.md](docs/gap/G01_DESIGN.md)：G01 接入边界/ schema 契约/回填隔离的实施设计（已落地 + 未覆盖项）
- [docs/G02_DESIGN.md](docs/gap/G02_DESIGN.md)：G02 编排/依赖/失败恢复的实施设计（数据模型、退出码契约、PR 拆分）
- [docs/G03_DESIGN.md](docs/gap/G03_DESIGN.md)：G03 备份/恢复/容灾的实施设计（恢复单元、RPO/RTO、备份 manifest、HA 与演练）
- [docs/G04_DESIGN.md](docs/gap/G04_DESIGN.md)：G04 权限/安全/合规的实施设计（IdP 与网关契约、引擎身份下推与行级权限、明文后门拆分、密钥轮转、PII 发现、DSAR、集中审计与防篡改）
- [docs/G07_DESIGN.md](docs/gap/G07_DESIGN.md)：G07 数据质量体系化的实施设计（跨层对账/值域/分布检查、趋势接口、阈值契约化、owner 告警路由、PR 拆分；设计稿）
- [docs/BACKUP_RESTORE.md](docs/BACKUP_RESTORE.md)：G03 恢复目标与 runbook（RPO 24h / RTO 4h、同批次冷备份、`bin/backup.sh` / `bin/restore.sh`、`restore-verify`、破坏性操作防门、演练记录模板）
- [docs/PIPELINE_CALENDAR_DESIGN.md](docs/PIPELINE_CALENDAR_DESIGN.md)：源数据到达与处理监控（日期 × 层）的设计（P0-1~P0-4 已实现：主轴 `dt`、独立页 `#/pipeline`、默认 14 日；含库存物化、KPI/时间轴/明细表口径、接口契约）
- [docs/INGEST_CONTRACT.md](docs/INGEST_CONTRACT.md)：G01 入湖契约登记表 + 没上游数据时的夹具验收边界（external / fixture 两种来源语义）
- [docs/NAMING.md](docs/NAMING.md)：类名后缀决策树 + 变量黑名单 + 命名门禁（AI 写类/变量前必读）
- [docs/CODING_STANDARDS.md](docs/CODING_STANDARDS.md)：命名/异常/SQL/测试规范
- [docs/TABLE_DESIGN.md](docs/TABLE_DESIGN.md)：表设计原则（主键/联合主键/不设键、Iceberg 与状态库差异、当前表键清单）
- [docs/GLOSSARY.md](docs/GLOSSARY.md)：领域术语
- [CONTRIBUTING.md](CONTRIBUTING.md)：变更校验与文档同步纪律
- [bin/README.md](bin/README.md)：脚本一览 + AI 排查表
- [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) / [docs/SECURITY.md](docs/SECURITY.md) / [docs/STORAGE.md](docs/STORAGE.md) / [docs/CONCURRENCY.md](docs/CONCURRENCY.md)
- [infra/README.md](infra/README.md)、[scheduler/README.md](scheduler/README.md)
- [.github/workflows/codeql.yml](.github/workflows/codeql.yml) / [codeql-config.yml](.github/codeql/codeql-config.yml)：Java 安全扫描（JDK 21 manual build + security-extended，排除测试源码）
- [.github/dependabot.yml](.github/dependabot.yml) / [dependency-review.yml](.github/workflows/dependency-review.yml)：依赖更新与 PR 依赖漏洞门禁（需先在 GitHub 设置开 Dependency graph + Dependabot alerts）

> 其他 AI 助手：本文件已放在仓库根，各产品（Cursor/Copilot）可按各自惯例读取。
