# lakehouse-demo 概要设计文档

> 文档类型：HLD（High-Level Design / 概要设计）
> 目标读者：架构师、技术负责人、跨团队协作开发者
> 真相源：本仓库源码。事实锚点写作 `〔FACT｜文件名〕` 或 `〔FACT｜文件名#方法名〕`，**不写行号**（重构后行号必然漂移，写一次就失效）；`〔INFER〕` 为 AI 推断，需人工校准。
> 锚点消歧：仓库内同名文件必须带路径前缀（`bin/build.sh`、`infra/docker-compose.yml`、`platform-common/pom.xml`），只有文件名在仓库内唯一时才只写文件名，`README.md` / `pom.xml` / `.gitignore` 不带前缀即指仓库根；SQL 锚点用 `sql/{ddl,transform,ingest,migrate,quality,view}/`（= `platform-common/src/main/resources/sql/`）、`sql/state/`（= `lake-service/src/main/resources/sql/state/`）、`sql/adhoc/`（仓库根）。
> 本文重点：**每一项功能的数据从哪儿来、到哪儿去、怎么流转**。实现级细节（接口签名、完整错误码、函数级异常分支）不在本文范围，见后续 LLD。
> 路径缩写：`common/` = `platform-common/src/main/java/com/demo/lake/common/`；`spark-batch/BatchApp.java`、`spark-batch/job/X.java`、`batch/LakeJob.java` = `spark-batch/src/main/java/com/demo/lake/batch/...`；`query/`、`controller/`、`observability/`、`security/`、`support/`、`exception/`、`filter/`、`config/`，以及 `batch/service|store|model/`、`governance/model|service/` = `lake-service/src/main/java/com/demo/lake/server/...`；`lake-ui/src/...` 为前端源码相对路径。
> 最近反向同步：2026-12-18，以当前源码为真相源校准最近一周的功能落地——① **提交契约**：`logical_date` / `run_kind`（DAILY/BACKFILL） / `run_seq` + `RunSemantics`（同日能否重跑）+ `FailureClass`（退出码 3/4 分级）+ 依赖门 / 就绪门 / 管道租约 / 回填并发上限；② **作业清单**：`spark-batch` 扩到 13 个已注册作业（新增 `readiness` / `readiness-scan` / `audit-retention` / `restore-verify`，其中 `verify-sql` / `restore-verify` / `audit-retention` 页面标 `cliOnly`、需 CLI 专用参数）+ `all`，`fixture-source` 仍是 CLI 专用替身；③ **G07 数据质量体系化**：12 项检查（新增跨层对账、值域、分布异常）、`scope`/`lookbackDays`/`${threshold}` 契约化、`/api/governance/dq/trend` 趋势、owner 标签告警路由；④ **到达与处理监控 P0-P2**：`ops.data_readiness`（GATE/INVENTORY 双轨）、`ops.layer_writes` 写入账本（取代 `layer_progress`）、`readiness-scan` 库存物化、`POST /api/pipeline/calendar` + 单日详情、bronze `source_dt` / silver `dt` 分区演进（V11/V12）；⑤ **G04 审计与安全闭环**：`lake_audit.events` 集中审计 + 哈希链 + `/api/audit/verify`、审计分页/降级、`audit-retention` 清理与 `audit.purged` 链对齐、`security-smoke.sh`、可信代理与角色白名单、审计库读写账号分离；⑥ **G03 备份/恢复/防门**：`bin/backup.sh` / `bin/restore.sh` / `bin/backup-manifest.py` / `restore-verify`，`maintain` 拆 `--compact`（默认）与 `--cleanup`（须 `--approval` + 新鲜备份门），`retention --execute` 同样过门；⑦ **对外错误码契约**：`ErrorCode` 枚举 + `/api/errors` + `ApiErrorWriter` + `RequestIdFilter`（`traceId` 贯穿）；⑧ **时间语义与展示时区**：`PlatformConfig.DEFAULT_DISPLAY_ZONE` / `displayZone()` 下发前端，数据侧仍全 UTC；⑨ 此前 2026-12-09 校正入湖契约（只读外部落地目录、`fixture-source` 测试替身、schema 契约自动 `ADD COLUMNS`、回填幂等键）、2026-12-07 校准查询字符预算、取消语义、批作业计数/可恢复终态、审计异步化与格式门禁。

---

## 1. 系统概述

### 1.1 系统定位与职责

lakehouse-demo 是一个**湖仓一体（Lakehouse）脚手架**：用 Spark 做批处理、Iceberg 做存储与表格式层、Trino 做即席查询，外层再包一个 Spring Boot 4 服务层把「查」和「跑」包装成 HTTP，并自带一个 Vue 3 控制台。目标是三条命令在本地跑通、不装 Hadoop/Docker 也能用；接集群时只改 3 项配置。〔FACT｜README.md〕

系统承担六类职责：

| 职责 | 承载模块 | 一句话 |
|---|---|---|
| 数据入湖与分层加工 | `spark-batch` + `platform-common` | 把上游落地文件洗成 bronze（ODS）→ silver（DWD）→ gold（ADS）三层 Iceberg 表，并做去重、演进、维护；入湖/转换按逻辑日与运行类型记账 |
| 即席查询与指标口径 | `lake-adhoc`（官方 trino-jdbc 薄封装 + `SqlParams` 预处理）+ `lake-service` 查询链路 | 让调用方通过 SQL 或语义指标查询湖表，默认只读、带配额、带对外错误码契约 |
| 作业编排与运行控制 | `lake-service` 批作业链路 | 把 13 个已注册作业（+`all`；`verify-sql`/`restore-verify`/`audit-retention` 在页面标 `cliOnly` 置灰、需 CLI 专用参数）包装成可触发、可排队、可跟踪、可取消、可恢复的 HTTP 作业，带逻辑日/运行类型归因、依赖门、就绪门与管道互斥租约 |
| 数据到达与处理监控 | `spark-batch` 的 `readiness` / `readiness-scan` + `lake-service` `PipelineCalendarService` | 以业务日 × 层派生看板：落地库存（字节/到达时刻）来自 `ops.data_readiness`，DWD/ADS 首次完成与每次写入归属来自 `ops.layer_writes`，对账/延迟/DQ 缺口按日汇总 |
| 数据治理与审计 | `platform-common` 治理/质量/审计定义 + `spark-batch` 质量/保留/审计清理作业 + `lake-service` 治理/审计链路 | 资产目录、敏感分级与脱敏视图、写入级血缘、12 项数据质量与趋势/owner 告警、保留审计、集中审计事件哈希链、原文保险箱与审计保留期清理 |
| 运行保障与人机交互 | `lake-ui` + `bin/backup.sh` / `restore.sh` / `restore-verify` | 8 个路由页 + 登录页；冷备份 / 恢复 / 恢复后只读校验 / 破坏性操作防门（审批 + 新鲜备份门） |

### 1.2 系统上下文图（C4-style）

```mermaid
graph LR
    subgraph 外部上游
        RAW["外部上游落地文件<br/>platform.ingest.source.uri/dt=*/ (Parquet)<br/>本地无上游时：data/fixtures/orders（测试替身）"]
    end
    subgraph 人类用户
        USER["浏览器用户 / API 调用方"]
    end
    subgraph 本系统 lakehouse-demo
        BATCH["spark-batch<br/>13 个注册 LakeJob + CLI 夹具生成器（写侧）<br/>含 readiness/scan/审计清理/恢复校验"]
        SERVICE["lake-service<br/>Spring Boot 4 服务层<br/>查询/编排/治理/审计/管道日历"]
        UI["lake-ui<br/>Vue 3 控制台（8 页 + 登录）"]
        COMMON["platform-common<br/>纯定义层（配置/DDL/SQL/指标/治理/质量/审计哈希）"]
        ADHOC["lake-adhoc<br/>官方 trino-jdbc 薄封装 + 视图 CLI"]
    end
    subgraph 存储与外部依赖
        ICE["Iceberg 表格式层<br/>bronze/silver/gold + ops×7<br/>本地 warehouse / MinIO(S3)"]
        TRINO["Trino Coordinator<br/>查询引擎 + 脱敏视图"]
        PG[("Postgres lake_batch / lake_audit<br/>运行态 + 日志 + 配额 + 审计事件链 + 原文保险箱")]
        HMS["Hive Metastore<br/>（集群模式元数据）"]
        BAK[("备份产物<br/>manifest + pg dump + warehouse 副本")]
    end
    subgraph 运维与外部接入
        SCHED["Airflow / DolphinScheduler<br/>外部调度器（含 readiness Sensor）"]
        GW["网关 / IdP<br/>（external 模式认证）"]
        OBS["Prometheus + Grafana / Alertmanager<br/>SLI/SLO + 湖表/治理/owner 告警"]
    end

    RAW -->|"只读 dt= 目录"| BATCH
    BATCH -.->|"fixture-source 仅在 CLI 显式生成测试替身"| RAW
    BATCH -->|"INSERT / MERGE / OVERWRITE / DELETE"| ICE
    COMMON -.->|"DDL/SQL/指标/治理/质量/审计定义"| BATCH
    COMMON -.->|"配置/指标/作业元数据"| SERVICE
    COMMON -.->|"配置 + SqlParams 预处理 ${var}"| ADHOC
    UI -->|"HTTP / SSE"| SERVICE
    USER --> UI
    GW -->|"注入身份头 + 共享密钥"| SERVICE
    SCHED -->|"bin/scheduled-batch.sh → REST"| SERVICE
    OBS -->|"抓取 /actuator/prometheus"| SERVICE
    SERVICE -->|"运行态/日志/配额/审计事件/管道租约"| PG
    SERVICE -->|"JDBC"| TRINO
    ADHOC -->|"官方 trino-jdbc"| TRINO
    TRINO -->|"读 Iceberg + 脱敏视图"| ICE
    TRINO -.->|"HMS catalog"| HMS
    BATCH -->|"run_id→snapshot_id 血缘/质量/就绪/层写入账"| ICE
    BATCH -->|"audit-retention 直连（维护账号）"| PG
    BAK -.->|"备份/恢复（bin/backup.sh · bin/restore.sh）"| ICE
    BAK -.-> PG
    BATCH -->|"restore-verify 对比 manifest 与 live"| BAK
```

**关键外部边界**：① 上游落地文件由外部负责，`IngestJob` 只读不造数；本地无上游时用 CLI 专用的 `fixture-source` 生成「显式契约夹具」（测试替身，需 `fixture` 模式 + `--allow-fixture`，生产不启用）；② Trino 是查询侧唯一入口，Spark 是写入侧主力；③ Postgres 只服务 lake-service 的运行态/审计/配额，不是湖仓数据的一部分，但 `audit-retention` 作业会以独立维护账号直连 `lake_audit.events` 做保留期清理（唯一合法删审计路径）；④ 外部调度器/网关/监控都只通过服务层接口接入，不直接碰湖表或运行态库；⑤ 备份系统只读写备份目标、Postgres dump 与 Iceberg 仓库，恢复后由 `restore-verify` 做只读校验。〔FACT｜IngestJob.java〕〔FACT｜FixtureSourceJob.java〕〔FACT｜RunStateStore.java〕〔FACT｜AuditRetentionJob.java〕〔FACT｜RestoreVerifyJob.java〕

### 1.3 技术栈摘要

| 组件 | 版本 | 角色 |
|---|---|---|
| JDK | 17（批处理字节码）/ 21（服务层） | Spark 4.1 要求 Java 17+，服务层用 21 |
| Spark | 4.1.4 (Scala 2.13) | 批处理；`CollectionConverters` 已原生，无需 compat |
| Iceberg | 1.11.0 | 表格式层，format-version=2，CoW |
| Trino | 476 | 即席查询（官方 JDBC） |
| Spring Boot | 4.2.0 | WebFlux + Actuator（Reactor Netty）、spring-jdbc |
| Vue | 3.5 + Vite 7 | 控制台，构建产物进 `static/ui/` |
| 存储 | Hive Metastore（元数据）+ MinIO/S3（数据文件） | 由 `platform.catalog.type=hive` + `platform.warehouse=s3a://...` 决定 |
| 运行态库 | Postgres | `lake_batch.*`（运行态/日志/配额/租约/管道锁）与 `lake_audit.*`（审计事件 `events` + 原文保险箱 `query_text`） |
| 监控 | Micrometer 1.18.0 + Prometheus 2.54.1 + Grafana 11.6.0 + Alertmanager 模板 | `/actuator/prometheus` + 可选 `monitoring` profile；告警按 owner 路由 |
| 外部调度 | Airflow 2+ / DolphinScheduler / crontab | 经 REST 触发，不直连 Spark；DAG 含 readiness Sensor、inventory、backfill、maintain |
| 存储清理 | bucket lifecycle + `remove_orphan_files` + `RetentionJob` | S3/MinIO 孤儿文件与按保留天数的分区删除；破坏性清理须审批 + 新鲜备份门 |
| 备份恢复 | `bin/backup.sh` + `bin/backup-manifest.py` + `bin/restore.sh` + `restore-verify` | 同批次冷备份 / 恢复后只读校验（退出码 4 阻断） |

〔FACT｜README.md〕〔FACT｜pom.xml〕〔FACT｜infra/docker-compose.yml〕

> Spark 4.1 / Iceberg 1.11 兼容性开关注入在 `sparkConf()`：`spark.sql.ansi.enabled=false`、`spark.sql.legacy.parameterSubstitution.constantsOnly=true`（SPARK-59672 的 `?` 参数绑定兜底）、关闭 s3a Magic Committer、UTC 时区。不要删除。〔FACT｜PlatformConfig.java〕

### 1.4 仓库目录结构（第一级）

> 只列第一级目录，说清各自职责。是否入库以 `.gitignore` 为准。〔FACT｜.gitignore〕

| 目录 | 做什么的 | 入库 |
|---|---|---|
| `platform-common/` | **公共定义层**：归一化配置、11 个 DDL 模板（2 建库 + 10 建表：3 业务表 + 7 张 ops 表含 readiness/layer_writes）+ 2 个表属性片段、4 个脱敏视图模板、3 条转换 SQL（含按日删 gold）、2 条入湖 SQL（INSERT + `source_dt` 入湖账）、V1–V13 迁移模板、12 条质量 SQL、指标目录、作业元数据与运行语义（`LakeJobs`/`RunSemantics`/`RunKind`/`FailureClass`）、治理/脱敏/血缘/质量目录、管道限制、审计链哈希、`SqlParams` 预处理。零框架依赖。 | ✅ |
| `lake-adhoc/` | **即席查询薄封装**：`SqlParams` 预处理 + 官方 `trino-jdbc` 执行 + `TableFormatter` 表格输出；`TrinoViews` 在纯 Trino 环境建脱敏视图。 | ✅ |
| `spark-batch/` | **批处理写侧**：13 个注册作业（init / ingest / transform / evolve / maintain / show / quality / retention / readiness / readiness-scan 为页面可触发主链路；verify-sql / restore-verify / audit-retention 在 `METAS` 标 `cliOnly`），外加 CLI 专用 `FixtureSourceJob`（显式契约夹具，测试替身，不进服务白名单）。旁路组件：`IngestSourceGuard` / `IngestSchemaGuard` / `BackupFreshnessGuard` / `BackupManifest` / `LineageWriter` / `LayerWriteRecordWriter` / `RunRecordWriter` / `SparkSnapshots`。 | ✅ |
| `lake-service/` | **服务层**：Spring Boot 4 应用，查询/语义/批作业/审计/治理 REST + SSE，内置 Vue 控制台静态资源与状态库 DDL。 | ✅ |
| `lake-ui/` | **控制台前端**：Vue 3 + Vite 源码（8 个路由页：查询台 / 表浏览 / 批作业 / 指标语义 / 审计 / 到达与处理 / 数据治理 / 配置 + 登录页），构建产物写进 `lake-service` 的 `static/ui/`。 | ✅（源码）/ ❌（产物） |
| `bin/` | **便捷脚本（20+ 个）**：构建（build/test/build-ui）、本地工具（dev-batch/lake-service/trino-query/init-views）、验证（smoke/security-smoke/audit-verify/audit-append-only-check/load-test）、调度（scheduled-batch/submit-batch）、备份恢复（backup/restore/backup-manifest.py/install-backup-tools）、运维（infra/stack/storage-lifecycle/install-docker）；分类见 §1.5。 | ✅ |
| `.github/workflows/` | **CI 与安全门禁**：ci（构建/单测/前端/脚本静态校验 + 主分支 E2E）、codeql、dependency-review；CodeQL 排除测试源码。 | ✅ |
| `scheduler/` | **外部调度接入示例**：Airflow DAG（每日 readiness→ingest→transform→quality→publish / 单独 maintain / 历史回填 / 库存扫描）、DolphinScheduler 入口。 | ✅ |
| `conf/` | **配置**：`platform.properties.example`（模板，含入湖/就绪/管道/备份/维护段）、`platform.fixture.properties`（本地夹具契约）、`platform.restore.properties.example`（恢复环境模板）、本地 `platform.properties` / `platform.restore.properties`（含密钥，不提交）、`platform.stack.properties`（stack.sh 生成，不提交）。 | 模板 ✅ / 本地 ❌ |
| `sql/` | **即席查询脚本**：`sql/adhoc/*.sql`，可直接交 Trino，也可经方言适配用 Spark 校验。 | ✅ |
| `infra/` | **基础设施编排**：Docker Compose（Postgres + MinIO + HMS + Trino）、全栈 override、监控 profile、安全模板、存储生命周期规则。 | ✅ |
| `docs/` | **项目文档**：本 HLD（`docs/lakehouse-demo/`）与 `ARCHITECTURE.md` / `CODING_STANDARDS.md` / `GLOSSARY.md` / `NAMING.md` / `OBSERVABILITY.md` / `SECURITY.md` / `CONCURRENCY.md` / `STORAGE.md` / `ERROR_CODES.md` / `TIME_SEMANTICS.md` / `INGEST_CONTRACT.md` / `BACKUP_RESTORE.md` / `PIPELINE_CALENDAR_DESIGN.md` / `REACTIVE.md` / `QUERY_ENGINE_SELECTION.md` 与 `gap/PRODUCTION_GAP.md` + G01–G04/G07 设计稿、`drills/` 演练记录。 | ✅ |
| `config/` | **静态门禁配置**：Checkstyle 命名规则（`naming.xml` / `naming-suppressions.xml`）与格式规则（`formatting.xml` / `formatting-suppressions.xml`），均绑定 `mvn validate`。 | ✅ |
| `warehouse/` / `lake-backup/` | **本地数据与备份根**：Iceberg 本地存储 `warehouse/<database>.db/<table>/metadata\|data/`（集群模式走 `s3a://lake/warehouse`）；`lake-backup/` 为本地演练备份目标（演练用）。 | ❌ |
| `data/` | **本地显式契约夹具**：`data/fixtures/orders/dt=*/` 的 Parquet，由 CLI 专用 `fixture-source` 生成（测试替身，非生产数据）；生产 `ingest` 只读外部 `platform.ingest.source.uri`。 | ❌ |
| `logs/` | **运行日志**：`audit.log`、批作业 `batch/`、`lake-service.log`。 | ❌ |
| `spark-warehouse/` | Spark SQL 默认本地临时仓库，当前为空。 | ❌ |
| `.mvn/` | `jvm.config`：JDK 17+ 反射所需 `--add-opens`。 | ✅ |
| `.idea/` / `.workbuddy/` / `.Trash-0/` | IDE 与工具残留，与项目本身无关。 | ❌ |

根目录文件：`pom.xml`（Maven reactor 入口，4 个模块）、`README.md`、`AGENTS.md`、`CONTRIBUTING.md`、`lombok.config`、`.gitignore`、`.dockerignore`、`.editorconfig`。

### 1.5 脚本与工具清单（按用途分类）

`bin/` 下 20+ 个脚本/工具按「谁用、什么时候用」分成 8 类：〔FACT｜bin/README.md〕

#### 1.5.1 构建与打包（改代码后跑一次）

| 脚本 | 作用 | 前置 / 产出 |
|---|---|---|
| `bin/build.sh` | 全量构建 reactor：前端 → 4 个模块 jar → 预生成 `spark-batch`/`lake-adhoc` 两个 classpath | JDK 21；支持 `-DskipTests`、`-pl <module> -am`〔FACT｜bin/build.sh〕 |
| `bin/build-ui.sh` | 只构建 Vue 控制台，产物写进 `lake-service/src/main/resources/static/ui` | Node 18+；`--clean` 先重装 `node_modules` |
| `bin/test.sh` | 单模块跑测试（自动补 `-am`，`-Dtest` 时补 `failIfNoSpecifiedTests=false`） | 见 `AGENTS.md`「修改前的校验思路」 |

#### 1.5.2 本地开发运行（人直接跑）

| 脚本 | 作用 | 说明 |
|---|---|---|
| `bin/dev-batch.sh` | 用预构建 classpath 起 Spark 作业：`--job all/init/ingest/transform/evolve/quality/maintain/retention/show/verify-sql/readiness/readiness-scan/audit-retention/restore-verify`；本地夹具生成用 `--job fixture-source --conf conf/platform.fixture.properties` | 必须先 `bin/build.sh`；CLI 直跑自动 `tee` 到 `logs/batch/{runId}.log`；`--job maintain` 默认只 `--compact`，`--cleanup` / `retention --execute` / `audit-retention --execute` 需 `--approval`（前两者还过新鲜备份门，退出码 4） |
| `bin/lake-service.sh` | 服务层 `build / run / start / stop` | 默认 8088；后台日志 `logs/lake-service.out`；需要 JDK 21 |

#### 1.5.3 环境与全栈（运维）

| 脚本 | 作用 | 说明 |
|---|---|---|
| `bin/infra.sh` | 起停本地 infra：`up [trino\|tools\|monitoring\|all]`、`core`、`stop`、`restart`、`down`、`clean`、`ps`、`logs`、`doctor`、`psql` | 只管 Docker 容器，默认只起 Postgres + MinIO〔FACT｜bin/infra.sh〕 |
| `bin/install-docker.sh` | 一次性安装 Docker Engine + Compose v2 + buildx | Ubuntu 22.04/24.04、Debian 12 |
| `bin/stack.sh` | 一键全栈：infra + 宿主机批处理 + 容器化 `lake-service`；子命令 `up/down/clean/smoke/batch/logs/ps/build` | 容器内关闭批作业（`LAKE_BATCH_ENABLED=false`），生成 `conf/platform.stack.properties` 不覆盖本地配置 |

#### 1.5.4 验证与质量（CI / 发布前）

| 脚本 | 作用 | 说明 |
|---|---|---|
| `bin/smoke.sh` | 端到端冒烟：健康/鉴权/查询/SSE/语义/批作业/审计/治理/管道日历/只读守卫/指标抓取 | 失败非零退出，`SMOKE_BATCH=0` 跳过批作业；以脚本实际为准 |
| `bin/security-smoke.sh` | G04 安全冒烟：认证头契约 / 可信代理 / 角色允许列表 / 审计分页与链校验权限 / 限速 | external 模式加 `SMOKE_SHARED_SECRET`，可选 `SMOKE_TRUSTED_PROXY=1`、`SMOKE_RATE_LIMIT=1`；失败非零退出 |
| `bin/audit-verify.sh` | 调 `GET /api/audit/verify` 校验审计哈希链；断链退出码 4 并打印断点 seq | 需 AUDITOR（external 加 `AUDIT_SHARED_SECRET`/`AUDIT_USER`）；不自动修链 |
| `bin/audit-append-only-check.sh` | G04.7 审计只追加验收：以 `lake_audit_app` 尝试改历史被数据库拒绝 | 先 `bin/infra.sh audit-roles`；不通过退出 4 |
| `bin/load-test.sh` | 可选压测：`quota` 直连 Postgres 测分片配额、`http` 打查询入口看 429 | 不进 CI；资源在 `bin/load-test/`，`quota` 模式默认清空配额表，别在共享状态库上跑〔FACT｜bin/README.md〕 |

#### 1.5.5 查询与分析（人 / 脚本直接读湖表）

| 脚本 | 作用 | 说明 |
|---|---|---|
| `bin/trino-query.sh` | 即席查询 CLI：`--sql` / `--sql-file` / `--params` / `--stats` / `--list` / `--explain` / `--print-only` / `--limit`，另有 `--server` / `--url` / `--user` / `--timeout` / `--fail-fast` | `java -cp` 直起 `lake-adhoc`，无鉴权/配额/审计，面向运维与本地脚本〔FACT｜TrinoQuery.java〕 |
| `bin/init-views.sh` | 在 Trino 侧创建/刷新 4 张脱敏视图（`com.demo.lake.adhoc.TrinoViews`） | 与 `LakeViewDdl` 共用 `sql/view/` 模板；依赖 `bin/build.sh` 产物 |

`sql/adhoc/*.sql` 是查询资产，不是可执行工具；`@trino-only` 语句由 `verify-sql` 跳过。

#### 1.5.6 调度与集群集成（机器调用）

| 脚本 / 文件 | 作用 | 说明 |
|---|---|---|
| `bin/scheduled-batch.sh` | 调度器 → `POST /api/batch/{job}`，业务写入作业按 `(job, 逻辑日期, run_kind)` 生成幂等键，只读/审计作业每次新运行；支持 `--no-wait` / `--poll` / `--dry-run` | 退出码 0 成功 / 1 MANUAL / 2 参数错误 / 3 RETRYABLE / 4 BLOCKING〔FACT｜bin/scheduled-batch.sh〕〔FACT｜FailureClass.java〕 |
| `bin/submit-batch.sh` | 直接 `spark-submit` 到已有 YARN / K8s / standalone 集群 | 绕过 lake-service |
| `scheduler/airflow/dag_lakehouse_daily.py` | 每日 `readiness (Sensor) → ingest → transform → quality → publish(show)` DAG | 调 `scheduled-batch.sh`；未就绪时 Sensor 重触 readiness；只有退出码 3 重试 |
| `scheduler/airflow/dag_lakehouse_inventory.py` | `readiness-scan` 定时库存扫描（默认 92 天窗口） | 页面 LANDING 矩阵的物化入口 |
| `scheduler/airflow/dag_lakehouse_backfill.py` | 历史回填 DAG（按逻辑日 `run_kind=backfill`） | 走服务提交与回填并发闸门 |
| `scheduler/airflow/dag_lakehouse_maintain.py` | `maintain` 单独定时 DAG | 避免和写入抢资源；默认安全压缩 |
| `scheduler/dolphinscheduler/run_lake_job.sh` | DolphinScheduler SHELL 任务入口 | 参数：作业名 + 业务日期 |

#### 1.5.7 存储治理（对象存储管理员）

| 脚本 | 作用 | 说明 |
|---|---|---|
| `bin/storage-lifecycle.sh` | 把 `infra/storage/lifecycle.json` 应用到 S3 / MinIO bucket | 需要 AWS CLI v2；`--dry-run` 只打印 |

#### 1.5.8 备份、恢复与演练（G03）

| 脚本 / 文件 | 作用 | 说明 |
|---|---|---|
| `bin/backup.sh` | 冷备份：暂停门（无 QUEUED/RUNNING）→ manifest → `pg_dump -Fc` → 对象同步（不带 `--delete`）→ sha256 → 原子发布 `latest.json` | `--scope full\|metadata`、`--dry-run`、`--target`；高频元数据点落 `metadata-<ts>/` |
| `bin/restore.sh` | 恢复：同批次冷备份校验 → `pg_restore` → warehouse 回拷 → 状态重置 SQL（`60_restore_reset.sql`）→ 只读启动配置 | 写目标必须 `--confirm`；跨批次直接拒绝（退出码 4） |
| `bin/backup-manifest.py` | 生成 manifest（只读 Trino 元数据；`schema_hash` 规范化与 `RestoreVerifyJob` 逐字节一致） | 被 `backup.sh` 调用；备份机只需 bash/pg 客户端/aws/sha256sum/python3 |
| `bin/install-backup-tools.sh` | 一次性安装备份所需客户端工具 | 备份机初始化 |
| `docs/drills/` | 恢复演练记录目录（模板 `docs/drills/README.md`） | 演练结果人工落档 |

**怎么记**：`build*` / `test` 是构建期工具；`dev-batch` / `lake-service` / `trino-query` / `init-views` 是给人用的本地工具；`infra` / `stack` / `storage-lifecycle` / `backup` / `restore` 是运维工具；`smoke` / `security-smoke` / `audit-verify` / `audit-append-only-check` 是 CI 与发布检查；`scheduled-batch` / `submit-batch` / `scheduler/*` 是机器接口。

---

## 2. 架构总览

### 2.1 架构风格

系统采用**分层 + 旁路编排**的混合风格：

- **写侧（批处理）**：以 `platform-common` 为纯定义内核，`spark-batch` 为执行器，围绕 Iceberg 三层表构建一条 ETL 流水线，并在每个作业后旁路写血缘/质量/审计。
- **读侧（服务）**：WebFlux 响应式服务层，查询走 Trino、编排走子进程或 K8s Job，所有阻塞 IO offload 到虚拟线程。
- **旁路记账**：运行态写 Postgres、历史/治理归档写湖表，二者通过 runId 对齐、通过对账互相恢复。
- **治理**：静态治理目录（资产/敏感级别/保留天数/SLA）+ SQL 注释里的血缘声明 + 运行期落表证据（质量/血缘/保留/就绪/写入账本），服务层统一以只读 API 暴露；破坏性操作有审批与备份新鲜度门。
- **到达与处理监控**：不建第四份进度表，由 `ops.data_readiness`（落地库存/就绪闸门）+ `ops.batch_runs` / `ops.dq_results` + `ops.layer_writes`（DWD/ADS 写入账本）按业务日 × 层派生，短 TTL 缓存、不落库。
- **审计与安全**：集中审计事件写 `lake_audit.events`（哈希链 + 分页 + 链校验），本机 `audit.log` 与内存环形缓冲降级兜底；对外错误码是契约（`ErrorCode` 枚举 + `traceId`）。
- **前端**：单页应用与接口同源托管，hash 路由，长任务用 SSE；展示时区由 `/api/config` 下发，数据口径仍全 UTC。

### 2.2 分层架构图

```mermaid
graph TD
    subgraph L4["交互层"]
        UI["lake-ui (Vue 3)<br/>8 页 + 登录"]
        ADHOC["lake-adhoc<br/>官方 trino-jdbc 薄封装 + TrinoViews"]
        SCHED["外部调度器<br/>Airflow / DolphinScheduler"]
        OBS["监控栈<br/>Prometheus / Grafana / Alertmanager"]
    end
    subgraph L3["服务层 (lake-service, JDK21 / WebFlux)"]
        CTRL["Controller 层<br/>Query/Semantic/Batch/Pipeline/Audit/Governance/Auth/Errors"]
        CROSS["横切: 鉴权(local/external+限速+可信代理) / 配额 / 审计 / 指标 / 访问日志 / traceId / 安全头"]
        DOMAIN["领域服务<br/>QueryService / QueryQuotaService / BatchJobService / JobDispatcher / BatchWatcher / ReadinessService / PipelineCalendarService"]
        GOV["治理服务<br/>GovernanceService / DqResultService(+trend+owner) / LineageService / RetentionAuditService"]
        INFRA["基础设施<br/>Hikari(Trino/PG) / spring-jdbc / Scheduler / AuditEventStore+Writer / AuditChainService / AuditTextStore / AuditBuffer"]
    end
    subgraph L2["执行层"]
        SPARK["spark-batch (JDK 17)<br/>13 个注册 LakeJob + CLI 夹具生成器<br/>LineageWriter / LayerWriteRecordWriter / BackupFreshnessGuard"]
    end
    subgraph L1["定义层"]
        COMMON["platform-common<br/>Config / DDL(V1-V13) / SQL / 指标 / 治理 / 质量 / 审计哈希 / 作业元数据 / RunSemantics / SqlParams"]
    end
    subgraph STORE["存储层"]
        ICE["Iceberg bronze/silver/gold + ops×7"]
        TRINO["Trino + 4 张脱敏视图"]
        PG[("Postgres lake_batch / lake_audit")]
    end

    UI --> CTRL
    SCHED -->|"REST + Idempotency-Key"| CTRL
    OBS -->|"scrape"| CTRL
    COMMON -.->|"SqlParams ${var} 预处理"| ADHOC
    ADHOC --> TRINO
    CTRL --> CROSS --> DOMAIN --> INFRA
    CTRL --> GOV --> INFRA
    DOMAIN --> SPARK
    DOMAIN --> TRINO
    DOMAIN --> PG
    GOV --> TRINO
    SPARK --> ICE
    INFRA --> TRINO
    L2 -.依赖.-> L1
    L3 -.依赖.-> L1
    CTRL -.-> L1
```

`platform-common` 是唯一被三层共同依赖的模块，且自身不依赖 Spark/Spring/Trino（pom 只有 lombok/slf4j/junit），因此是「纯定义层」。〔FACT｜platform-common/pom.xml〕

### 2.3 全局数据流总图（核心）

下图是全文骨架——所有功能的数据流归到八条主干：

```mermaid
flowchart LR
    CFG["配置源<br/>platform-defaults → conf/platform.properties → LAKE_* → -D"] -->|"PlatformConfig"| PC["配置对象"]
    PC -->|"sparkConf()"| SS["SparkSession"]
    PC -->|"trinoJdbcUrl()"| DS["Hikari 连接池"]

    FIX["fixture-source<br/>CLI 测试替身"] -.->|"仅本地/CI 显式生成"| RAW["外部落地 Parquet<br/>platform.ingest.source.uri/dt=*<br/>（本地默认 data/fixtures/orders）"]
    RAW -->|"① 只读 dt 窗口"| ING["IngestJob"]
    ING -->|"② INSERT 追加"| BRONZE[("bronze_orders<br/>ODS")]
    BRONZE -->|"③ MERGE 去重"| SILVER[("silver_orders<br/>DWD")]
    SILVER -->|"④ INSERT OVERWRITE 聚合"| GOLD[("gold_daily_revenue<br/>ADS")]

    GOLD -->|"Trino 读"| Q["查询链路<br/>SQL / 语义指标 / 脱敏采样"]
    Q -->|"SSE meta/rows/done"| UI["Vue 控制台"]
    Q -.->|"审计链+指纹+保险箱"| AUDIT["lake_audit.events 哈希链 + audit.log + Postgres query_text"]

    UI -->|"POST /api/batch/{job}<br/>logicalDate · runKind · Idempotency-Key"| SUB["提交：白名单/幂等/依赖门/就绪门 → QUEUED"]
    SUB -->|"Postgres"| RS[("lake_batch.batch_runs<br/>运行态 + batch_pipeline_locks")]
    RS -->|"Dispatcher 认领<br/>计数闸门+管道租约+回填上限"| EXEC["子进程 BatchApp / K8s Job"]
    EXEC -->|"BATCH_RUN_ID + LOGICAL_DATE/RUN_KIND 注入"| SPARK["spark-batch"]
    EXEC -->|"日志尾部"| LOG[("lake_batch.batch_log_lines")]
    SPARK -->|"终态 + failure_class + 血缘 + 层写入账"| OPS[("ops.batch_runs / lineage_runs / layer_writes")]
    RS -.->|"对账恢复 + 可恢复终态覆盖"| OPS

    GOV["治理作业<br/>quality / retention / readiness / readiness-scan / audit-retention"] -->|"检查/就绪/保留/审计清理"| GOPS[("ops.dq_results / data_readiness / retention_audit<br/>lake_audit.events")]
    GOPS -->|"Trino 读（audit-retention 除外）"| GV["GET /api/governance/* · /api/pipeline/* · /api/audit/*<br/>治理页 / 管道日历 / 审计页 / Prometheus 告警"]

    BAK["bin/backup.sh → 备份产物 manifest"] -->|"恢复 bin/restore.sh → 60_restore_reset.sql"| PG
    BAK -->|"restore-verify 只读对比"| ICE
    GATE["--approval + 新鲜备份门"] -->|"maintain --cleanup / retention --execute"| GOV
```

**八条主干**：① 配置流；② 数据入湖流；③ 分层加工流；④ 查询流；⑤ 作业编排流；⑥ 治理/质量/血缘流；⑦ 到达与处理监控流；⑧ 审计/备份恢复流。下文第 4 章逐一展开。

### 2.4 请求处理主链路（服务层）

```mermaid
sequenceDiagram
    participant C as 客户端(UI/API)
    participant W as WebAccessLogFilter
    participant A as ApiAuthWebFilter
    participant Ctl as Controller
    participant S as QueryService (虚拟线程)
    participant Q as QueryQuotaService
    participant T as Trino

    participant R as RequestIdFilter
    participant H as SecurityHeadersFilter
    participant W as WebAccessLogFilter
    participant A as ApiAuthWebFilter
    participant Ctl as Controller
    participant S as QueryService (虚拟线程)
    participant Q as QueryQuotaService
    participant T as Trino

    C->>H: HTTP 请求
    H->>R: 安全响应头（CSP 等）
    R->>W: 写入 X-Request-Id / MDC traceId
    W->>A: 计时开始
    A->>A: Basic / 网关注入头（共享密钥+可信代理+角色白名单）→ ApiPrincipal；失败限速
    A->>Ctl: 挂载 principal 后放行
    Ctl->>S: queryWithQuota(actor, sql, maxRows)
    S->>Q: acquire(actor) 分片并发名额 + 60s 滑动窗口
    alt 配额不足
        Q-->>Ctl: QueryQuotaExceededException → 429 (ApiErrorWriter + Retry-After)
    else 拿到名额
        S->>S: SqlGuard 只读校验（allowWrites 可显式放行）
        S->>T: JDBC 执行(setQueryTimeout)
        T-->>S: ResultSet
        S->>S: 转 Column+行，maxRows + 字符预算双重截断
        S-->>Ctl: QueryResult / SSE 流
        Ctl->>Ctl: metrics + 审计(指纹+保险箱；取消记 cancelled)
        Ctl-->>C: JSON / SSE meta→rows→done
    end
    Note over S,Q: usingWhen 保证名额归还；LISTEN 阻塞等通知(100ms 超时)，丢失通知靠序号补偿，失败退化 300ms 轮询
    W->>W: doFinally 记录整段耗时(SSE 为全流时长) + 统一错误体带 traceId
```

所有阻塞点（Hikari 取连接、`rs.next()`、子进程等待）均 `subscribeOn(blocking)` 到虚拟线程，Netty 事件循环只负责编排与订阅。〔FACT｜LakeConfiguration.java〕〔FACT｜QueryService.java〕

---

## 3. 模块划分

### 3.1 platform-common —— 公共定义层

- **职责**：产出「配置对象、表 DDL、SQL 模板、指标定义、治理/质量/血缘/脱敏目录、作业元数据与运行语义、审计链哈希、runId」，自身不搬运数据。〔FACT｜platform-common/pom.xml〕
- **对外接口（数据视角）**：
  - 输入：配置文件 / 环境变量 / JVM 参数；输出：`PlatformConfig` 对象（含 `displayZone()` 展示时区、`sparkConf()`、`trinoJdbcUrl()`、备份/就绪/维护配置读取）。〔FACT｜PlatformConfig.java〕
  - 输入：`PlatformConfig`；输出：2 条建库 + 10 条建表 DDL（3 业务表 + 7 张 ops 表：`batch_runs` / `dq_results` / `lineage_runs` / `retention_audit` / `data_readiness` / `layer_progress` / `layer_writes`）、2 个表属性片段、4 条脱敏视图模板、3 条转换 SQL（`bronze_to_silver` / `silver_to_gold` / `delete_gold_day`）、2 条入湖 SQL（INSERT + `source_dt` 入湖账）、V1–V13 迁移模板与列片段、12 条质量 SQL、5 个语义指标、作业清单与 `RunSemantics` / `RunKind` / `FailureClass` / `BatchRunStatus`、`AuditChainHash`（审计 canonical 序列化 + SHA-256）。（SQL 文本全部来自外置模板，`SqlResources.all()` 遍历守卫）〔FACT｜LakeTables.java〕〔FACT｜SqlResources.java〕〔FACT｜IngestSql.java〕〔FACT｜QualityChecks.java〕
- **依赖**：仅 lombok / slf4j / junit，零框架依赖。
- **关键约束**：指标目录是**编译期硬编码**（`SemanticCatalog.METRICS`，5 个指标），新增指标需改代码重新构建；治理资产定义同样编译期硬编码（`GovernanceCatalog.ASSETS`）；质量检查项、级别、scope、回看天数与阈值只在 `QualityChecks` 登记，模板用 `${threshold}` 渲染（`QualityContractGuardTest` 守卫）。〔FACT｜SemanticCatalog.java〕〔FACT｜QualityChecks.java〕

### 3.2 spark-batch —— 批处理写侧

- **职责**：跑 DDL、入湖、去重加工、质量检查、schema 演进、表维护（安全压缩 / 破坏性清理分档）、保留治理、数据就绪与库存扫描、巡检、SQL 校验、审计保留期清理、恢复校验；每次运行终态归档到湖表，同时写写入级血缘、DWD/ADS 写入账本、质量/就绪/保留证据。〔FACT｜BatchApp.java〕
- **对外接口**：`BatchApp` 命令行入口（`--job` / `--days` / `--logical-date` / `--run-id` / `--inject-faults` / `--inject-missing-rows` / `--execute` / `--approval` / `--retention-days` / `--compact` / `--cleanup` / `--manifest` …）；内部统一 `LakeJob.run(SparkSession, PlatformConfig, Args)`。退出码契约：0 成功 / 3 `RetryableJobException`（RETRYABLE）/ 4 `BlockingJobException`（BLOCKING，含审批与备份门阻断）/ 其余非 0 → MANUAL。〔FACT｜BatchApp.java〕〔FACT｜LakeJob.java〕〔FACT｜FailureClass.java〕
- **依赖**：`platform-common`（配置/DDL/SQL/作业名/运行语义/治理与质量目录/审计哈希）。
- **关键约束**：13 个已注册作业复用同一个 SparkSession（`all` 是组合入口）；`fixture-source` 是 CLI 专用测试替身，不进 `all` 与服务白名单；`verify-sql` / `restore-verify` / `audit-retention` 在 `LakeJobs.METAS` 标 `cliOnly`（页面置灰，默认 `allowedJobs` 含全部 `CHOICES`，真正调用需 CLI 专用参数）；记账（终态 + 血缘/层写入账）必须在 `spark.stop()` 之前完成；`--job all` = init → ingest → transform → [evolve] → quality → maintain（仅 `--compact`）→ show；`readiness-scan` / `audit-retention` / `restore-verify` / `retention` 不进 `all`。〔FACT｜BatchApp.java〕〔FACT｜LakeJobs.java〕

### 3.3 lake-adhoc —— 即席查询薄封装

即席查询以 **`lake-adhoc` 模块**承载：协议层完全用**官方 `trino-jdbc` 驱动**（与 lake-service 查询链路同一套官方 client），项目只保留 `${var}` 参数化业务约定、表格显示层和视图建表 CLI。原 `trino-adhoc` 已删除。〔FACT｜pom.xml〕〔FACT｜SqlParams.java〕

- **职责**：一次 JVM 内完成「`SqlParams` 预处理 → 官方 `trino-jdbc` 执行 → `TableFormatter` 表格输出」；`TrinoViews` 负责在 Trino 侧建脱敏视图。〔FACT｜TrinoQuery.java〕
- **对外接口**：`bin/trino-query.sh --sql-file/--sql/--list/--params/--explain/--print-only/--stats/--limit/--server/--url/--user/--timeout/--fail-fast`；`bin/init-views.sh [--print-only]`。〔FACT｜TrinoQuery.java〕
- **依赖**：`platform-common`（配置 + `SqlParams` + `LakeViews`）；官方 `trino-jdbc`。默认连接 URL 取 `PlatformConfig.trinoJdbcUrl()`，可被 `--url` / `--server` 覆盖。〔FACT｜TrinoQuery.java〕
- **关键约束**：连接固定 `timezone=UTC`、`setReadOnly(true)`；`${var}` 替换与缺参跳过由 `SqlParams` 保证；客户端 `--limit` 默认 200 截断，不依赖 SQL 的 `LIMIT`。〔FACT｜TrinoClient.java〕〔FACT｜SqlParams.java〕

### 3.4 lake-service · 查询链路

- **职责**：把 SQL 查询、语义指标查询、表采样与配置回显包装成 HTTP（JSON + SSE），负责鉴权、只读校验、配额编排、审计与指标；配额编排收在 `QueryService` 的 `*WithQuota` 方法内，Controller 不再直接依赖 `QueryQuotaService`。
- **对外接口**：`POST /api/query`、`POST /api/query/stream`、`GET/POST /api/semantics*`、`GET /api/tables*` + `/api/tables/{table}/sample`、`GET /api/config`、`GET /api/auth/session`、`POST /api/auth/login`、`GET /api/errors`（错误码表）。〔FACT｜README.md〕〔FACT｜AuthController.java#login〕〔FACT｜ErrorCatalogController.java〕
- **依赖**：`platform-common`（配置 + 指标 + 脱敏目录）；Trino（JDBC，用户池与内部轮询池隔离）、Postgres（配额计数/窗口/租约；审计事件与原文保险箱）。
- **关键约束**：SQL 默认只读（`SqlGuard` 白名单，`allowWrites` 可显式放开），配额满返回 429，Trino 挂返回 503，健康检查如实报 DOWN；结果同时受 `maxRows`（默认 1000）与 `max-result-chars`（默认 16 MiB）双预算约束，客户端断开时取消 Trino 语句并补记 `cancelled` 审计；所有错误统一 `ApiError{code,status,message,hint,details,traceId}`，`/api/config` 对 QUERY 只回显目录/上限/展示时区，拓扑细节只给 BATCH/OPS。〔FACT｜SqlGuard.java〕〔FACT｜QueryService.java〕〔FACT｜QueryController.java〕〔FACT｜ApiErrorWriter.java〕

### 3.5 lake-service · 批作业编排链路

- **职责**：把 batch 作业包装成可提交、可排队、可跟踪、可取消、可恢复、跨实例共享状态的 HTTP 作业；提交时做白名单/幂等/运行语义/依赖门/就绪门校验，调度时做全局并发闸门、回填并发上限与管道互斥租约。
- **对外接口**：`POST /api/batch/{job}`（body：`idempotencyKey` / `logicalDate` / `runKind`）、`POST /api/batch/runs`（列表，支持 ETag）、`GET /api/batch/runs/{id}`、`POST /api/batch/runs/{id}/cancel`、`GET /api/batch/readiness/{job}?date=`、`GET /api/batch/runs/events`（列表 SSE）、`GET /api/batch/runs/{id}/events`（日志 SSE）。〔FACT｜BatchController.java〕
- **依赖**：`platform-common`（runId / 作业白名单 / `RunKind` / `RunSemantics` / `FailureClass`）；Postgres（运行态+日志+配额计数+管道租约+幂等键）、Trino（读湖表历史与 ops.data_readiness）、本地进程或 K8s（执行）。数据库访问统一用 `spring-jdbc` 的 `JdbcTemplate` / `TransactionTemplate`（`LakeConfiguration.stateJdbc` / `stateTx`）。〔FACT｜pom.xml〕〔FACT｜LakeConfiguration.java#stateTx〕
- **关键约束**：请求线程不直接 fork 子进程，只落 QUEUED；白名单取 `lake.batch.allowed-jobs`（默认 `LakeJobs.CHOICES` = 13 个注册作业 + `all`，共 14 个；`fixture-source` 不在白名单，`verify-sql`/`restore-verify`/`audit-retention` 标 CLI-only 页面置灰）；「同一逻辑日能跑几次」由作业 `RunSemantics` 决定（READ_ONLY / AUDIT_WRITE / DDL_IDEMPOTENT 可重复，每次分配递增 `run_seq`；WRITE_BUSINESS 同日仅一条，失败原地重排）；`backfill` 必须显式带 `logicalDate`，与 `daily` 分开幂等键；依赖门检查「上游同逻辑日成功过」（不是最新一条），`readiness-jobs` 走就绪信号（过期/无信号 fail closed）；Dispatcher 用 `batch_counters` 条件加一 + `FOR UPDATE SKIP LOCKED` 认领，多实例共享并发上限（默认 2），回填另受 `max-concurrent-backfill`（默认 2）；会写 orders 的作业必须拿到 `batch_pipeline_locks` 的 `orders` 管道租约（`LakeJobs.lockKeyOf`，含 quality，只读巡检不参与），失租约先尝试停旧执行器，停不掉则隔离并审计；取消先落 ABORTED 再停真实资源，本地执行器跨实例无法停进程时返回 409；服务侧终态（失联/停机/取消）带 `recoverable` 标记，等湖表终态覆盖。〔FACT｜BatchJobService.java〕〔FACT｜LakeJobs.java〕〔FACT｜BatchDependencyGuard.java〕〔FACT｜JdbcPipelineLeaseStore.java〕〔FACT｜JdbcRunStateStore.java#claimNextIfSlotAvailable〕〔FACT｜JobDispatcher.java#cancel〕

### 3.6 lake-service · 数据治理链路

- **职责**：以只读 API 暴露资产目录、质量结果与趋势、血缘与保留审计；以 `PipelineCalendarService` 暴露日期 × 层到达/处理看板（LANDING/ODS/DWD/ADS + 对账/延迟/DQ 信号）；配合脱敏视图与治理指标形成「定义 → 证据 → 展示/告警（按 owner 路由）」闭环。
- **对外接口**：`GET /api/governance/assets`、`/dq`、`/dq/trend?check=&days=`、`/lineage`、`/retention`；`POST /api/pipeline/calendar`、`GET /api/pipeline/days/{date}`；`GET /api/tables/{t}/sample` 按角色选视图；`GET /api/audit`（分页/节点游标）、`GET /api/audit/verify`、`GET /api/audit/sql/{id}`、`POST /api/audit/sql/{id}/hold`。〔FACT｜GovernanceController.java#retention〕〔FACT｜PipelineController.java〕〔FACT｜AuditController.java〕
- **依赖**：`platform-common`（`GovernanceCatalog` / `MaskingCatalog` / `LineageCatalog` / `QualityChecks` / `QualityDomainCatalog` / `PipelineLimits`）；Trino（查湖表 ops、`data_readiness`、`layer_writes` 与视图）；`IcebergTableMetrics` 的快照缓存；Postgres 审计事件库（不可用时降级内存缓冲）。
- **关键约束**：治理/管道接口只读且需要 QUERY 角色（校验窗口 ≤ 92 天）；原文调阅与链校验需 AUDITOR 且每次调阅再写一条审计；脱敏档位按角色映射，不信任客户端参数；质量趋势只支持 DAY 项，FULL_TABLE 项无趋势（未来/证据行不冒充 PASS）；管道看板缓存 120s、单飞刷新、不落库，展示时区取 `PlatformConfig.displayZone()`，业务日仍按 UTC。〔FACT｜MaskingCatalog.java〕〔FACT｜DqResultService.java〕〔FACT｜PipelineCalendarService.java〕

### 3.7 lake-ui —— Vue 3 控制台

- **职责**：8 个路由页（查询台 / 表浏览 / 批作业 / 指标语义 / 审计 / 到达与处理 / 数据治理 / 配置）+ 登录页，与接口同源托管（8088），hash 路由。〔FACT｜router.js〕
- **对外接口**：调用 `lake-service` 的 HTTP/SSE；自身无后端。登录走公开 `/api/auth/login`，凭据在内存中给后续请求（含 SSE）加 Basic 头。〔FACT｜App.vue〕
- **依赖**：`/api/config` 下发作业卡片、白名单、展示时区等元数据，前端不硬编码；治理徽标来自 `/api/governance/assets`；管道页消费 `/api/pipeline/*`；错误统一按 `code` 分支（`CLIENT_NETWORK` 等为前端伪码）。〔FACT｜store.js〕〔FACT｜QueryController.java〕〔FACT｜docs/ERROR_CODES.md〕
- **关键约束**：全局状态在内存（Vue reactive），**只有 SQL 草稿写 localStorage**，查询结果只在内存不落盘；日期统一按年月日格式展示（`utils.js`），业务日/逻辑日显示为 `YYYY-MM-DD`，页面只做展示时区换算不改数据口径。〔FACT｜QueryView.vue〕〔FACT｜README.md〕〔FACT｜utils.js〕

### 3.8 工程化支撑与外部接入（非业务模块）

- **CI / 全栈 / 冒烟 / 安全门禁**：`.github/workflows/ci.yml` 跑构建、单测、前端打包与脚本/DAG/JSON 静态校验，主分支跑 E2E；`codeql.yml` + `dependency-review.yml` 做安全扫描与依赖门禁；根 pom 把命名与格式两道 Checkstyle 门禁绑到 `mvn validate`（`naming.xml` + `formatting.xml`），`lake-service` 的 `NamingArchitectureTest` 用 ArchUnit 守住领域包分层；`ErrorCodeDocsTest` 保证 `ErrorCode` 枚举与 `docs/ERROR_CODES.md` 一致；`TimeSemanticsGuardTest` 守时间口径。〔FACT｜config/checkstyle/naming.xml〕〔FACT｜config/checkstyle/formatting.xml〕〔FACT｜NamingArchitectureTest.java#check〕
- **服务层鉴权扩展**：`local` 静态账号用于 demo（viewer/analyst/operator/auditor/admin），`external` 模式改由网关注入身份头（`X-Forwarded-User` / `X-Auth-Request-User` / `X-Forwarded-Roles`）+ 共享密钥（fail closed）；角色白名单 `roles-allowed` 丢弃未知角色并审计；认证失败按账号+IP / IP 双维度限速；客户端地址只在直连方命中 `trusted-proxies` 时才信任转发头。〔FACT｜ApiAuthWebFilter.java〕〔FACT｜TrustedProxyCatalog.java〕〔FACT｜AuthAttemptGuard.java〕
- **可观测性**：Micrometer + Prometheus registry 暴露 `/actuator/prometheus`，可选 `monitoring` profile；`IcebergTableMetrics` 补湖表指标，`GovernanceMetrics` 补新鲜度/质量 gauge（带 `owner` 标签，读失败不清零），告警 8 条规则 + Alertmanager 模板；审计写入指标 `lake_audit_written_total` / `lake_audit_write_failed_total` / `lake_audit_dropped_total` / `lake_audit_queue_depth`。〔FACT｜GovernanceMetrics.java〕〔FACT｜AuditEventWriter.java〕
- **错误码与请求追踪**：`ErrorCode` 枚举为单一事实源（名称即对外 `code`，含 HTTP 状态、默认文案、`hint` 与仅日志的 `operatorHint`），所有出口（Controller 异常、过滤器短路、静态资源 404、SSE 首帧前失败）共用 `ApiErrorWriter`；`RequestIdFilter` 在最外层写 `X-Request-Id` 与 MDC `traceId`，错误体/访问日志/响应头同源；5xx 固定文案、异常原文只进日志。〔FACT｜ErrorCode.java〕〔FACT｜ApiErrorWriter.java〕〔FACT｜RequestIdFilter.java〕
- **外部调度**：`bin/scheduled-batch.sh` 是调度器与服务之间的薄契约，按退出码 0/1/2/3/4 表达成功 / MANUAL / 参数错 / RETRYABLE / BLOCKING；Airflow DAG 含 daily（readiness Sensor → ingest → transform → quality → publish）、inventory、backfill、maintain，只有退出码 3 重试。
- **存储治理与备份恢复**：Iceberg 表属性 + bucket lifecycle + `remove_orphan_files` 三层清理；`maintain` 拆分安全压缩（默认 `--compact`）与破坏性清理（`--cleanup` 需 `--approval` + 新鲜备份门）；`RetentionJob` 按资产目录保留天数删除旧分区并写审计（`--execute` 同样过门）；`bin/backup.sh` / `restore.sh` / `restore-verify` 形成「冷备份 → 恢复 → 只读校验」闭环，恢复后状态重置见 `sql/state/60_restore_reset.sql`。

---

## 4. 关键数据流详解（本文核心）

> 每个功能统一按「数据从哪儿来 → 经过什么处理 → 到哪儿去」三段式描述，并附数据流向图。

### 4.1 配置流：所有模块的输入源头

**从哪儿来**：五级覆盖，后者覆盖前者——
① classpath 内置 `platform-defaults.properties` → ② 工作目录 `conf/platform.properties`（存在且可读才加载）→ ③ `--conf` 指定的文件 → ④ 环境变量 `LAKE_*`（双下划线表连字符，如 `LAKE_S3_ACCESS__KEY`→`platform.s3.access-key`）→ ⑤ JVM `-Dplatform.*`（最高优先级）。〔FACT｜PlatformConfig.java〕

**怎么流转**：`PlatformConfig.load()` 输出一个配置对象，并做三类归一化：
- `warehouse()`：相对路径转 `file:///abs/path`，URI 原样保留并补尾 `/`；〔FACT｜PlatformConfig.java〕
- `sparkConf()`：生成 Iceberg extensions/catalog/warehouse、S3FileIO + endpoint/ak/sk/region、UTC 时区、动态分区覆盖、AQE 全套参数，以及 Spark 4.1 / Iceberg 1.11 三项兼容开关（ANSI 关闭、参数替换常量化、s3a Magic Committer 关闭）；〔FACT｜PlatformConfig.java〕
- `trinoJdbcUrl()`：若配置 `platform.trino.url` 则原样返回，否则拼 `jdbc:trino://host:port/catalog/database`；`displayZone()` / `displayOffsetMinutes()` 给出唯一展示时区定义（默认 `Asia/Shanghai`，数据侧口径仍全 UTC）。〔FACT｜PlatformConfig.java〕

**到哪儿去**：

```mermaid
flowchart TD
    SRC["5 级配置源"] --> PC["PlatformConfig"]
    PC -->|"sparkConf()"| SSO["SparkSessionFactory → SparkSession"]
    PC -->|"catalogName/database"| DDL["LakeTables DDL / TransformSql / TableRef"]
    PC -->|"trinoJdbcUrl()"| HIK["lake-service Hikari trinoDataSource"]
    PC -->|"trinoJdbcUrl()/user/source"| ADHOC["lake-adhoc<br/>(SqlParams 预处理 ${var})"]
    PC -->|"describe() 打码摘要 + 作业卡片 + display 时区"| API["GET /api/config → UI 配置页"]
    PC -->|"ingest/readiness/backup/maintain/audit 配置键"| GUARD["IngestSourceGuard / BackupFreshnessGuard / PipelineCalendarService"]
    SSO --> SPARK["所有 spark-batch job"]
    DDL --> SPARK
```

命令行覆盖必须在配置加载**之前**通过 `System.setProperty` 写入（系统属性优先级最高）。〔FACT｜BatchApp.java〕

服务层另有 `application.yml` 的 `lake.*` 配置（查询上限/鉴权账号/配额/审计事件与保险箱/作业模板/依赖与就绪门/状态库地址/治理指标/管道看板/K8s 执行器），由 `LakeProperties` 绑定，与 `platform.*` 分工明确：前者管「服务怎么跑」，后者管「连哪个湖」。`/api/config` 按角色裁剪：QUERY 只拿到 catalog/database、查询上限与展示时区，BATCH 及以上才拿到 platform 摘要、warehouse、writeMode、trinoUrl、commandTemplate 等拓扑细节。〔FACT｜PlatformConfig.java〕〔FACT｜LakeProperties.java〕〔FACT｜QueryController.java#config〕〔FACT｜lake-service/src/main/resources/application.yml〕

### 4.2 建表流（init）：定义 → 库表

**从哪儿来**：DDL 文本外置在 `platform-common/src/main/resources/sql/ddl/`，由 `LakeTables.all(cfg)` 读模板并绑定配置。**当前 13 个模板文件（11 个可执行 DDL 模板 + 2 个 `_` 表属性片段）/ 12 条可执行语句**：建库 2 条（`lake` + `ops`）→ 业务表 bronze / silver / gold 3 条 → 运维表 `ops.batch_runs` / `ops.dq_results` / `ops.lineage_runs` / `ops.retention_audit` / `ops.data_readiness`（12 列，`check_kind` 区分 GATE/INVENTORY）/ `ops.layer_progress`（老表，首次完成记账）/ `ops.layer_writes`（append-only 写入账本）7 条。表名常量由 Java 持有，单测校验模板与常量不漂移；另有 4 个脱敏视图模板（`sql/view/`）供 Trino 侧建视图。〔FACT｜LakeTables.java〕〔FACT｜SqlResources.java〕

**怎么流转**：`InitJob` 逐条 `spark.sql(ddl)`（全部 `IF NOT EXISTS`，幂等可重跑），随后对老表执行幂等迁移（列是否存在由 Java 判，再做 `ADD COLUMNS` / 回填 / 分区演进）：
- `prepareBatchRuns()`：V1a/V1b 补 `started_ms/finished_ms` 并按 UTC 墙钟回填；V5/V6/V7 补 `logical_date` / `run_kind`、`failure_class`、`run_seq`；
- `prepareBronze()`：V3 补 `run_id`（清空 run_id 的历史行）、V9/V9b 补并回填 `source_dt`（从 `source_file` 解析 `dt=`）、V12 分区演进 `ADD PARTITION FIELD source_dt`；
- `prepareSilver()`：V2 加/回填 `channel`、V11 分区演进 `ADD PARTITION FIELD dt`；
- `prepareDqResults()`：V8 补 `logical_date`；
- `prepareReadiness()`：V10 补库存列（`check_kind` / `bytes` / `arrived_ms` / `arrival_basis`）；
- `prepareLayerWrites()`：V13 在 `layer_writes` 为空时把 `layer_progress` 的首次完成记录搬进新账本。
分区演进的幂等判定靠 `TablePartitioning` 解析 `SHOW CREATE TABLE`（`ADD PARTITION FIELD` 非幂等），最后 `SHOW TABLES`。〔FACT｜InitJob.java〕〔FACT｜Migrations.java〕〔FACT｜TablePartitioning.java〕

**到哪儿去**：Iceberg catalog——本地默认 warehouse 下 `<database>.db/<table>/metadata|data/`（Hadoop catalog 布局），接集群为 `s3a://lake/warehouse`；表用三段式 `<catalog>.<database>.<table>` 寻址，运维表在 `<catalog>.ops.*`。〔FACT｜README.md〕〔FACT｜sql/ddl/10_bronze_orders.sql〕

> 设计约束：建库 DDL 故意**不带 COMMENT**，因为 Hadoop catalog 拒绝 namespace 元数据。〔FACT｜sql/ddl/00_databases.sql〕

### 4.3 入湖流（ingest）：落地文件 → ODS

这是数据「进系统」的入口。**`ingest` 本身只读外部落地目录，不造数、不创建落地区**；本地没有真实上游时，另有一个显式的测试替身作业 `fixture-source` 生成契约夹具，两者刻意分开。入湖契约与验收边界见 `docs/INGEST_CONTRACT.md`。

**阶段一：上游落地（外部负责，fixture 仅是替身）**
- 生产：上游把 Parquet 落到 `platform.ingest.source.uri` 下按 `dt=YYYY-MM-DD/` 分目录，`IngestJob` 只按窗口读取，不负责生成。〔FACT｜PlatformConfig.java〕〔FACT｜IngestSourceGuard.java〕
- 本地/CI：没有上游时，显式运行 `fixture-source` 生成「显式契约夹具」到 `data/fixtures/orders/dt=*/`（默认 `--days 7` × `--orders-per-day 2000`）。这是测试替身，不是生产数据；需要 `platform.ingest.mode=fixture` + `--allow-fixture`，路径必须包含 `fixtures/` 段，且不进服务白名单。〔FACT｜FixtureSourceJob.java〕〔FACT｜IngestSourceGuard.java〕
- 夹具生成规则（确定性：业务日期作随机种子，同一天重跑可复现）〔FACT｜FixtureSourceJob.java〕：

| 字段 | 生成规则 |
|---|---|
| `order_id` | `ORD-<dt>-<7位序号>`（带业务日期） |
| `user_id` / `merchant_id` | `U`+5位 / `M`+3位 |
| `category` | 从 5 类中随机（3C/FASHION/GROCERY/HOME/BEAUTY） |
| `amount` / `currency` | round(10+r*990,2) / 固定 CNY |
| `status` | 6% REFUNDED、4% CANCELLED、其余 PAID |
| `event_time` | 当天（或前一天）+ 随机小时 |
| **迟到数据 10%** | 10% 概率把 event_time 落到前一天 |
| **重复单 ~3%** | PAID 单再造一条 event_time+2h、status=REFUNDED 的记录 |

**阶段二：落地文件 → bronze_orders**
- 从哪儿来：日常窗口从 bronze 的 `max(source_dt)` 水位线之后增量列出 `dt=` 目录（无水位线时回退最近 7 天，`--days N` 可显式覆盖，追平今天则成功跳过），`mergeSchema=true` 读取；`--backfill --logical-date ... --backfill-key ...` 走单日回填。水位线只是读窗口起点，不是数据就绪判定（就绪看 `readiness` 闸门）。〔FACT｜IngestJob.java〕
- 失败语义：落地根目录不存在、窗口内没有任何 Parquet、schema 与契约不兼容 → 直接失败，不生成空数据假装成功；窗口内个别 `dt=` 分区缺失会跳过并打日志。〔FACT｜IngestJob.java〕
- schema 契约：缺列 / 改类型拒绝；上游新增列走 V4 迁移自动 `ADD COLUMNS`（纯元数据）并在当次写入；已存在的额外列被改类型则拒绝；加列撞上并发提交时重读 schema 重试一次。入湖生成列（`ingest_time` / `source_file` / `run_id`）不接受上游同名列。〔FACT｜IngestSchemaGuard.java〕〔FACT｜sql/migrate/V4__bronze_add_columns.sql〕
- 怎么流转：`INSERT INTO bronze (显式列清单) SELECT 原字段 + current_timestamp() AS ingest_time + input_file_name() AS source_file + <runId> AS run_id + <source_dt> AS source_dt FROM raw_orders`——**纯追加，不做更新**；列清单必须显式，不能用 `*` 或位置匹配；`source_dt` 从 `source_file` 路径里的 `dt=` 段解析（入湖账按投递日聚合，见 `sql/ingest/bronze_source_dt_accounting.sql`）。〔FACT｜sql/ingest/bronze_orders_insert.sql〕
- 回填：run_id 形如 `backfill-<key>`，同键重跑先删同键行再写，保证幂等；同一把 key 只能对应同一个逻辑日——删除前按历史同键行的 `source_file`（含 `dt=` 段）核对，跨日复用直接拒绝。服务提交侧 `runKind=backfill` 必须带 `logicalDate`；子进程通过 `BATCH_LOGICAL_DATE` / `BATCH_RUN_KIND` 环境变量进入回填模式，`BatchApp.applyRunContext` 自动补 `--backfill`、`--logical-date` 与默认 `--backfill-key`（`<job>-<日期>` 规整）。〔FACT｜IngestJob.java〕〔FACT｜RunIds.java〕〔FACT｜RunKind.java〕
- 到哪儿去：`iceberg.lake.bronze_orders`。主分区**不在 SQL 里指定**，由 Iceberg 依表定义 `days(event_time)` 自动按事件时间路由——迟到数据进正确的历史分区，与上游 dt 目录解耦；V12 起另加 `source_dt` 身份分区（按投递日裁剪入湖账，分区数与 `days(event_time)` 一对一不增长，历史文件由 `maintain` 重写逐步收敛）。〔FACT｜sql/ddl/10_bronze_orders.sql〕〔FACT｜sql/migrate/V12__bronze_add_source_dt_partition.sql〕
- 老表升级：缺 run_id 列则 `ADD COLUMNS`，并删掉 run_id 为空的历史行（V3）；缺 `source_dt` 走 V9 加列 + V9b 回填（`Migrations.addBronzeSourceDt` / `backfillBronzeSourceDt`）。〔FACT｜IngestJob.java〕〔FACT｜Migrations.java〕

```mermaid
flowchart LR
    EXT["外部落地区<br/>platform.ingest.source.uri/dt=*"] -->|"只读 dt 窗口"| RD["spark.read<br/>mergeSchema=true"]
    FIX["fixture-source（CLI 测试替身）<br/>fixture 模式 + allow-fixture"] -.->|"仅本地/CI 显式生成"| EXT
    RD --> GUARD["IngestSchemaGuard<br/>缺列/改类型拒绝"]
    GUARD --> EVO["V4 ADD COLUMNS<br/>上游新列自动扩表"]
    EVO --> TV["temp view raw_orders<br/>+run_id"]
    TV -->|"INSERT INTO 显式列清单（含 source_dt）"| BR[("bronze_orders<br/>按 days(event_time) 自动分区 + source_dt 身份分区")]
    BR -->|"Trino 读（按 source_dt 聚合）"| ACC["入湖账 bronze_source_dt_accounting<br/>批次/行数/去重订单/最后 run_id"]
```

> 设计取舍：ODS 只追加、不幂等；幂等收敛交给 DWD 的 MERGE。造数只留在 CLI 专用的 `fixture-source`，生产 `ingest` 不生成任何数据。落地「到没到」用 `readiness`/`readiness-scan` 看落地区，不用 bronze 行数反推。〔FACT｜IngestJob.java〕〔FACT｜FixtureSourceJob.java〕〔FACT｜ReadinessScanJob.java〕

### 4.4 分层加工流（transform）：ODS → DWD → ADS

`--days`（默认 7）只扫近 N 天分区，靠 Iceberg 分区裁剪控制扫描量；也可用 `--logical-date D` 走单逻辑日模式（与显式 `--days` 互斥，语义是半开区间 `[D, D+1)`），用于回填/按日重算。〔FACT｜TransformJob.java〕〔FACT｜LogicalDateRange.java〕

**第一步：bronze → silver（MERGE 去重）**〔FACT｜TransformSql.java〕
- 从哪儿来：bronze 近 N 天（`event_time >= current_date() - INTERVAL days DAYS`）。
- 怎么流转：内层 `row_number() OVER (PARTITION BY order_id ORDER BY event_time DESC, ingest_time DESC)` 只取 `rn=1`（同一订单取最新事件）；派生 `is_refund = status='REFUNDED'`、`dt = cast(event_time as date)`、`updated_at = current_timestamp()`；按 `order_id` 匹配，日常 `WHEN MATCHED AND s.event_time > t.event_time` 更新（回填模式额外要求 target 同属该逻辑日，避免把邻日行搬走），`WHEN NOT MATCHED` 插入。
- **关键约束**：SQL **显式列出全部列**（MATCHED 更新 10 列、NOT MATCHED 插入 11 列），**不写 `UPDATE SET *` / `INSERT *`**——silver 会被 evolve 加列（`channel`），用 `*` 时 target 多出来的列解析不到，transform 会直接失败；`SqlResourcesTest` 有守卫单测。〔FACT｜sql/transform/bronze_to_silver.sql〕
- 到哪儿去：`silver_orders`（增量 upsert，只更新真正变了的行）。

**第二步：silver → gold（INSERT OVERWRITE 汇总）**〔FACT｜TransformSql.java〕
- 从哪儿来：silver，过滤 `status <> 'CANCELLED'`（取消单不计入）。
- 怎么流转：按 `dt, merchant_id, category` 聚合：

| 输出字段 | 口径 |
|---|---|
| `dt` / `merchant_id` / `category` | 分组键（也是分区与主键） |
| `order_cnt` | `count(*)` |
| `buyer_cnt` | `count(DISTINCT user_id)`（该粒度下去重，**跨行不可相加**） |
| `gmv` | `sum(amount)` |
| `refund_amount` | `sum(CASE WHEN is_refund THEN amount ELSE 0 END)` |
| `net_revenue` | `sum(CASE WHEN is_refund THEN 0 ELSE amount END)`（GMV−退款） |
| `updated_at` | `current_timestamp()` |

- 到哪儿去：`gold_daily_revenue`，`INSERT OVERWRITE` + Iceberg 动态分区覆盖（只替换出现的分区），同样显式列清单；单逻辑日模式下若该日没有有效行，走 `sql/transform/delete_gold_day.sql` 删除旧分区（否则静态覆盖产出 0 行、旧分区残留）。〔FACT｜sql/transform/silver_to_gold.sql〕〔FACT｜sql/transform/delete_gold_day.sql〕
- **写入账本**：每写完一层，`TransformJob` 调 `LayerWriteRecordWriter.record(...)` 把本轮真正写过的 `(business_date, layer, run_id)` 追加进 `ops.layer_writes`（写入前快照已存在的业务日用于判定 `first_done`，按 `updated_at >= 本轮开始时刻` 过滤真写过的日期，`MERGE ... WHEN NOT MATCHED` 幂等追加）；旁路失败只提示不改退出码。老的 `ops.layer_progress` 只记首次完成，由 V13 搬进账本后不再写入。〔FACT｜LayerWriteRecordWriter.java〕〔FACT｜sql/ddl/85_ops_layer_writes.sql〕

```mermaid
flowchart LR
    BR[("bronze<br/>近N天 / 逻辑日")] -->|"row_number 去重<br/>MERGE upsert（显式列）"| SI[("silver<br/>is_refund/dt/updated_at")]
    SI -->|"过滤 CANCELLED<br/>GROUP BY dt/商户/品类"| GO[("gold<br/>GMV/退款/净收入")]
    SI -.->|"写入账本（DWD）"| LW[("ops.layer_writes<br/>logical_date/layer/run_id/first_done")]
    GO -.->|"写入账本（ADS）"| LW
```

### 4.4a 数据质量流（quality）

- 从哪儿来：`common/quality/QualityChecks` 登记的 **12 项检查**，SQL 外置在 `sql/quality/01..12_*.sql`，每项声明 `scope`（`DAY` / `FULL_TABLE`）、`lookbackDays`、严重级别、阈值与来源表，模板用 `${threshold}` 渲染，范围谓词由 `QualitySql` 按 `scope`/`source`/`lookbackDays` 推导，不再在 SQL 里写死字面量（`QualityContractGuardTest` 守卫）：
  - 已有 7 项：bronze 重复率（WARN 观测，阈值 0.2）、silver 唯一性 / 非空 / 金额范围、gold 退款率 0~1 / 净收入一致性 / 行数波动（FULL_TABLE，WARN）；
  - G07 新增 5 项：`silver_bronze_reconcile`（bronze 当日去重订单数 vs silver 行数，ERROR，阈值 1.2）、`silver_gold_reconcile`（silver 非取消金额和 vs gold gmv，ERROR，阈值 0.001）、`silver_status_domain`（status 封闭三态，ERROR）、`silver_lookup_domain`（品类/币种值域，WARN，白名单来自 `QualityDomainCatalog`）、`gold_share_anomaly`（单商户 gmv 占比环比突变，WARN，`lookbackDays=2`）。〔FACT｜QualityChecks.java〕〔FACT｜QualitySql.java〕〔FACT｜SqlResources.java〕
- 怎么流转：`QualityJob.run()` 逐项 `spark.sql()` 得到 observed / threshold / detail，统一「越大越差」，`observed > threshold` 即失败；`snapshot_id` 按来源表 `committed_at` 最新快照取，让结果能定位数据版本。日常模式对 `--days` 窗口内每个有数据（`bronze ∪ silver` 按 `event_time` 取日期并集）的日子各写一组 DAY 检查（`logical_date=D`，silver/bronze 按 `event_time ∈ [D, D+1)`、gold 按 `dt=D`），无数据日跳过、不写假 PASS；`FULL_TABLE` 项（`gold_row_count`）只跑一次全表口径（`logical_date=NULL`）；`lookbackDays=2` 项（`gold_share_anomaly`）拉 `dt BETWEEN D-1 AND D` 两日窗口；`--logical-date` 回填只检查该日（非 DAY 项写跳过证据行，不冒充 PASS）。`--inject-faults` 往 silver 写脏数据（不重跑 transform），`--inject-missing-rows <n>` 按 `event_time` 删 silver 昨天 n 行用于验证对账阻断。ERROR 失败抛异常让作业落 FAILED（退出码 4 BLOCKING），WARN 只记录。〔FACT｜QualityJob.java〕
- 读侧选区：`DqResultService` 按 `QualityScope` 选区——DAY 项只认 `logical_date IS NOT NULL`，FULL_TABLE 项只认 `logical_date IS NULL`；`latestPerCheck()` 用 `row_number() PARTITION BY check, (logical_date IS NULL)` 每项各取一条；`trend(check, days)` 只支持 DAY 项（窗口 1~90 天，未知或 FULL_TABLE 项返回 `GOV_QUALITY_CHECK_UNKNOWN`）；`recent()` 在表不存在/Trino 不可用时返回空列表，不让治理页打不开。〔FACT｜DqResultService.java〕
- 到哪儿去：`ops.dq_results` 一行一检查（run_id 与 `ops.batch_runs` 对齐）；`GET /api/governance/dq` 展示证据（含逻辑日）并可点 run_id 跳作业日志，`GET /api/governance/dq/trend` 给按日趋势点；`GovernanceMetrics.collectQuality()` 读同一份结果打 `lake.governance.dq.failed{check,severity,owner}` gauge，`QualityOwnerService` 用检查项来源表查 `GovernanceCatalog` 派生 `owner` 标签供 Alertmanager 告警路由；读失败保留上次值不清零。〔FACT｜sql/ddl/50_ops_dq_results.sql〕〔FACT｜GovernanceMetrics.java#gauge〕〔FACT｜QualityOwnerService.java〕

> `all` 链路把 quality 放在 maintain/show 之前，作为链路验收：脏数据在这里阻断，不让它悄悄流到巡检结果里。〔FACT｜BatchApp.java〕

### 4.4b 写入级血缘流（lineage）

- 从哪儿来：两层定义——`LineageCatalog` 声明哪些作业算写表（仅 ingest/transform/evolve，init/maintain 不记）；`bronze_to_silver.sql` / `silver_to_gold.sql` 头部的 `@lineage table/column` 注释由 `LineageParser` 解析成表级/列级边。〔FACT｜sql/transform/bronze_to_silver.sql〕〔FACT｜sql/transform/silver_to_gold.sql〕
- 怎么流转：`BatchApp` 在每个作业后调 `LineageWriter.record(runId, job)` → 取该表 Iceberg 元数据里 `committed_at` 最新的快照 ID（Iceberg 1.11 的 `snapshot_id` 是随机 UUID，不能用 `max`）→ 写 `ops.lineage_runs`。表不存在、快照读不到、写入失败都只记日志，不影响作业结果。〔FACT｜LineageWriter.java〕
- 到哪儿去：`GET /api/governance/lineage` 合并设计级列级边与运行级 `run_id → table → snapshot_id`，治理页展示血缘卡片，快照 ID 可直接用于 Trino 时间旅行。〔FACT｜sql/ddl/60_ops_lineage_runs.sql〕

### 4.5 schema 演进流（evolve）

- 从哪儿来：`silver_orders`。
- 怎么流转：若未含 `channel` 列则 `ALTER TABLE ADD COLUMNS (channel STRING)`（纯元数据变更，走 `Migrations.addSilverChannel` / `V2a`）；再 `UPDATE silver SET channel = CASE pmod(hash(user_id),3) …`（按 user_id 哈希稳定分流 APP/MINI_APP/WEB，走 `V2b`），CoW 重写受影响数据文件；回填在列已存在时也会执行。〔FACT｜EvolveJob.java〕〔FACT｜Migrations.java〕
- 到哪儿去：仍是 silver 表的新快照；老快照只有旧列，读新快照缺值时自动返回 NULL。〔FACT｜EvolveJob.java〕

### 4.6 表维护流（maintain）

- 从哪儿来：三张业务表的数据文件与 Iceberg 元数据。
- 怎么流转：拆成两组语义——① **安全压缩**（`--compact`，默认；只给 `--cleanup` 时不再顺带压缩）：`rewrite_data_files`（合并小文件，min-input-files=2、target 32MB）+ `rewrite_manifests`（控元数据规模）；② **破坏性清理**（`--cleanup`）：`expire_snapshots`（`retain_last` 默认 10、`platform.maintain.snapshot-retention-days` 默认 7 天）+ `remove_orphan_files`（默认 240h），必须先带 `--approval <ticket>` 并通过 `BackupFreshnessGuard` 新鲜备份门（manifest 覆盖目标表且 `finished_ms` 在 `max-age-minutes` 内，否则 `BlockingJobException` 退出码 4；`--force --reason` 仅 break-glass 且 `platform.backup.allow-force=true`）。参数 fail-fast：`orphan-retention-hours >= snapshot-retention-days*24+24`。顺序是先过期快照再清孤儿文件；存储过程表名用三段式 `<catalog>.<db>.<table>`；清理前后打 `maintain.cleanup.plan/done` 结构化审计行。〔FACT｜MaintainJob.java〕〔FACT｜BackupFreshnessGuard.java〕
- 到哪儿去：重写后的数据文件、manifest、被裁剪的快照与孤儿文件（数据内容不变）；`--job all` 里的 maintain 不带 `--cleanup`，只做安全压缩。对象存储侧再配合 bucket lifecycle 清未完成分片与非当前版本，见 `docs/STORAGE.md`。〔FACT｜infra/storage/lifecycle.json〕

### 4.6a 保留治理流（retention）

- 从哪儿来：`GovernanceCatalog.ASSETS` 中每个资产的 `retentionDays`（90/365/730）与分区列映射。
- 怎么流转：`RetentionJob` 构造 `partition < date_sub(current_date(), days)`，**默认 dry-run** 只统计待删分区与行数；显式 `--execute` 必须带 `--approval <ticket>` 并通过 `BackupFreshnessGuard` 新鲜备份门（manifest 不能标 `legal_hold`，见 `docs/BACKUP_RESTORE.md`），不通过退出码 4；`--retention-days` 可覆盖单资产默认值。业务表之后，同一作业按 `checked_ms < now - N d`（`platform.pipeline.readiness-retention-days` 默认 30）分批判量清理 `ops.data_readiness` 的 `INVENTORY` 行（GATE 行不动、按 `checked_ms` 而非 `logical_date` 清理避免删掉最新一批），避免库存表退化成日志。每张表前后各写一条 `retention.start` / `retention.done` 审计事件（带 dry_run / approval），stdout 同时打结构化 `AUDIT event=...` 行；审计写失败让作业 FAILED。〔FACT｜RetentionJob.java〕〔FACT｜BackupFreshnessGuard.java〕
- 到哪儿去：`ops.retention_audit`（含 dry_run / partitions / row_count / detail / approval）；`GET /api/governance/retention` 展示审计卡片。〔FACT｜sql/ddl/70_ops_retention_audit.sql〕

### 4.6b 数据就绪与库存扫描流（readiness / readiness-scan）

两个作业共用 `ops.data_readiness` 一张表，靠 `check_kind` 分轨：`readiness`（GATE）是调度闸门，`readiness-scan`（INVENTORY）是观测库存物化。

- **从哪儿来**：外部落地区 `platform.ingest.source.uri/dt=YYYY-MM-DD/`；与 `ingest` 共用 `IngestSourceGuard` 校验（`mode` / `format` / `sourceUri` / fixture 规则），保证「报告的就绪」与「真正入湖的来源」是同一份。
- **GATE 行（`ReadinessJob`）**：
  - 只查 `--logical-date D` 一天：分区存在、parquet 文件数 ≥ `platform.readiness.min-files`（默认 1）、可选 `_SUCCESS` 标记（`platform.readiness.require-success-marker`）、抽样 schema 与 `IngestSchemaGuard` 契约兼容；
  - 结果追加写一行 `check_kind='GATE'`（`ready/reason/file_count/latest_event_time/checked_ms/run_id`，库存三列写 NULL）；落地区不可读/未就绪是正常结论（写 `ready=false` 并退出 0），但**信号没写进表是失败**（`RetryableJobException` 退出码 3，调度器要能重试）；
  - 调度器/服务通过 `GET /api/batch/readiness/{job}?date=` 读最新 GATE 行：无信号 → `STALE: 没有就绪信号`；超过 `readiness-ttl-minutes`（默认 180）→ `STALE: 信号过期`；查询失败 → 503 fail closed；另有 `platform.batch.readiness-jobs` / `readiness-sources` 把作业绑定到源。〔FACT｜ReadinessJob.java〕〔FACT｜ReadinessService.java〕
- **INVENTORY 行（`ReadinessScanJob`）**：
  - 扫窗口内每一天（`--days` 默认 = `PipelineLimits.MAX_WINDOW_DAYS` = 92，`--scan-depth files|sample`），只列文件不读内容；**目录不存在也写一行**（`ready=false + reason=落地分区不存在`），否则页面分不清「上游没投」与「没扫描」；
  - 库存字段：`bytes`（parquet 总字节，重投不变）、`arrived_ms`（优先 `_SUCCESS` 的 mtime，缺失取最新 parquet mtime）、`arrival_basis`（`SUCCESS_MARKER | FILE_MTIME | NULL`）；整批一次 append 同一个 `checked_ms`；
  - 单个目录读失败只写该日 `ready=false`，但**根目录不可达**或**整窗都读不到**判作业失败（退出码 3），不写整片假 `NO_DATA`；写库失败同为可重试失败（库存行是 LANDING 矩阵的唯一事实源）；
  - 定时入口 `scheduler/airflow/dag_lakehouse_inventory.py` 每 6 小时触发（扫描频率 = 页面 LANDING 新鲜度）。〔FACT｜ReadinessScanJob.java〕〔FACT｜ReadinessWriter.java〕
- **到哪儿去**：`ops.data_readiness`（时间序列 append，最新一条生效）；GATE 行供提交/调度就绪门，INVENTORY 行供管道看板 LANDING 行与 KPI；`RetentionJob` 按 `checked_ms` 只清 INVENTORY 行（默认留 30 天，GATE 行不动）。〔FACT｜sql/ddl/55_ops_data_readiness.sql〕〔FACT｜RetentionJob.java〕

```mermaid
flowchart LR
    RS["落地区 dt=*/（外部）"] --> G["ReadinessJob<br/>GATE：单日 + schema 抽样"]
    RS --> S["ReadinessScanJob<br/>INVENTORY：窗口逐日只列文件"]
    G -->|"信号缺失/写失败 → 退出码 3"| DR[("ops.data_readiness<br/>check_kind=GATE / INVENTORY")]
    S -->|"整窗不可达 → 退出码 3"| DR
    DR -->|"GATE 最新一条 + TTL"| API["GET /api/batch/readiness/{job}"]
    DR -->|"INVENTORY 最新一条 + 到达聚合"| PC["PipelineCalendarService<br/>LANDING 行 / KPI / 到期判定"]
    DR -->|"按 checked_ms 清 INVENTORY（30 天）"| RT["RetentionJob"]
```

### 4.6c 数据到达与处理监控流（pipeline calendar）

**从哪儿来**：不建第四份进度表，全部由已有事实派生——`ops.data_readiness`（INVENTORY → LANDING 文件/字节/到达时刻/是否就绪）、`bronze_orders`（按 `source_dt` 的入湖账 + `days(event_time)` 的业务量）、`silver_orders`（按 `dt` 分区）、`gold_daily_revenue`、`ops.batch_runs`（运行/失败）、`ops.dq_results`（按逻辑日 DQ 结果）、`ops.layer_writes`（DWD/ADS 首次完成与每次写入的 `run_id`）。〔FACT｜PipelineCalendarService.java〕

**怎么流转**：
- `POST /api/pipeline/calendar`（body：`from` / `to` / `source` / `axis` / `view`）：
  - 默认窗口：矩阵 `to-13`（14 个业务日），月历为 `to` 所在整月；`to` 缺省为**展示时区今天**（`PlatformConfig.displayZone()`，默认北京时间），业务日/到期判定仍按 UTC；跨度上限 `PipelineLimits.MAX_WINDOW_DAYS`（92 天），超限 400 不截断；
  - `view=MATRIX|CALENDAR`：省略时按角色默认——有 `BATCH`/`OPS` 默认矩阵，仅 `QUERY`/`ANALYST`/`AUDITOR` 默认月历；非法值 400；`calendar.weeks` 是 `days[]` 的纯按周重排，不额外查库；
  - `axis=BIZ_DATE|ARRIVAL_DATE` 只影响 KPI 的归集口径，`days[]` 始终按业务日返回；
  - 每业务日四层状态 `LANDING → ODS → DWD → ADS`（`OK / PARTIAL / MISSING / NO_DATA / UNKNOWN` 等，由 `PipelineStatus` 判定），另附 `latency`（到达→DWD/ADS）、`completion`（`ops.layer_writes` 的首次完成/最近写入，缺失时退回 `updated_at` 推断并如实标注）、`reconcile`（把跨层差额拆成重复事件/跨日搬出/迟到未处理/该处理却没处理/silver 落后）、`run`/`dq` 信号、`nextAction` 命令文本（只给命令不触发作业）；
  - 查询结果短 TTL 缓存（`lake.pipeline.cache-seconds` 默认 120s，上限 32 条，单飞刷新）+ 多条只读查询（LANDING 库存与到达聚合 / ODS 入湖账与对账 / silver、gold 层聚合 / 运行 / DQ / 写入账本 / 单日批次），失败在 `warnings[]` 如实列出，不让整页 500；
  - 到期规则：业务日 D 的落地目录应在 D+1 的 `platform.pipeline.arrival-deadline-hour`（UTC 小时，默认 6，-1 关闭）前就绪才判 `overdue`；`lateMissing` 在 D + `reconcile-grace-days` 当天及之前只灰，下一天起（默认 grace=2：D+2 灰、D+3 起）才判 `PARTIAL`。
- `GET /api/pipeline/days/{date}`：单日四层完整字段 + runs + DQ + bronze 批次 + `nextAction` 回填命令（带 `--backfill-key`），抽屉用；对账事件窗口与矩阵共用 `[D, D+9)`（`DRAWER_LOOKAHEAD_DAYS=7` 看穿 + 2 天缓冲，`RECONCILE_LOOKAHEAD_DAYS=9` 为排他上界），避免「当天最新」误判成「全局最新」。〔FACT｜PipelineController.java〕〔FACT｜PipelineCalendarView.java〕〔FACT｜PipelineDayView.java〕

**到哪儿去**：`lake-ui` 的 `#/pipeline` 页（只读消费，不重算口径；KPI + 时间轴/月历 + 明细表 + 单日抽屉），按 60s 轮询并使用 `AbortController` 取消旧请求；页面不返回、不落库。〔FACT｜PipelineView.vue〕〔FACT｜PipelineLimits.java〕

```mermaid
flowchart TD
    INV["ops.data_readiness<br/>INVENTORY 最新一条 / 到达聚合"] --> SVC["PipelineCalendarService<br/>短 TTL + 单飞"]
    BR["bronze_orders<br/>source_dt 入湖账 + event_time 业务量"] --> SVC
    SI["silver_orders（dt 分区）"] --> SVC
    GO["gold_daily_revenue"] --> SVC
    LWR["ops.layer_writes<br/>首次完成 / 最近写入 run_id"] --> SVC
    RUNS["ops.batch_runs"] --> SVC
    DQ["ops.dq_results（logical_date）"] --> SVC
    SVC -->|"POST /api/pipeline/calendar<br/>GET /api/pipeline/days/{date}"| VIEW["PipelineView 看板<br/>matrix / calendar + 单日抽屉"]
    SVC -.->|"全表扫描兜底：只对历史文件"| SI
```

> 已知限制（见 `docs/PIPELINE_CALENDAR_DESIGN.md` §12）：bronze 对账窗口仍按 `event_time` 裁到天；`readiness-scan` 不跑时 LANDING 为 `UNKNOWN`；`arrived_ms` 依赖上游 `_SUCCESS`，`FILE_MTIME` 只作参考不参与 SLA，重投/时钟漂移/S3 同步延迟按 §5.3 验收边界处理；到期规则无工作日历；`data_readiness` 膨胀及 KPI 今日到达全表扫均由 `retention`（30 天）控制，`invalidate()` 只清当前实例缓存（多实例最坏多等一个 TTL）。

### 4.6d 备份、恢复与破坏性操作防门（G03）

**从哪儿来**：`bin/backup.sh` 读 `platform.backup.*`（目标 URI / manifest URI / pg 连接 / RPO 阈值），预热检查服务侧没有 QUEUED/RUNNING（暂停门）；`bin/backup-manifest.py` 经 Trino 只读元数据生成 `manifest.json`（表快照 ID / 行数 / 分区数 / schema_hash / 语义指标期望值 / 保留与 legal_hold）；`pg_dump -Fc` 导出 HMS + 状态库（同一 Postgres 一致性快照）；对象同步 warehouse（不带 `--delete`）。

**怎么流转**：
- 冷备份（`--scope full`）落 `<target>/<backup_id>/`（`backup_id = UTC YYYYMMDDTHHMMSSZ`），原子发布 `latest.json`；高频元数据点（`--scope metadata`）只导 Postgres，落 `metadata-<ts>/` + `latest-metadata.json`，不碰 warehouse；
- 恢复 `bin/restore.sh --backup <id> --backup-root <dir> --target <dir> --confirm`：只接受**同批次**冷备份（`metadata_id == batch == backup_id`，跨批次退出码 4）→ `pg_restore` → warehouse 回拷 → 执行 `sql/state/60_restore_reset.sql` 重置临时态（RUNNING → ABORTED + `recoverable='Y'`、QUEUED → ABORTED、清空锁/租约/窗口/计数、释放管道租约；保留幂等键/日志/审计原文/审计事件）→ 以只读方式启动；
- 恢复后校验 `restore-verify --manifest <manifest>`：只读读取 manifest，先验同批次，再逐表对比 `snapshot_id` / 行数 / 分区数 / `schema_hash`（规范化与 `backup-manifest.py` 逐字节一致）并按 `semantic:gmv` 等指标重算口径，任何不一致抛 `BlockingJobException`（退出码 4）；
- 防门 `BackupFreshnessGuard`：`platform.backup.require-for`（默认 `maintain,retention`）声明的破坏性操作必须带 `--approval <ticket>` + manifest 新鲜（`finished_ms` 在 `max-age-minutes` 内，默认 1440）且覆盖目标表；`--force --reason` 仅 `platform.backup.allow-force=true` 时可用并打审计行；`audit-retention --execute` 至少要求 `--approval`（用独立维护账号直连审计库）。〔FACT｜BackupFreshnessGuard.java〕〔FACT｜BackupManifest.java〕〔FACT｜RestoreVerifyJob.java〕〔FACT｜60_restore_reset.sql〕

```mermaid
flowchart LR
    PROD["生产 Postgres + warehouse + 配置"] -->|"backup.sh：暂停门 → manifest → pg_dump → 对象同步 → sha256"| BAK[("备份目录<br/>backup_id/manifest.json + postgres/ + warehouse/")]
    BAK -->|"restore.sh：同批次校验 → pg_restore → 回拷 → 60_restore_reset.sql → 只读启动"| REST["恢复环境"]
    REST -->|"restore-verify --manifest（只读）"| VER{"snapshot/行数/分区/schema_hash/指标一致?"}
    VER -->|"一致"| OK["退出码 0"]
    VER -->|"不一致/跨批次"| BLOCK["BlockingJobException 退出码 4"]
    BAK -->|"manifest 新鲜 + 覆盖目标表"| GATE["BackupFreshnessGuard<br/>maintain --cleanup / retention --execute"]
```

### 4.7 即席查询流（SQL，JSON 接口）——读侧主干

**从哪儿来**：客户端 POST `/api/query` 的 `{sql, maxRows}`；账号名来自 `ApiPrincipal`（null 时回退 `anonymous`），IP 来自请求。〔FACT｜QueryController.java#query〕

**怎么流转**：

```
HTTP {sql,maxRows}（带 X-Request-Id / 服务生成 traceId）
  → RequestIdFilter（traceId/MDC）→ SecurityHeadersFilter（CSP 等）→ WebAccessLogFilter（计时）→ ApiAuthWebFilter（Basic/网关注入头+限速+可信代理→ApiPrincipal）
  → QueryController → QueryService.queryWithQuota(actor, sql, maxRows)
     · QueryQuotaService.acquire：query_counters 分片并发 + query_windows 60s 滑动窗口 + query_leases 崩溃回收（超限 429）
     · SqlGuard 只读校验（allowWrites 可显式放行）→ Hikari trinoDataSource → Trino 执行
  → ResultSet 转 Column + List<List<String>>
     · maxRows = min(请求值, 服务端上限 1000，可由 lake.query.max-rows 覆盖)
     · 字符预算：累计字符数超过 lake.query.max-result-chars（默认 16 MiB）同样截断并置 truncated=true
     · 多读一行后置 truncated=true 并 break
     · 值格式化：BigDecimal→toPlainString、Timestamp→ISO 绝对时刻、byte[]→<binary NB>
  → QueryResult{columns, rows, rowCount, truncated, elapsedMs, stats}
  → 由 QueryController 的 doOnSuccess/doOnError 打 metrics + 审计（指纹）+ 可选保险箱；
    客户端断开走 doOnCancel，先置 settled 防框架收尾重复记，再异步补一条 outcome=cancelled 审计
```

〔FACT｜QueryService.java#read〕〔FACT｜QueryService.java#stats〕〔FACT｜QueryQuotaService.java〕〔FACT｜QueryController.java#query〕

**配额与限流状态库**：`QueryQuotaService` 用 `lake_batch.query_leases`（带过期租约，崩溃回收）、`query_windows`（60 秒滑动窗口，一秒一桶）与 `query_counters`（分片并发计数）协作；`query_events` 仅保留老数据、新逻辑不再写入。名额释放走 Postgres `LISTEN/NOTIFY query_slot_free`：监听线程用 `PGConnection.getNotifications(100ms)` 阻塞等通知（有通知立即返回，不再 `SELECT 1 + sleep`），失败退化 300ms 轮询；等待者入队时对比通知序号，补偿「通知早于入队」的丢失窗口，避免干等到 deadline 才报 429；`deadline` 与 `permitId` 在订阅时生成，不被多个订阅共用。多实例共享一份额度。〔FACT｜StateDbTables.java〕〔FACT｜QueryQuotaService.java#acquire〕〔FACT｜sql/state/24_query_windows.sql〕〔FACT｜sql/state/25_query_counters.sql〕

**到哪儿去**：`QueryResult` JSON 返回客户端；同时副作用——Micrometer 指标（`/actuator/metrics`）、集中审计事件 `lake_audit.events`（事实源，哈希链）+ 本机 `logs/audit.log` + 内存环形缓冲（降级兜底）、Postgres `lake_audit.query_text` 原文保险箱（**可选，默认关闭；开启无密钥则启动失败**；写入前经 `SqlRedactor` 脱敏）。所有错误走 `ErrorCode` + `ApiErrorWriter`，响应体带 `traceId`，429/503 附 `Retry-After`。〔FACT｜AuditService.java〕〔FACT｜AuditEventStore.java〕〔FACT｜AuditTextStore.java〕〔FACT｜ErrorCode.java〕

**只读校验 `SqlGuard`**：白名单放行 `select/with/show/describe/desc/explain`，拒绝多语句；`allowWrites` 配置可显式放开（demo 用）；因 `EXPLAIN ANALYZE` 会真实执行内层语句且 Trino JDBC 的 `setReadOnly` 只是驱动标记，只读模式会「看穿」内层递归校验（最多 5 层）。〔FACT｜SqlGuard.java〕

**采样与脱敏视图**：`GET /api/tables/{table}/sample` 按角色选目标表——AUDITOR 看基础表、ANALYST 看 `*_masked`、其余看 `*_restricted`；视图 SQL 在 `sql/view/`（user_id 做 SHA-256、order_id 截断、amount 分桶、merchant_id 按档位哈希/明文），由 `LakeViewDdl` 在后台线程异步 `CREATE OR REPLACE VIEW`、失败按退避补建，或 `bin/init-views.sh` 在 Trino 侧手动建。〔FACT｜QueryController.java#sample〕〔FACT｜QueryService.java#sample〕〔FACT｜MaskingCatalog.java〕

### 4.8 语义指标流（semantics）

指标目录数据**来自静态定义** `SemanticCatalog.METRICS`（编译期硬编码），共 5 个指标，全部指向 `gold_daily_revenue`：〔FACT｜SemanticCatalog.java〕

| 指标 | 口径（measure） |
|---|---|
| `gmv` 成交总额 | `SUM(gmv)` |
| `orders` 有效订单数 | `SUM(order_cnt)` |
| `buyers` 下单人数 | `SUM(buyer_cnt)`（跨维度不可相加） |
| `net_revenue` 净收入 | `SUM(net_revenue)` |
| `refund_rate` 退款率 | `SUM(refund_amount) / NULLIF(SUM(gmv), 0)` |

三个 API 的数据流：

```mermaid
flowchart TD
    META["SemanticCatalog.METRICS<br/>(静态指标定义)"] -->|"GET /api/semantics"| UI["UI 指标下拉"]
    UI -->|"metric+dimensions+filters+limit"| R["POST /api/semantics/render"]
    R -->|"SemanticSqlRenderer 按白名单渲染<br/>Trino(双引号)/Spark(反引号)"| SQL["{engine, sql} 仅返回不执行"]
    UI -->|"POST /api/semantics/query"| Q["固定 Trino 方言生成 SQL"]
    Q --> QUOTA["配额 → QueryService → Trino（同 4.7）"]
    QUOTA --> RES["QueryResult + 审计 event=semantic.query"]
```

- **render 不执行 SQL、不查 Trino、不占配额、不审计**，只给调用方拿多引擎方言的 SQL；两方言口径一致、仅标识符引号不同。〔FACT｜SemanticController.java#query〕〔FACT｜SemanticSqlRenderer.java〕
- **query 固定 Trino 方言**（即使传 engine=spark），复用查询链路，审计事件名 `semantic.query` 并附带 metric。〔FACT｜SemanticController.java#query〕
- 渲染器对表名/维度/过滤字段做白名单校验，字面量按类型渲染（`dt` 必须是 `yyyy-MM-dd`，数值直出，其余单引号转义），不成为新的注入入口。〔FACT｜SemanticSqlRenderer.java〕

> 口径已统一：`refund_rate` 语义层口径为 `SUM(refund_amount) / NULLIF(SUM(gmv), 0)`（比例、防除零）；ad-hoc 脚本 `01_daily_revenue.sql` 的 `refund_rate` 已对齐同一表达式（保留 4 位小数）。两处通过注释**双向回指**防漂移。另 `06_refund_by_category.sql` 的 `refund_rate_pct` 是「退款订单数占比」（扫 silver 明细），属不同业务概念。〔FACT｜SemanticCatalog.java〕〔FACT｜sql/adhoc/01_daily_revenue.sql〕

### 4.9 SSE 流式查询流

**从哪儿来**：`POST /api/query/stream`（用 POST 而非 GET，避免 SQL 进 URL 被访问日志记录且受长度限制）。〔FACT｜QueryController.java#query〕

**怎么流转**：与 JSON 接口共用配额、SqlGuard、Trino 执行；`streamQuery()` 用 `Flux.create` 边读 ResultSet 边发，每 200 行发一批，字符预算与同步接口同源。事件顺序：

```mermaid
sequenceDiagram
    participant S as streamQuery()
    participant F as 前端(fetch+ReadableStream)
    S->>F: meta (列定义, 拿到 ResultSetMetaData 立即发)
    loop 每 200 行
        S->>F: rows (List.copyOf(batch))
    end
    S->>F: done (rowCount/truncated/elapsedMs/stats)
    Note over S: 每轮 rs.next() 检查 sink.isCancelled()
    Note over S: sink.onCancel → 立即 stmt.cancel()（卸到 blocking），不等下一次 rs.next()
    Note over S,F: 查询流不额外发 Ping；批作业跟踪流才每 10s 发一次 Ping
```

**首事件前失败仍返回真实状态码**：第一个 SSE 事件发出前（配额 429 / SQL 不合法 400 / Trino 503），`onErrorResume` 把异常重新抛出，交给统一异常处理返回真实 HTTP 状态；只有已发过事件、响应头提交后才降级成 `error` 事件，由 `ErrorMapper` 统一映射。审计侧用 `settled` 标志区分「终态（done/error）」与「客户端主动断开」：有终态后框架还会 cancel 一次做收尾，不能重复记；真正的断开补一条 `cancelled` 审计。〔FACT｜QueryService.java#streamQuery〕〔FACT｜QueryController.java#query〕

**到哪儿去**：前端 `QueryView` 按 `meta→rows→done→error` 增量渲染 `ResultTable`；离开页面 `AbortController.abort()` 取消流。〔FACT｜QueryView.vue〕

### 4.10 批作业编排流：提交 → 执行 → 终态（最重要）

这是系统最复杂的数据流，核心是**三条运行记录通道分离 + 一条治理旁路 + 提交/调度四道门**。

提交契约（三个正交维度）：
- `logical_date`（逻辑日，默认 UTC 今天）与 `run_kind`（`DAILY` / `BACKFILL`）只做**归因**；`backfill` 必须显式带逻辑日；
- `RunSemantics`（`LakeJobs.METAS` 声明）决定「同一逻辑日允许几条运行记录」：`READ_ONLY` / `AUDIT_WRITE` / `DDL_IDEMPOTENT` 可重复，提交锁内分配递增 `run_seq`；`WRITE_BUSINESS` 同日仅一条，失败原地重排；未登记作业按最严 `WRITE_BUSINESS` 兜底；
- 幂等键：业务写入作业从 `(job, logical_date, run_kind)` 派生服务端键（`lake-<job>-<date>` / `lake-backfill-<job>-<date>`），可重复作业不派生（显式 `Idempotency-Key` 才重放）；外部传入键或派生键命中时按「已存在运行」语义返回原记录（状态库异常统一 503）。

四道门：① 白名单（`allowed-jobs`，`cliOnly` 页面置灰）；② 幂等/运行语义/排队深度（`max-queued-jobs`，满了 429）；③ 依赖门（`lake.batch.dependencies`，同逻辑日前置必须「成功过」而不是「最新一条成功」；启动时 `BatchDependencyGuard` 校验白名单/空依赖/成环/就绪配置并与 Airflow DAG 直接前置对账）；④ 就绪门（`readiness-jobs`，读 `ops.data_readiness` 最新 GATE 行，无信号/过期/未就绪 fail closed，查询失败 503）。回放已存在的运行记录时不再检查依赖/就绪（不能因上游状态变化把重放变成 409）。〔FACT｜BatchJobService.java#submit〕〔FACT｜BatchController.java#submit〕〔FACT｜RunKind.java〕〔FACT｜RunSemantics.java〕〔FACT｜BatchDependencyGuard.java〕〔FACT｜ReadinessService.java〕

#### 三条数据通道

| 通道 | 存储 | 写入方 | 生命周期 |
|---|---|---|---|
| ① 服务侧运行态 | Postgres `lake_batch.batch_runs`（非湖表，含 `logical_date`/`run_kind`/`run_seq`/`failure_class`） | lake-service `JdbcRunStateStore` | 多实例共享，重启不丢 |
| ② 共享日志尾部 | Postgres `lake_batch.batch_log_lines` | 执行器 → `JdbcLogStore` | 每 run 留尾 2000 行，7 天 |
| ③ 湖表历史归档 | Iceberg `ops.batch_runs`（经 Trino 读，含运行元数据列） | **spark-batch** `RunRecordWriter` | 长期、跨进程的权威归档 |

〔FACT｜StateDbTables.java〕〔FACT｜JdbcLogStore.java〕〔FACT｜RunStateStore.java〕

**治理旁路**：`QualityJob` / `RetentionJob` / `ReadinessJob`+`ReadinessScanJob` / `LineageWriter` / `LayerWriteRecordWriter` 分别写 `ops.dq_results` / `ops.retention_audit` / `ops.data_readiness` / `ops.lineage_runs` / `ops.layer_writes`，`all` 链路已串入 quality。〔FACT｜LakeTables.java〕〔FACT｜BatchApp.java〕

#### 主链路（提交到终态）

```mermaid
sequenceDiagram
    participant UI as JobsView
    participant Ctl as BatchController
    participant Svc as BatchJobService
    participant PG as lake_batch.batch_runs
    participant D as JobDispatcher
    participant E as LocalProcessJobExecutor
    participant BP as BatchApp 子进程
    participant LK as Iceberg ops.*

    UI->>Ctl: POST /api/batch/{job} {idempotencyKey, logicalDate, runKind}
    Ctl->>Svc: submit(job, key, logicalDate, runKind)（offload blocking）
    Svc->>Svc: 白名单→逻辑日/run_kind→RunSemantics 算 run_seq→幂等命中?→依赖门→就绪门→RunIds.generate→模板拼命令(含 --ingest-source/--logical-date/--run-kind)→建日志目录
    Svc->>PG: 提交锁内 insert(QUEUED, owner=本实例, run_seq)
    Svc-->>UI: 202 + BatchRun
    UI->>UI: follow(id) 建 SSE（含 10s Ping）
    loop 每 1s
        D->>PG: 失租约清理(先停后抢) → batch_counters 条件加一(总并发 + 回填并发) + SKIP LOCKED 认领 → QUEUED→RUNNING
        D->>PG: 抢订单管道租约 batch_pipeline_locks(orders)；抢不到回滚计数
        D->>E: executor.start(注入 BATCH_RUN_ID/BATCH_RUN_LOG/LOGICAL_DATE/RUN_KIND)
        E->>BP: java -cp 启动 BatchApp（注入 BATCH_LOGICAL_DATE/BATCH_RUN_KIND）
        BP->>BP: RunIds.resolve(BATCH_RUN_ID) → 跑 job（all 含 quality；transform 写 layer_writes）
        BP->>LK: finally 写终态 + failure_class + 血缘（失败不改退出码）
        E->>PG: 每500ms flush 日志; 退出前 flushAll 读空; 退出→completed
        E->>PG: state.finish(终态 + 归还名额 + 释放管道租约) + 审计 + 缓存失效
    end
    opt 用户取消
        UI->>Ctl: POST /api/batch/runs/{id}/cancel
        Ctl->>D: cancel(id)
        D->>PG: 先落 ABORTED（RUNNING 标 recoverable='Y'）
        D->>E: 停本地进程 / 删 K8s Job
    end
    Note over UI: BatchWatcher 推 status/log/end（+Ping）SSE；后加入的订阅者先补缓存 Status
```

**关键数据节点**：
1. **提交**：`BatchJobService.submit` 做白名单校验（`lake.batch.allowed-jobs`，默认 `LakeJobs.CHOICES` = 13 作业 + `all`）、逻辑日/运行类型解析、`RunSemantics` 判定可重复次数（不可重复作业同日只一条）、快路径幂等命中查询（状态库异常统一映射 503，不漏成 500）、依赖门（`dependencies`，同逻辑日前置成功过）与就绪门（`readiness-jobs` + TTL）、`RunIds.generate()` 生成 runId、命令模板 `bin/dev-batch.sh --job {job}` 拼命令（`ingest` / `all` / `readiness` / `readiness-scan` 自动补 `--ingest-source`，取 `lake.batch.ingest-source`；模板已带则不重复）、建日志目录；逻辑日/运行类型通过环境变量 `BATCH_LOGICAL_DATE` / `BATCH_RUN_KIND` 注入子进程（命令行不能对所有作业统一追加，`IngestJob` 日常模式会拒绝 `--logical-date`），`BatchApp.applyRunContext` 只对 readiness/backfill 补成 CLI 参数；提交锁内做「幂等查键 → QUEUED 深度检查 → 分配 run_seq → 插入」，并发重复提交只有一个胜出；深度达 `lake.batch.max-queued-jobs` 直接 429；重放已存在记录跳过依赖/就绪门。〔FACT｜BatchJobService.java#submit〕
2. **认领**：Dispatcher 每 1s 扫描，`claimNextIfSlotAvailable` 先在 `batch_counters.running` 上做条件加一（`used < max` 且回填不超过 `max-concurrent-backfill`），再按 `FOR UPDATE SKIP LOCKED` 取队首 QUEUED（H2 退回普通 SELECT + 条件 UPDATE；会写 orders 的作业需先拿到 `batch_pipeline_locks` 的 `orders` 租约，抢不到则跳过该队头找下一个可跑作业，避免队头阻塞），空队列/抢失败会连同计数一起回滚；多实例既不重复执行也不越过并发上限（默认 2）。认领时把 `started_ms` 改写成真正的执行开始时刻，原入队时刻留在 `queued_ms`；失租约的旧 owner 必须先由执行器确认停止（cancel 返回 true）才允许放锁/接管，停不掉则隔离该管道并记审计，本实例 RUNNING 丢租约立即中止。〔FACT｜JobDispatcher.java#dispatch〕〔FACT｜JdbcRunStateStore.java#claimNextIfSlotAvailable〕〔FACT｜JdbcPipelineLeaseStore.java〕
3. **执行**：本地执行器把 stdout/stderr 重定向到 `logs/batch/{id}.log`（CLI 直跑用 `BATCH_RUN_LOG` + `tee`，同一 runId 的日志路径回填到 `ops.batch_runs.log_file`；服务侧只读 `lake.batch.log-dir` 下的文件，外部写入的越界路径直接拒绝），注入 `BATCH_RUN_ID` / `BATCH_RUN_LOG`（以及逻辑日/运行类型参数）；虚拟线程循环 `waitFor(500ms)` + 每拍把新增日志按 64KB 块全部 flush 到 Postgres，退出/超时前 `flushAll` 循环读空，避免积压日志丢失；退出码 0→SUCCEEDED / 3→FAILED+RETRYABLE / 4→FAILED+BLOCKING / 其余非 0→FAILED+MANUAL / 超时→TIMEOUT / 停机→ABORTED（先落终态再杀子进程）。〔FACT｜LocalProcessJobExecutor.java#start〕〔FACT｜BatchJobService.java#logFile〕〔FACT｜RunRecordWriter.java〕〔FACT｜FailureClass.java〕
4. **终态回流**：`JobCompletionService.completed()` 写终态到运行态库、令湖表历史缓存失效、打指标与审计；`finish` 在**同一事务**里先锁 `batch_counters.running` 行，再落终态、归还名额并释放管道租约（第二步失败一起回滚）；QUEUED 取消只改状态不还名额；ABORTED（停机/失联/取消）额外写 `recoverable='Y'`；`failure_class` 由退出码映射写入（0 为 null）。〔FACT｜JobCompletionService.java#completed〕〔FACT｜JdbcRunStateStore.java#finish〕
5. **runId 对齐**：服务端生成 runId（12 位十六进制随机后缀，防同分钟撞号）→ 注入子进程 → `RunIds.resolve` 取出 → 既写 bronze 每行、又写 `ops.batch_runs` 与各治理 ops 表，二者指向同一批次；`logical_date` / `run_kind` / `run_seq` / `failure_class` 同时贯穿服务侧与湖表归档。〔FACT｜RunIds.java〕〔FACT｜BatchApp.java〕
6. **终态与日志的顺序**：发终态 SSE 前 `BatchWatcher` 先循环读空该 run 的新日志（每轮最多 100 批），本地执行器在进程退出后无上限 drain，K8s 执行器在终态写库前等日志线程读到 EOF；保证 `End` 不会先于最后一批日志到达。〔FACT｜BatchWatcher.java#drainBeforeEnd〕〔FACT｜LocalProcessJobExecutor.java#flushAll〕〔FACT｜KubernetesJobExecutor.java#awaitLogDrain〕
7. **恢复后的状态重置**：`bin/restore.sh` 执行 `sql/state/60_restore_reset.sql`：RUNNING → ABORTED + `recoverable='Y'`（等对账从湖表采纳真相）、QUEUED → ABORTED、清空临时态表（`server_locks` / `query_leases` / `query_windows` / `query_counters` / `query_events`）、`batch_counters.used=0`、释放 `batch_pipeline_locks`；幂等键/日志/审计原文/审计事件保留。〔FACT｜60_restore_reset.sql〕〔FACT｜StateDbTables.java〕

**取消流**：`POST /api/batch/runs/{id}/cancel`（需 BATCH 角色）。QUEUED 直接 `completed(ABORTED)`；RUNNING 由执行器**先落 ABORTED、再停真实资源**——本地进程 `destroyForcibly`，K8s 删 Job；已终态幂等返回。本地执行器只能杀本实例内存里的进程，多实例接管时返回 `false`，接口映射 409，避免「已取消但进程还在跑」的假状态；K8s 的 Job 名由 runId 确定性生成，跨实例/重启后也能删。停机时 `@PreDestroy` 对活动作业同样先落 ABORTED 再杀/删。〔FACT｜JobDispatcher.java#cancel〕〔FACT｜LocalProcessJobExecutor.java#cancel〕〔FACT｜KubernetesJobExecutor.java#cancel〕

**K8s 执行方式**：`executor=kubernetes` 时改为通过 K8s Job API 创建 Job（JWT 从 in-cluster ServiceAccount 读取），注入同样的环境变量；终态不再定时轮询，而是用 `watch=true` 长连接把 Job status 变化推成 NDJSON 事件，虚拟线程收到 `succeeded`/`failed` 立即回调，服务端按 `timeoutSeconds` 关流后带 `resourceVersion` 续接、410 Gone 则重新建连。每次执行包成 `ActiveK8sJob`（带一次性完成闸门）：watch 线程、取消、停机可能同时看到终态，只有第一个能写库；终态写库前先等日志线程读到 EOF（最长 2 秒），避免 SSE 先收到 End 丢最后一批日志；失败重试的退避感知停止位，取消/停机不再等满退避窗口。〔FACT｜KubernetesJobExecutor.java#watchJob〕〔FACT｜KubernetesJobExecutor.java#awaitLogDrain〕

**K8s 日志搬运**：Job 的 Pod 模板带 `lake-job=<jobName>` 标签，日志线程 watch 该标签的 PodList，拿到 Pod 名且 `status.phase` 离开 `Pending` 后用 `GET .../pods/{pod}/log?follow=true` 持续读 stdout/stderr，按 100 行/1 秒批量写进同一个 `LogStore`（`lake_batch.batch_log_lines`）；日志接口偶发 4xx（容器刚起的竞态）才短退避重试，退避感知停止位，取消/停机不再等满窗口。终态到达后先等日志读到 EOF（最长 2 秒），再置停止位并关掉 watch / follow 长连接，避免虚拟线程挂在长连接上。服务停机时 `@PreDestroy` 对每个活动 Job 先落 ABORTED，再关流并删除 Job，不留 RUNNING 孤儿等对账。这样 tail / SSE 在 K8s 模式下也从状态库读，和本地模式一致。〔FACT｜KubernetesJobExecutor.java#shipLogs〕〔FACT｜KubernetesJobExecutor.java#shutdown〕

**外部调度触发**：调度器不直接跑 Spark，而是调 `bin/scheduled-batch.sh` → `POST /api/batch/{job}`（body 带 `logicalDate` / `runKind`，同时保留兼容 header）。业务写入作业幂等键取 `lake-<job>-<逻辑日期>`（backfill 为 `lake-backfill-<job>-<日期>`），同一逻辑日重跑返回同一条运行记录；只读/审计作业每次提交都是新运行。脚本默认等终态，退出码 0/1/2/3/4 分别表示成功/MANUAL/参数错误/RETRYABLE/BLOCKING，失败时回显日志尾部。DAG 为 readiness Sensor → ingest → transform → quality → publish(show)，`maintain` / `inventory` / `backfill` 各自单独定时。详见 §4.15 与 `scheduler/README.md`。〔FACT｜bin/scheduled-batch.sh〕〔FACT｜dag_lakehouse_daily.py〕

### 4.11 运行历史读取与僵死恢复流

**读历史**：`GET /api/batch/runs` → `BatchJobService.list()` = 运行态库 `state.recent()` ∪ 湖表 `BatchHistoryService.recent()`（经 Trino 读 `ops.batch_runs`），按 id 合并、终态优先、按 started_ms 倒序。列表接口返回 ETag（内容 SHA-256），SSE 用同一个 `version()` 去重，内容没变不重复推；湖表读不到时降级为提示（`RunsView.history`），不把接口打成 500；SSE 列表用共享轮询 + 最近一帧缓存，后加入的标签页不用等下一轮 2s。湖表历史缓存回源期间若收到 `invalidate()`（终态落库/对账采纳），本次回源结果不回写缓存，避免旧快照把新终态盖回去。〔FACT｜BatchJobService.java#list〕〔FACT｜BatchJobService.java#streamList〕〔FACT｜BatchJobService.java#version〕〔FACT｜BatchHistoryService.java#recent〕〔FACT｜RunsView.java〕

**详情补探**：`get(id)` 命中状态库的 RUNNING 记录时，按 2s 节流探一次湖表终态（`archiveChecks`，最多 1000 条防泄漏）；拿到终态走 `state.finish`（顺便归还并发名额）并刷新缓存，消除「列表已成功、详情还 Running」的窗口。QUEUED 不可能有归档终态，不探测。〔FACT｜BatchJobService.java#get〕

**僵死恢复**（每 60s 对账）：心跳由 `liveRuns.snapshot()` 中的活 run 每 15s 续写；对账只挑 `heartbeat_ms < now-120s` 的 RUNNING 行——

```
staleRunning(heartbeat_ms < now - 120s，连续 stale-cycles=3 个周期仍失联才落终态，每轮最多 stale-batch=50 条) → 查湖表 ops.batch_runs
   ├─ 拿到终态 → state.finish(采纳湖表终态，归还名额、释放管道租约)
   └─ 无终态 → state.markLost("实例失联", exit_code=1, recoverable='Y')
recoverableTerminals(recoverable='Y' 且更新于 recoverable-window-minutes=360 内, 每轮最多 recoverable-batch=50 条) → 查湖表终态
   └─ 拿到 → state.adoptTerminal(覆盖服务侧 ABORTED/FAILED，不再动名额，清 recoverable)
顺便 syncRunningCounter() 按真实 RUNNING 数重算 batch_counters，修历史泄漏
顺便 purge 过期日志(log-retention-days=7) 与过期审计原文
```

〔FACT｜BatchJobService.java#reconcile〕〔FACT｜JdbcRunStateStore.java#markLost〕〔FACT｜JdbcRunStateStore.java#adoptTerminal〕〔FACT｜JdbcRunStateStore.java#syncRunningCounter〕

### 4.12 审计与可观测流

**身份与登录**：浏览器提交 `POST /api/auth/login`（公开端点，不弹原生 Basic 框）→ `auth.js` 把凭据存内存并给每个请求（含 SSE）加 Basic 头 → `GET /api/auth/session` 回显 mode/user/roles；静态账号 viewer/analyst/operator/auditor/admin，external 模式由网关注入身份头（`X-Forwarded-User` / `X-Auth-Request-User` / `X-Forwarded-Roles` + 共享密钥，角色经 `roles-allowed` 白名单过滤，未知角色丢弃并记 `auth.denied{reason=unknown-role}`）。认证失败按「账号+IP」与「IP」双维度 60s 滑动窗口限速（默认 5 次，local 与 external 都接入，external 用 IP 桶防共享密钥被爆破）。客户端地址只在直连方命中 `trusted-proxies`（CIDR，默认空=不信任任何代理）时才解析 `Forwarded` / `X-Forwarded-For`，并写入审计 `client_ip` / `client_ip_source`。〔FACT｜AuthController.java#mode〕〔FACT｜ApiAuthWebFilter.java〕〔FACT｜AuthAttemptGuard.java〕〔FACT｜TrustedProxyCatalog.java〕

- **审计多重出口（G04）**：`AuditService.record(event, actor, fields, AuditContext)` 生成 UUID eventId → ① 本机 `logs/audit.log`（独立 AUDIT logger，90 天滚动，经 `AsyncAppender` 异步落盘，兜底）；② 内存环形缓冲（最近 200 条，库不可用时降级读）；③ 共享事实源 Postgres `lake_audit.events`（`lake.audit.store=db` 默认，`file` 为回滚开关）。事件带 `roles` / `client_ip` / `request_id` / `instance_id` / `outcome` / `sql_fp` 等提升列；SQL 只写 SHA-256 前 8 字节（16 位十六进制）指纹，不写原文/口令；查询成功/失败/客户端取消分别记 `success` / `error` / `cancelled`。`AuditEventWriter` 用有界队列（默认 10000）+ 单线程虚拟线程消费者批量 insert（50 条/200ms），`seq` 与 `hash` 按单条计算保证同实例顺序；高价值事件（`auth.denied` / `auth.failed` / `table.sample` / `audit.read` / `audit.text_access` / `audit.text_hold` / `actuator.write` / `semantic.export` / `dsar.*`，以 `AuditEventWriter.HIGH_VALUE_EVENTS` 为准）由调用线程等 `write-timeout-ms`（默认 200ms）结果，失败降级不阻断业务但 `audit` 健康组件 DOWN；普通事件队满丢弃并计数 `lake_audit_dropped_total` + 记 `audit.dropped` 日志，不自动回灌。〔FACT｜AuditService.java#record〕〔FACT｜AuditEventWriter.java〕〔FACT｜AuditEventStore.java〕〔FACT｜AuditBuffer.java〕〔FACT｜lake-service/src/main/resources/logback-spring.xml〕
- **哈希链与链校验**：每条事件按 `chain_id` 连续编号 `seq`，`hash = SHA-256(canonical(...))`、`prev_hash` 指向上一条（`platform-common` 的 `AuditChainHash` 与 `AuditRetentionJob` 共用同一序列化）；应用账号 `lake_audit_app` 对 `lake_audit.events` 只有 `INSERT/SELECT`（数据库层只追加，DDL 角色定义在 `infra/postgres/audit_roles.sql`，`AuditAppendOnlyGuardTest` 静态守卫禁用 UPDATE/DELETE/FOR UPDATE）。`GET /api/audit/verify?from=&to=`（需 AUDITOR，UTC 日标签窗口，默认 7 天、上限 366 天）逐链逐条重算，返回第一个断点（`chainId/seq/expectedHash/actualHash/reason`：`seq-gap` / `prev-hash-mismatch` / `hash-mismatch` / `fields-mismatch`），`bin/audit-verify.sh` 据此以退出码 4 结束且不自动修链；窗口首条上一条不在窗口时先查库，查不到再用 `audit.purged` 证据边界对齐。〔FACT｜AuditChainService.java〕〔FACT｜AuditChainHash.java〕〔FACT｜bin/audit-verify.sh〕〔FACT｜bin/audit-append-only-check.sh〕
- **审计查询与降级**：`GET /api/audit`（QUERY|AUDITOR）走 `AuditQueryService`：`limit` 默认 100/上限 500、keyset 游标（`at_ms:event_id` base64）、`from`/`to` UTC 日标签单页跨度上限 90 天（`AUDIT_RANGE_TOO_WIDE`），按时间倒序；查库失败降级到本实例内存缓冲并返回 `source=buffer + degraded=true`；每次查询本身记一条 `audit.read`（含过滤条件指纹与返回条数，同样入链）。〔FACT｜AuditQueryService.java〕
- **审计保留期清理（唯一合法删事件路径）**：`spark-batch` 的 `--job audit-retention` 用独立维护账号 `lake_audit_maintenance`（`SELECT/INSERT/DELETE`，无 UPDATE）直连 `lake_audit.events`，不碰 Iceberg；默认 dry-run 只统计；`--execute` 必须带 `--approval <ticket>`；默认保留 180 天（`--retention-days` / `platform.audit.event-retention-days`），分批（默认 1000）删除到期且 `legal_hold=false` 的事件，`legal_hold=true` 永不删且所在链整链暂缓清理；每批同一事务内先写 `audit.purged` 证据行（记被删区间 `chain_id/last_seq/last_hash`、条数、审批号、保留期）再删，删除失败回滚证据；证据行自身不参与后续清理，删前缀后链校验靠它对齐；`--execute` 缺审批抛 `BlockingJobException` 退出码 4。〔FACT｜AuditRetentionJob.java〕
- **原文保险箱**（可选，默认关闭）：开启后 SQL 经 `SqlRedactor` 启发式脱敏 → AES-GCM 加密（`eventId` 作 AAD）→ Postgres `lake_audit.query_text`，同时记录 `key_id`；密钥按 `key_id` 组成密钥环，轮换后旧原文仍可读。缺密钥/解密失败会抛错并计 `lake.audit.vault.decrypt.error`，不再伪装成 404。AUDITOR 可 `GET /api/audit/sql/{eventId}` 解密调阅、`POST .../hold` 置法律保全跳过 TTL，每次调阅/保全再写一条 `audit.text_access` / `audit.text_hold`。〔FACT｜AuditTextStore.java〕〔FACT｜AuditController.java〕
- **错误码与追踪**：`ErrorCode` 枚举是错误码唯一事实源（枚举名即对外 `code`，含 HTTP 状态、`message`、`hint`、`operatorHint`，`details` 结构化），`GET /api/errors` 对外提供码表，`docs/ERROR_CODES.md` 由枚举生成并在 CI 比对；所有出口共用 `ApiErrorWriter`，429/503 补 `Retry-After`；`RequestIdFilter`（最先）写 `X-Request-Id` 与 exchange attribute/MDC，错误体 `traceId`、访问日志、响应头同源。5xx 固定文案、异常原文只进日志（4xx 用 info 打 code/traceId/operatorHint）。〔FACT｜ErrorCode.java〕〔FACT｜ErrorMapper.java〕〔FACT｜ApiErrorWriter.java〕〔FACT｜RequestIdFilter.java〕
- **指标**：Micrometer 埋点同时经 `/actuator/metrics`（人看）与 `/actuator/prometheus`（抓取，需 BATCH 角色）暴露；内置 `micrometer-registry-prometheus`，名字含 `lake.query.*` / `lake.batch.*` / `lake.auth.denied` / `lake.auth.failed` / `lake.audit.*` / `lake_iceberg_*` / `lake_governance.*`。SLI/SLO 与 **8 条告警规则**（5 条核心 + 新鲜度超时 + ERROR 质量失败 + WARN 质量失败）、质量告警带 `owner` 标签路由、`infra/alertmanager/alertmanager.yml.example` 模板见 `docs/OBSERVABILITY.md` 与 `infra/prometheus/rules/lake-slo.yml`。〔FACT｜LakeMetrics.java〕〔FACT｜infra/prometheus/rules/lake-slo.yml〕〔FACT｜infra/alertmanager/alertmanager.yml.example〕
- **湖表指标采集**：`IcebergTableMetrics` 每 60s 经 Trino 查 `iceberg.lake."{table}$files"` / `$snapshots`，写 5 个带 `table` 标签的 gauge：`files` / `avg_file_size_bytes` / `total_size_bytes` / `snapshots` / `last_committed_epoch_ms`；Trino 没起或表不存在时保留上次值。〔FACT｜IcebergTableMetrics.java〕
- **治理指标**：`GovernanceMetrics` 每 60s 从 `IcebergTableMetrics.snapshot()` 的 `committed_at` 换算新鲜度小时数并对 `GovernanceCatalog` 的 SLA 打 gauge（`lake.governance.freshness.hours` / `freshness.sla.hours`，无快照补 -1 由规则跳过），从 `DqResultService.latestPerCheck()`（按 scope 选区）取最新质量结果打 `lake.governance.dq.failed{check,severity,owner}`，`owner` 由 `QualityOwnerService` 从检查项来源表查 `GovernanceCatalog` 派生；读失败保留上次值不清零；质量恢复时 gauge 清零告警自动消。〔FACT｜GovernanceMetrics.java#gauge〕〔FACT｜QualityOwnerService.java〕
- **监控栈**：可选 `monitoring` profile 起 Prometheus（host 网络，抓 `127.0.0.1:8088`，`basic_auth` 用户名 `operator` + `password_file` 读忽略文件 `operator_password`，由 `bin/infra.sh up monitoring` 按 `LAKE_PROMETHEUS_PASSWORD` 生成）与 Grafana（数据源/面板自动装载，9 个 panel）。〔FACT｜infra/docker-compose.yml〕〔FACT｜infra/prometheus/prometheus.yml〕〔FACT｜bin/infra.sh〕

### 4.13 前端控制台流（lake-ui）

- **查询台**：SQL 来源优先级 = URL `?sql=` > `store.draftSql`（表浏览跳转）> localStorage > 空；执行走 `POST /api/query/stream` + SSE；离开页面 `AbortController.abort()` 取消流；网络/流错误按错误码（`CLIENT_NETWORK` / `CLIENT_STREAM_ERROR` 等前端伪码）展示。〔FACT｜QueryView.vue〕
- **表浏览**：`/api/tables` 拿清单 → 合并 `/api/governance/assets` 的敏感级别/新鲜度徽标（失败仅隐藏徽标不挡采样）→ 点表 `/api/tables/{t}/sample` 按角色读脱敏视图；「在查询台打开」写 `store.draftSql` 后跳转。〔FACT｜TablesView.vue〕
- **批作业**：作业卡片来自 `/api/config` 下发的 `LakeJobs.visible(allowedJobs)`（含 `cliOnly` / `featured` / 运行语义）；提交 POST，列表走 `GET /api/batch/runs/events` 的 SSE、日志走 `GET /api/batch/runs/{id}/events` 的 SSE（两者均 1/2/4/5s 退避重连），后台标签页断流；列表展示逻辑日（`YYYY-MM-DD`）、运行类型（日常/回填）与失败分级；RUNNING 作业可确认后 `POST /api/batch/runs/{id}/cancel`，成功后主动停流并刷新列表。〔FACT｜JobsView.vue〕〔FACT｜api.js〕
- **到达与处理页**：`#/pipeline` 只读消费 `POST /api/pipeline/calendar` 与 `GET /api/pipeline/days/{date}`，默认 14 个业务日/月历（按角色），60s 轮询 + `AbortController` 取消旧请求；顶部 KPI + 时间轴/月历 + 明细表 + 单日抽屉（含运行链接 `#/jobs?run=`、DQ 信号、`nextAction` 命令文本只展示不执行）；展示时区由 `/api/config` 的 `display` 下发，不在前端硬编码；日期格式化统一在 `utils.js`（年月日）。〔FACT｜PipelineView.vue〕〔FACT｜utils.js〕
- **指标页 / 配置页**：分别消费 `/api/semantics*` 与 `/api/config`；配置页只渲染服务端下发的字段（不硬编码拓扑）。〔FACT｜SemanticView.vue〕〔FACT｜ConfigView.vue〕
- **审计页**：`GET /api/audit` 分页展示共享审计事件（库不可用时降级内存缓冲并提示）；支持过滤/翻页；AUDITOR 可点进原文调阅与法律保全、查看链校验（`/api/audit/verify`）。〔FACT｜AuditView.vue〕
- **治理页**：消费 `/api/governance/{assets,dq,dq/trend,lineage,retention}` 端点，展示资产档案、质量失败项与证据（含逻辑日、负责人）、趋势点（可按检查项看按日 observed/threshold，点击跳 run）、血缘与保留卡片；空结果分成「还没有检查结果」与「最近没有失败项」两种文案。〔FACT｜GovernanceView.vue〕
- **登录页**：`App.vue` 在 `auth.status !== 'authenticated'` 时只渲染 `LoginView`，提交 `/api/auth/login` 后凭据进内存。〔FACT｜App.vue〕

### 4.14 即席查询流（lake-adhoc：官方 trino-jdbc + SqlParams）

```
bin/trino-query.sh --sql-file <脚本> [--params k=v] [--explain] [--print-only]
   → shell 把参数原样交给 java（只把 --sql=... 拆成 --sql value），不再落临时文件
   → java -cp 直起（lake-adhoc/target/classes + platform-common/target/classes + 预生成 classpath.txt）
        com.demo.lake.adhoc.TrinoQuery：
        ① PlatformConfig.load() 拿 trinoJdbcUrl()/trinoUser()/trinoSource()
           （--url > --server > PlatformConfig 的覆盖优先级）
        ② SqlParams.prepare()：SqlScript.split() 精确切句（跳过注释/字符串里的分号）
           · ${key} → value 替换；仍有残留占位符 = 缺参，整条语句跳过
           · --explain 时给语句加 EXPLAIN 前缀
        ③ TrinoClient.connect()：官方 trino-jdbc，timezone=UTC + setReadOnly(true)
        ④ 逐条 stmt.executeQuery() → ResultSet 转列/行（--limit 截断）→ TableFormatter 带边框表格
           · QueryStats 总是采集（queryId/splits/rows/peakMem），--stats 才打印
   → 输出：+----+ 边框表格（CJK 宽字符对齐由 TableFormatter 处理）
```

〔FACT｜bin/trino-query.sh〕〔FACT｜bin/build.sh〕〔FACT｜TrinoQuery.java〕〔FACT｜TrinoClient.java〕

**结果输出**：自研的 `TableFormatter`（纯显示层，约 110 行）按 code point 计算显示宽度，组合符号占 0 列、CJK/全角/emoji 占 2 列，中文表头不错位；`Timestamp` 输出 ISO-8601 绝对时刻在 `TrinoClient` 完成，不受 JVM 时区影响。这是在官方 JDBC 驱动之上唯一保留的自研显示逻辑。〔FACT｜TableFormatter.java〕〔FACT｜TrinoClient.java〕

**脱敏视图 CLI**：`bin/init-views.sh` → `com.demo.lake.adhoc.TrinoViews` 读 `LakeViews` 外置模板，在 Trino 侧 `CREATE OR REPLACE VIEW` 创建 bronze/silver 各两张视图（masked/restricted），与服务启动后异步创建的 `LakeViewDdl` 共用同一批 SQL，便于纯 Trino 环境初始化。〔FACT｜TrinoViews.java〕〔FACT｜LakeViewDdl.java〕

另有 `VerifySqlJob`（批处理侧）：读 ad-hoc 脚本 → 跳过 `@trino-only` 语句 → `TrinoDialect.toSpark()` 做最小方言适配（`date_add`→`date_sub`、`INTERVAL '1' DAY`→`INTERVAL 1 DAYS`）→ `spark.sql` 校验，不落表。〔FACT｜VerifySqlJob.java〕〔FACT｜TrinoDialect.java〕

### 4.15 外部调度触发流（Airflow / DolphinScheduler）

```
调度器（Airflow DAG / DS Shell 任务 / cron）
  → bin/scheduled-batch.sh --job <job> --date <逻辑日期> [--kind daily|backfill] [--wait|--no-wait] [--poll N] [--dry-run]
       ① 业务写入作业生成幂等键 lake-<job>-<日期>（backfill → lake-backfill-<job>-<日期>）；只读/审计作业不派生
       ② POST /api/batch/{job}（body: {logicalDate, runKind} + Idempotency-Key 兼容头）+ Basic（或网关头）
       ③ 202 + runId；同一键重跑返回同一 runId（服务日志「幂等命中」）
       ④ 轮询 GET /api/batch/runs/{id}?tail=20 直到 SUCCEEDED / FAILED / TIMEOUT / ABORTED
   → 退出码 0 成功 / 1 MANUAL / 2 参数错误 / 3 RETRYABLE / 4 BLOCKING；失败时打印 message + 日志尾部
```

```mermaid
sequenceDiagram
    participant S as 调度器
    participant CLI as bin/scheduled-batch.sh
    participant C as BatchController
    participant PG as lake_batch.batch_runs
    S->>CLI: job + 逻辑日期 (+ kind)
    CLI->>C: POST /api/batch/{job} {logicalDate, runKind} + Idempotency-Key
    C->>PG: 依赖/就绪/幂等 → 提交锁内插入 QUEUED（重复键返回旧 runId）
    C-->>CLI: 202 + runId
    loop 每 5s
        CLI->>C: GET /api/batch/runs/{id}?tail=20
        C-->>CLI: run.status / failureClass / tail
    end
    CLI-->>S: exit 0/1/2/3/4
```

**关键约束**：① 调度器只拿「提交 + 终态」两个语义，不知道 Spark 命令，也不知道 Postgres 在哪；② 幂等键按 `(job, 逻辑日, run_kind)`，业务写入作业重跑/重试不会产生第二条运行记录，可重复作业每次新运行；③ 依赖门只认「上游同逻辑日成功过」，`quality` 以退出码 4（BLOCKING）经运行依赖阻断下游；④ readiness Sensor 是**时间序列**：未就绪时重触发一次 `readiness` 作业刷新信号，上一轮未完结不叠新；失败为 BLOCKING/MANUAL 直接失败不等超时；查询引擎暂不可用先不触发；⑤ 只有退出码 3（RETRYABLE）在 DAG 命令内做有上限重试（3 次 + 退避），Airflow 层 `retries=0`；⑥ `maintain` / `inventory` / `backfill` 各自单独定时，避免和写入抢资源。详见 `scheduler/README.md`。〔FACT｜bin/scheduled-batch.sh〕〔FACT｜dag_lakehouse_daily.py〕〔FACT｜dag_lakehouse_inventory.py〕〔FACT｜dag_lakehouse_backfill.py〕〔FACT｜dag_lakehouse_maintain.py〕

### 4.16 湖表指标采集流（$files / $snapshots / 治理）

```
Trino metadata 表（iceberg.lake."{table}$files" / $snapshots）
   ← IcebergTableMetrics 虚拟线程每 60s 查一次（经 trinoDataSource，只读）
   → Micrometer gauge：lake.iceberg.files / avg_file_size_bytes / total_size_bytes / snapshots /
                       last_committed_epoch_ms（tag=table）
   → /actuator/prometheus → Prometheus 抓取 → Grafana 面板
   → GovernanceMetrics 取 committed_at 换算新鲜度 → lake.governance.freshness.* → 告警
   → GovernanceMetrics 取 ops.dq_results → lake.governance.dq.failed{check,severity,owner} → 按 owner 路由告警
   → Alertmanager（模板 infra/alertmanager/alertmanager.yml.example）按 owner 分派
```

**为什么用 Trino 而不是 Iceberg 客户端**：服务侧已经有只读 Trino 连接池，元数据表查询只是两条 SQL，不需要再引一个 Iceberg runtime 依赖（版本与 Spark 绑死，容易冲突）。表名做白名单校验（`[A-Za-z0-9_]+`），`$` 元数据表名整体加双引号；查询失败只 debug 记日志并保留上次 gauge 值。〔FACT｜IcebergTableMetrics.java〕〔FACT｜lake-service/src/main/resources/application.yml〕

---

## 5. 数据模型概览

### 5.1 核心实体关系图（ER）

```mermaid
erDiagram
    BRONZE_ORDERS ||--o{ SILVER_ORDERS : "MERGE by order_id"
    SILVER_ORDERS ||--o{ GOLD_DAILY_REVENUE : "聚合 dt/商户/品类"
    OPS_BATCH_RUNS ||--o{ BRONZE_ORDERS : "run_id 关联入湖批次"
    OPS_BATCH_RUNS ||--o{ OPS_DQ_RESULTS : "run_id 质量证据"
    OPS_BATCH_RUNS ||--o{ OPS_LINEAGE_RUNS : "run_id→snapshot_id 血缘"
    OPS_BATCH_RUNS ||--o{ OPS_RETENTION_AUDIT : "run_id 保留审计"
    OPS_BATCH_RUNS ||--o{ OPS_DATA_READINESS : "run_id 就绪/库存扫描"
    OPS_BATCH_RUNS ||--o{ OPS_LAYER_WRITES : "run_id 层写入账本"

    BRONZE_ORDERS {
        string order_id PK "带业务日期"
        string user_id
        string merchant_id
        string category
        decimal amount
        string currency
        string status "PAID/REFUNDED/CANCELLED"
        timestamp event_time "主分区 days(event_time)"
        date source_dt "入湖投递日身份分区（V12）"
        timestamp ingest_time
        string source_file
        string run_id "入湖批次"
    }
    SILVER_ORDERS {
        string order_id PK
        string user_id
        string merchant_id
        string category
        decimal amount
        string currency
        string status
        boolean is_refund
        date dt "BTREE 身份分区（V11），与 days(event_time) 一对一"
        timestamp event_time "主分区 days(event_time)"
        timestamp updated_at
        string channel "evolve 可选列（APP/MINI_APP/WEB）"
    }
    GOLD_DAILY_REVENUE {
        date dt PK "分区键"
        string merchant_id PK
        string category PK
        bigint order_cnt
        bigint buyer_cnt "跨行不可相加"
        decimal gmv
        decimal refund_amount
        decimal net_revenue
        timestamp updated_at
    }
    OPS_BATCH_RUNS {
        string run_id PK
        string job
        string command
        string status "仅终态 SUCCEEDED/FAILED"
        int exit_code
        timestamp started_at "[已废弃]"
        timestamp finished_at "[已废弃]"
        bigint duration_ms
        string log_file
        string message
        bigint started_ms "权威时间 epoch 毫秒"
        bigint finished_ms "权威时间 epoch 毫秒"
        date logical_date "逻辑日（UTC）"
        string run_kind "DAILY/BACKFILL"
        string failure_class "RETRYABLE/MANUAL/BLOCKING"
        int run_seq "同一逻辑日第几次运行"
    }
    OPS_DQ_RESULTS {
        string run_id PK
        string snapshot_id PK
        string check PK
        string severity "ERROR/WARN"
        double observed
        double threshold
        string detail
        bigint checked_ms
        date logical_date "DAY 项=逻辑日；FULL_TABLE 项=NULL"
    }
    OPS_LINEAGE_RUNS {
        string run_id PK
        string job PK
        string table_name PK
        string snapshot_id "可时间旅行"
        bigint recorded_ms
    }
    OPS_RETENTION_AUDIT {
        string run_id PK
        string event PK
        string table_name PK
        boolean dry_run
        int partitions
        bigint row_count
        bigint audited_ms
        string detail
    }
    OPS_DATA_READINESS {
        string source PK "逻辑源，如 orders"
        date logical_date PK "逻辑日（UTC）"
        string check_kind "GATE=调度闸门；INVENTORY=库存扫描"
        boolean ready
        string reason
        bigint file_count
        timestamp latest_event_time
        bigint checked_ms "检查时刻 epoch 毫秒（最新一条生效）"
        string run_id
        bigint bytes "INVENTORY：parquet 总字节"
        bigint arrived_ms "INVENTORY：到达时刻 epoch 毫秒"
        string arrival_basis "SUCCESS_MARKER / FILE_MTIME / NULL"
    }
    OPS_LAYER_PROGRESS {
        date logical_date PK "老表：首次完成记账"
        string layer PK "DWD / ADS"
        bigint first_done_ms
        string first_run_id
        bigint recorded_ms
    }
    OPS_LAYER_WRITES {
        date logical_date PK "业务日 dt（UTC）"
        string layer PK "DWD / ADS"
        string run_id PK "写入该层的 transform run"
        bigint written_ms "本轮写完时刻 epoch 毫秒"
        boolean first_done "首次完成=true；重写=false"
        bigint recorded_ms "落账时刻"
    }
```

列清单来自 `platform-common/src/main/resources/sql/ddl/{10,20,30,40,50,55,60,70,80,85}_*.sql`；`ops.layer_progress` 为老表，V13 已把首次完成记录搬进 `ops.layer_writes`。

### 5.2 运行态库表（Postgres，服务私有）

```mermaid
erDiagram
    LAKE_BATCH_RUNS ||--o{ LAKE_BATCH_LOG_LINES : "run_id"
    LAKE_BATCH_RUNS ||--o| IDEMPOTENCY : "run_id"
    LAKE_BATCH_RUNS ||--o{ QUERY_LEASES : "并发名额租约"
    BATCH_COUNTERS ||..|| LAKE_BATCH_RUNS : "running 计数闸门"

    LAKE_BATCH_RUNS {
        string run_id PK
        string job
        string command
        string status "QUEUED/RUNNING/SUCCEEDED/FAILED/TIMEOUT/ABORTED"
        string owner "实例 ID, 心跳/认领用"
        bigint heartbeat_ms
        bigint started_ms "认领时改写为执行开始时刻"
        bigint queued_ms "入队时刻，算排队耗时"
        bigint finished_ms
        string handle "外部句柄(PID/K8s Job)"
        string recoverable "'Y'=服务侧终态，等湖表覆盖"
        date logical_date "逻辑日（UTC）"
        string run_kind "DAILY/BACKFILL"
        string failure_class "RETRYABLE/MANUAL/BLOCKING"
        int run_seq "同一 (job, logical_date, run_kind) 第几次运行"
    }
    LAKE_BATCH_LOG_LINES {
        string run_id PK
        int seq PK
        string line "每行截断 2000 字符"
        bigint at_ms
    }
    IDEMPOTENCY {
        string idem_key PK
        string run_id
    }
    BATCH_COUNTERS {
        string name PK "running"
        int used "条件加一/减一，多实例共享并发上限"
    }
    QUERY_LEASES {
        string lease_key PK
        string actor
        bigint expires_ms
    }
    QUERY_EVENTS {
        string event_id PK
        string actor
        bigint at_ms
        string note "老数据保留，新逻辑不再写入"
    }
    QUERY_WINDOWS {
        string client PK
        bigint bucket_ms PK "一秒一桶，60 桶覆盖滑动窗口"
        int used
    }
    QUERY_COUNTERS {
        int shard PK
        int used "分片并发计数，取代全局行锁"
    }
    SERVER_LOCKS {
        string lock_key PK
        string owner
        bigint expires_ms
    }
    BATCH_PIPELINE_LOCKS {
        string lock_key PK "管道键，如 orders"
        string owner_run_id "持有它的 batch_runs.run_id；NULL=空闲"
        bigint acquired_ms
        bigint updated_ms
    }
    LAKE_AUDIT_EVENTS {
        string event_id PK
        string chain_id "实例链"
        bigint seq "链内连续序号"
        bigint at_ms "epoch 毫秒"
        string event
        string actor
        string roles
        string client_ip
        string request_id
        string outcome
        string sql_fp
        text fields_json
        string instance_id
        string prev_hash
        string hash
        boolean legal_hold
    }
    LAKE_AUDIT_QUERY_TEXT {
        string event_id PK
        string actor
        string client_ip
        bigint at_ms
        bigint expires_at
        boolean legal_hold
        string key_id "密钥轮换"
        boolean redacted
        bytes nonce
        bytes payload "AES-GCM 密文"
    }
```

〔FACT｜sql/state/20_query_leases.sql〕〔FACT｜sql/state/21_query_events.sql〕〔FACT｜sql/state/24_query_windows.sql〕〔FACT｜sql/state/25_query_counters.sql〕〔FACT｜30_batch_runs.sql〕〔FACT｜35_batch_counters.sql〕〔FACT｜sql/state/33_idempotency.sql〕〔FACT｜sql/state/36_batch_runs_add_queued.sql〕〔FACT｜sql/state/37_batch_runs_add_recoverable.sql〕〔FACT｜sql/state/38_batch_runs_add_logical_date.sql〕〔FACT｜sql/state/39_batch_runs_add_run_kind.sql〕〔FACT｜sql/state/41_batch_runs_add_failure_class.sql〕〔FACT｜sql/state/43_batch_runs_add_run_seq.sql〕〔FACT｜sql/state/46_batch_pipeline_locks.sql〕〔FACT｜sql/state/50_query_text.sql〕〔FACT｜sql/state/51_audit_events.sql〕〔FACT｜sql/state/52_audit_events_indexes.sql〕〔FACT｜sql/state/60_restore_reset.sql〕〔FACT｜StateDbTables.java〕〔FACT｜StateDbDdl.java#idempotency〕

> 幂等键在独立表 `lake_batch.idempotency`，不在 `batch_runs` 里；状态库迁移链为 31 索引、32 handle、33 幂等、34 状态索引、35 调度计数、36 queued_ms、37 recoverable、38 logical_date、39 run_kind、41 failure_class、43 run_seq、45 删旧索引、46 管道租约、50 原文保险箱、51/52 审计事件表与索引、60 恢复重置。限流滑动窗口落在 `query_windows`、并发名额落在 `query_counters`，`query_events` 只保留老数据；批作业并发名额落在 `batch_counters`，由认领条件加一、终态条件减一；管道互斥落在 `batch_pipeline_locks`（按管道键而非作业名，`owner_run_id` 空=空闲，有效性由 `batch_runs.status=RUNNING + heartbeat_ms` 推导，不存第二个 TTL）。审计事件在独立 schema/表 `lake_audit.events`（`(chain_id, seq)` 唯一约束、`legal_hold` 保护），由 `lake.audit.db.*` 独立连接池（应用账号只 INSERT/SELECT），`auto-ddl=false` 时不建表只探测。服务启动时 `JdbcRunStateStore` 按 `information_schema` 幂等补齐新列并预置管道锁行，同时从真实 RUNNING 记录重算一次 `batch_counters.running`。〔FACT｜JdbcRunStateStore.java#ensureColumn〕〔FACT｜JdbcRunStateStore.java#init〕〔FACT｜AuditEventStore.java〕〔FACT｜JdbcPipelineLeaseStore.java〕

### 5.3 关键字段说明

| 字段 | 所在 | 说明 |
|---|---|---|
| `run_id` | bronze / ops.batch_runs / 各治理 ops 表 / lake_batch.batch_runs | 跨模块贯穿的批次标识，服务端与 spark-batch 共用 `RunIds.generate()`；12 位十六进制随机后缀防同分钟批量撞号。〔FACT｜RunIds.java〕 |
| `started_ms`/`finished_ms` | ops.batch_runs；lake_batch.batch_runs | **权威时间**，epoch 毫秒，绝对时刻不受时区影响；旧 `started_at/finished_at` 墙钟列已废弃。运行态库里 `started_ms` 在认领时改写成执行开始时刻，入队时刻看 `queued_ms`。〔FACT｜sql/ddl/40_ops_batch_runs.sql〕〔FACT｜JdbcRunStateStore.java#claimNextIfSlotAvailable〕 |
| `queued_ms` | lake_batch.batch_runs | 入队时刻；排队耗时 = `started_ms - queued_ms`，执行耗时只看 `started_ms`→`finished_ms`，两者不再混在一个字段里。〔FACT｜sql/state/36_batch_runs_add_queued.sql〕 |
| `recoverable` | lake_batch.batch_runs | `'Y'` 表示终态由服务侧（失联/停机/取消）写入，不是作业进程自己报的；对账或详情补探拿到湖表终态后用 `adoptTerminal` 覆盖并清标记，覆盖时不再动并发名额。〔FACT｜sql/state/37_batch_runs_add_recoverable.sql〕〔FACT｜JdbcRunStateStore.java#adoptTerminal〕 |
| `buyer_cnt` | gold | （商户,品类）粒度去重用户数，**跨行相加是"人次"不是全站买家数**。〔FACT｜sql/ddl/30_gold_daily_revenue.sql〕 |
| `event_time` | bronze/silver | 隐藏分区 `days(event_time)` 的来源，迟到数据进正确历史分区。〔FACT｜sql/ddl/10_bronze_orders.sql〕〔FACT｜sql/ddl/20_silver_orders.sql〕 |
| `snapshot_id` | ops.lineage_runs / ops.dq_results | 取 Iceberg 元数据里 `committed_at` 最新的快照；Iceberg 1.11 的 snapshot_id 是随机 UUID，不能用 `max()`。〔FACT｜sql/ddl/60_ops_lineage_runs.sql〕 |
| `log_file` | ops.batch_runs | CLI 直跑时由 `BATCH_RUN_LOG` 环境变量回填，重启后仍可 tail。〔FACT｜RunRecordWriter.java〕 |
| `logical_date` / `run_kind` / `run_seq` | ops.batch_runs；lake_batch.batch_runs | 运行归因三件套：算哪天的数、日常还是回填、同日第几次；唯一性由作业 `RunSemantics` 决定（业务写入同日仅 1 条，只读/审计递增 `run_seq`）。〔FACT｜RunKind.java〕〔FACT｜RunSemantics.java〕 |
| `failure_class` | ops.batch_runs；lake_batch.batch_runs | 退出码映射：0 无分级、3 RETRYABLE、4 BLOCKING、其余非 0 MANUAL；调度器据此决定重试/阻断/转人工，成功为 NULL。〔FACT｜FailureClass.java〕 |
| `source_dt` | bronze_orders | 上游落地日（从 `source_file` 的 `dt=` 段解析），入湖账按它聚合；与 `days(event_time)` 分区允许不一致（迟到数据落历史分区但投递日仍是当天）。V12 起作为身份分区。〔FACT｜sql/ddl/10_bronze_orders.sql〕〔FACT｜IngestSql.java〕 |
| `check_kind` / `bytes` / `arrived_ms` / `arrival_basis` | ops.data_readiness | 双轨标识（GATE/INVENTORY）与库存观测字段；`arrival_basis` 标明到达时刻可信度（`FILE_MTIME` 仅参考不参与 SLA）。〔FACT｜sql/ddl/55_ops_data_readiness.sql〕 |
| `first_done` / `written_ms` | ops.layer_writes | DWD/ADS 每次真实写入一行，`first_done` 区分首次完成与重写；服务端据此给出页面「几点跑完、哪次运行写的」。〔FACT｜sql/ddl/85_ops_layer_writes.sql〕 |
| `chain_id` / `seq` / `prev_hash` / `hash` | lake_audit.events | 审计哈希链列；应用账号只追加，删除只由 `audit-retention` 维护账号分批执行并先写 `audit.purged` 证据。〔FACT｜sql/state/51_audit_events.sql〕〔FACT｜AuditChainHash.java〕 |

---

## 6. 关键设计决策（ADR 风格）

### ADR-1：行级写一律 CoW（copy-on-write），不用 MoR
- **背景**：Trino（读侧）处理 MoR 的 delete file 跨引擎易踩坑，版本不齐会静默出错。〔FACT｜README.md〕
- **采用**：CoW，`format-version=2`，`write.merge/update/delete.mode=copy-on-write`。
- **后果**：写放大；如需 MoR 可打开 `platform.write-mode=merge-on-read`（两端版本都验证过后）。

### ADR-2：ODS/DWD 用 `days(event_time)` 隐藏分区，不用入湖日期；另加身份分区做查询裁剪
- **背景**：上游按 `dt` 分目录，但业务关心事件时间；迟到数据若按入湖日期分区会错位。管道看板按投递日（入湖账）、按 `dt` 聚合 silver 时又各自需要裁剪。
- **采用**：主分区仍按事件时间路由（迟到数据进正确历史分区，SQL 不显式指定）；V12/V11 再给 bronze 加 `source_dt`、silver 加 `dt` 两个**身份分区**（与 `days(event_time)` 一对一，分区数不增长；老文件由 `maintain` 重写逐步收敛；`InitJob` 靠 `TablePartitioning` 幂等演进）。〔FACT｜README.md〕〔FACT｜sql/migrate/V11__silver_add_dt_partition.sql〕〔FACT｜sql/migrate/V12__bronze_add_source_dt_partition.sql〕
- **后果**：新写入按新 spec 落分区；历史文件在重写前仍可能全表扫描，这是已知限制（`docs/PIPELINE_CALENDAR_DESIGN.md` §12）。

### ADR-3：去重用 `MERGE` + `row_number()`，不做全量覆盖
- **背景**：3% 重复单、10% 迟到数据需要修正，全量覆盖代价太大。
- **采用**：按 order_id 取最新事件，`WHEN MATCHED AND s.event_time > t.event_time` 只更新变化行，只扫近 N 天分区。〔FACT｜README.md〕
- **后果**：修正代价被限制在变化行与近 N 天分区。

### ADR-4：时间是权威 epoch 毫秒，数据口径全 UTC、展示时区单点
- **背景**：墙钟时间列在不同 JVM/会话时区下会让历史列表偏移（如 8 小时）；页面「今天」若由前端各自加偏移，会与服务端默认窗口、到期判定漂移。
- **采用**：`ops.batch_runs.started_ms/finished_ms` 等直接存绝对时刻；配合 `spark.sql.session.timeZone=UTC`、JDBC `timezone=UTC`；业务日/分区/到期一律 UTC 日标签；唯一展示时区定义在 `PlatformConfig.DEFAULT_DISPLAY_ZONE` / `displayZone()`（默认 `Asia/Shanghai`），经 `/api/config` 的 `display.offsetMinutes` 下发前端，前端不硬编码偏移；时间规则由 `TimeSemanticsGuardTest` 守门（见 `docs/TIME_SEMANTICS.md`）。〔FACT｜PlatformConfig.java〕〔FACT｜QueryController.java#config〕
- **后果**：湖表与接口口径与时区无关，页面按北京时间展示日界；`LocalDate` 作为 HTTP/service 日期参数类型，非法日期统一映射 `BATCH_KEY_INVALID`。

### ADR-5：批作业用子进程，不在 Web 容器里养 SparkSession
- **背景**：SparkSession 塞进 Spring 应用会让内存/线程/崩溃隔离变差。〔FACT｜README.md〕
- **采用**：Web 层只提交命令、`local` 起子进程（默认）或 `kubernetes` 提 Job；换 yarn 只改 `command-template`。
- **后果**：多一层进程边界，但隔离性、可替换性好。

### ADR-6：作业走调度器，提交只落 QUEUED；归因与「能跑几次」解耦
- **背景**：请求线程直接 fork 会无限制并发、无法排队；把「同一天一条」压进日期字段会挡住只读/审计作业的正常重跑；绕过调度器直接 POST 又会破坏 DAG 顺序与就绪前提。〔FACT｜README.md〕
- **采用**：提交只落一条 QUEUED；`logical_date` / `run_kind` 只做归因，「同日能跑几次」由作业 `RunSemantics` 声明（可重复作业分配递增 `run_seq`，业务写入作业同日仅一条、失败原地重排）；提交锁内做幂等 → 深度检查 → 插入，深度满 429；依赖门只认「上游同逻辑日成功过」，就绪门读 `ops.data_readiness` GATE 信号（过期/无信号 fail closed）；Dispatcher 在 `batch_counters` 上条件加一拿名额（总并发 + 回填并发）、用 `FOR UPDATE SKIP LOCKED` 取队首，再抢管道租约 `batch_pipeline_locks`（按管道键，抢不到跳过队头）。〔FACT｜RunSemantics.java〕〔FACT｜BatchJobService.java#submit〕〔FACT｜BatchDependencyGuard.java〕
- **后果**：只读巡检可反复跑、写业务表的一天只一条；认领依赖数据库原子 UPDATE，空队列/抢失败回滚计数，多实例共享同一上限；依赖门配置由启动期 `BatchDependencyGuard` 校验（成环/空依赖/与 DAG 直接前置不一致直接拒绝启动）。

### ADR-7：服务无状态，RUNNING 写 Postgres，历史归档写湖表，管道写入互斥靠租约
- **背景**：RUNNING 放内存会导致服务重启/多实例看不到同一份列表；同时 ingest/transform/quality 等读写同一批 orders 表，只靠全局并发数无法防止跨作业交错（半写入的 silver 被 quality 检查出假 PASS）。〔FACT｜README.md〕
- **采用**：运行态写 `lake_batch.batch_runs`（只给 `liveRuns` 快照里仍活着的 run 每 15s 续心跳）；湖表 `ops.batch_runs` 作跨引擎长期归档；`heartbeat_ms < now-120s` 且连续 `stale-cycles` 个周期拿不到湖表终态的僵死作业落「实例失联」。服务侧产生的终态（失联/停机/取消）标 `recoverable='Y'`，对账在窗口内（默认 360 分钟、每轮最多 50 条）用湖表终态覆盖；详情读到 RUNNING 时也按 2s 节流补探一次归档。会读写 orders 的作业（`LakeJobs.lockKeyOf`，含 quality，只读 show/readiness 不参与）必须持有 `orders` 管道租约；失效 owner 必须先由执行器确认停止才放锁，停不掉则隔离该管道并审计（`batch.lease_quarantined`），本实例丢租约立即中止。
- **后果**：引入 Postgres 依赖，但对账机制保证最终一致；`adoptTerminal` 不再重复归还名额；租约按管道键（不是按作业名），新增作业只需在 `LakeJobs` 登记所属管道；「先杀后抢」避免双写窗口。

### ADR-8：长任务用 SSE，不用轮询
- **背景**：前端定时打接口浪费且延迟高。〔FACT｜README.md〕
- **采用**：查询结果与作业跟踪各用一条长连接推到底（作业流另有 10s Ping）；客户端断开时 `stmt.cancel()` / 停日志游标。
- **后果**：服务端需维护流生命周期，但体验与资源更优。

### ADR-9：有语义层，口径只维护一份
- **背景**：同一指标在多处写不同 SQL 会导致口径不一致（退款率曾在语义层与 ad-hoc 脚本出现两种表达式，现已统一）。〔FACT｜README.md〕
- **采用**：`SemanticCatalog` 集中定义口径，调用方只能选指标/白名单维度/过滤，服务端生成 SQL 并执行；`SemanticSqlRenderer` 支持 Trino/Spark 两方言下推。
- **后果**：新增指标需改 common 代码重新构建（编译期硬编码）。

### ADR-10：SQL 默认只读 + 配额 + 诊断式错误
- **背景**：对外暴露「能跑任意 SQL」的接口太危险；慢查询会拖垮服务。〔FACT｜README.md〕
- **采用**：`SqlGuard` 白名单（含 `EXPLAIN ANALYZE` 内层递归校验、quote-aware 注释剥离与只数引号外分号，`allowWrites` 可显式放开）、落 Postgres 的全局并发 + 单账号滑动窗口（超限 429，多实例共享额度）、Trino 不可用返回 503 并提示「先起 Trino」、`initializationFailTimeout=-1` 让服务照常启动；结果再加一道 `max-result-chars` 字符预算，客户端断开时取消语句并记 `cancelled` 审计；SSE 在首事件前仍返回真实状态码。
- **后果**：demo 级防护，生产需网关/IdP 接管认证；行数上限管不住宽行，字符预算专门兜 JSON/SSE 缓冲的内存上界。

### ADR-11：即席查询用官方 trino-jdbc 薄封装，不依赖外部 CLI
- **背景**：原自研 CLI 协议层重复造轮子；官方 CLI 需本地二进制/容器访问，远端只开 JDBC 端口时失效，非 TTY 输出还要脏适配。
- **采用**：`SqlParams`（platform-common，复用 `SqlScript.split()` 做 `${var}` 替换 + 缺参跳过）+ `TrinoClient`（官方 trino-jdbc）+ `TableFormatter`（纯显示层）+ `TrinoViews`（视图 CLI）。`bin/trino-query.sh` 只做 `java -cp` 参数转发，classpath 由 `bin/build.sh` 预生成。〔FACT｜SqlParams.java〕〔FACT｜TrinoQuery.java〕
- **后果**：客户端截断/中文对齐/`--stats` 全部保留；唯一自研部分是显示层，不涉及 Trino 协议实现。

### ADR-12：外部调度经服务 API 触发，不直连 Spark
- **背景**：直接调 `spark-submit` 会绕过白名单、幂等、配额与运行态。
- **采用**：`bin/scheduled-batch.sh` 以 `(job, 逻辑日期, run_kind)` 生成幂等键调 REST（只读/审计作业不派生）；调度器只关心退出码 0/1/2/3/4（成功/MANUAL/参数错/RETRYABLE/BLOCKING），只有 3 重试；DAG 自带 readiness Sensor、publish(show) 与独立 inventory/backfill/maintain。〔FACT｜bin/scheduled-batch.sh〕〔FACT｜FailureClass.java〕
- **后果**：调度器与执行引擎解耦；业务写入作业同一逻辑日重跑不会重复执行；服务侧依赖门与 Airflow DAG 互为纵深防御（启动期校验两处一致）。

### ADR-13：生产鉴权用网关外部模式，fail closed
- **背景**：demo 静态 Basic 账号不能上生产；服务直接暴露公网时身份头可伪造。
- **采用**：`lake.security.mode=external`，只信任带共享密钥的网关注入头，缺密钥/错密钥/缺身份头一律拒绝；身份头按字符集白名单校验，角色经 `roles-allowed` 过滤；认证失败按账号+IP/IP 双维度限速；转发头只在直连方命中 `trusted-proxies` 时解析；Trino LDAP + 视图分级授权，HMS 用 Ranger 模板；审计应用账号 `lake_audit_app` 只 INSERT/SELECT，清理走独立维护账号。〔FACT｜infra/trino/auth/rules.json〕〔FACT｜ApiAuthWebFilter.java〕〔FACT｜docs/SECURITY.md〕
- **后果**：鉴权边界移到网关，共享密钥、角色白名单与代理 CIDR 要三处对齐；`bin/security-smoke.sh` 验收认证头契约与限速。详见 `docs/SECURITY.md`。

### ADR-14：湖表指标走 Trino 元数据表，不引 Iceberg 客户端
- **背景**：服务已持 Trino 只读连接池；再引 Iceberg runtime 会与 Spark 版本绑死并增加 fat jar 体积。
- **采用**：`IcebergTableMetrics` 用两条 SQL 查 `$files` / `$snapshots`，写 5 个 Micrometer gauge；`GovernanceMetrics` 复用其 `committed_at` 算新鲜度。〔FACT｜IcebergTableMetrics.java〕
- **后果**：指标有最多一个采集周期的延迟；查询失败不影响服务，面板接受「上次值」。

### ADR-15：存储清理分三层，不用 bucket 过期删当前数据
- **背景**：旧元数据、崩溃遗留分片、过期快照孤儿文件，单靠任何一层都清不干净。
- **采用**：表属性（`delete-after-commit` + `previous-versions-max=20`）管元数据；bucket lifecycle 只清未完成分片/非当前版本/staging；`remove_orphan_files` 做引用感知的数据文件清理。〔FACT｜infra/storage/lifecycle.json〕
- **后果**：绝不能在 `warehouse/` 前缀设当前对象 `Expiration`，否则会删掉 Iceberg 仍引用的文件。详见 `docs/STORAGE.md`。

### ADR-16：血缘写在 SQL 注释 + 快照 ID 落 ops 表
- **背景**：设计级血缘（表/列依赖）与运行级血缘（具体数据版本）需要同时可查，但不应改动业务表结构。
- **采用**：`@lineage table/column` 注释随 SQL 模板外置并被 `LineageParser` 解析；运行期 `LineageWriter` 把 `run_id → table → snapshot_id` 写 `ops.lineage_runs`；快照 ID 按 `committed_at` 取最新（Iceberg 1.11 的 ID 是随机 UUID，不能用 `max`）。〔FACT｜LineageWriter.java〕
- **后果**：血缘采集是 best-effort，失败不影响作业结果；读侧合并两侧视图。

### ADR-17：保留治理默认 dry-run，删除前后都审计，破坏性操作受审批与备份门约束
- **背景**：按保留天数删分区、清过期快照/孤儿文件、删审计事件都是不可逆操作，误删代价高；同时需要可证明「谁在什么时候评估过哪些分区/为什么删」。
- **采用**：`RetentionJob` / `MaintainJob` 默认只统计/只安全压缩，`--execute` / `--cleanup` 才删除，且必须带 `--approval <ticket>` 并通过 `BackupFreshnessGuard` 新鲜备份门（manifest 覆盖目标表、`finished_ms` 在 `max-age-minutes` 内，不通过退出码 4；`legal_hold=true` 的备份禁止 retention 执行）；`audit-retention --execute` 至少要求 `--approval` 并用独立维护账号。每张表前后各写一条 `ops.retention_audit` / `maintain.cleanup.*` 审计事件（带 approval/retention/dry_run），审计写失败让作业 FAILED。〔FACT｜RetentionJob.java〕〔FACT｜MaintainJob.java〕〔FACT｜BackupFreshnessGuard.java〕
- **后果**：运维需显式加参数与审批号；`--force --reason` 仅 break-glass 且 `platform.backup.allow-force=true`；审计表成为保留/清理策略执行的证据链；恢复演练保证「清理前有可恢复备份」。

### ADR-18：结果集行数 + 字符数双预算，防宽行撑爆内存
- **背景**：`max-rows` 管不住宽行——1000 行 × 1MB 的 JSON 也能把同步响应或 SSE 的 BUFFER 撑到 GB 级。
- **采用**：新增 `lake.query.max-result-chars`（默认 16 MiB），同步读结果与流式发批在入缓冲前累计字符数，超预算即置 `truncated=true` 并提前结束；同步与流式共用同一实现。〔FACT｜QueryService.java#read〕〔FACT｜LakeProperties.java〕
- **后果**：宽行结果会被提前截断，调用方看到 `truncated=true`；预算是近似内存上界，不按实际序列化字节精确计算。

### ADR-19：服务侧终态先落库、可被湖表终态覆盖
- **背景**：服务停机、实例失联、用户取消时，作业进程可能还没写湖表终态；若把服务侧状态当最终结论，会永久丢失真实结果。反过来，若一直保留 RUNNING，又会污染列表。
- **采用**：取消/停机/失联先写 ABORTED/FAILED 并标 `recoverable='Y'`，同时归还并发名额；对账在窗口内（默认 6 小时、每轮 50 条）查湖表终态，命中后用 `adoptTerminal` 覆盖（不再动名额）；详情读到 RUNNING 也按 2s 节流补探。取消必须先落终态再停进程，避免等待线程把非 0 退出码记成 FAILED。〔FACT｜JobDispatcher.java#cancel〕〔FACT｜JdbcRunStateStore.java#finish〕〔FACT｜BatchJobService.java#reconcile〕
- **后果**：状态可能出现「服务侧 ABORTED → 湖表 SUCCEEDED」的短窗口，但最终与作业真实结果一致；`recoverable` 标记与窗口参数需要随状态库迁移。

### ADR-20：审计文件写入异步化，绝不阻塞事件循环
- **背景**：鉴权过滤器等在 Netty 事件循环上调用 `AuditService.record`，同步 RollingFileAppender 的文件 IO 会堵住事件循环。
- **采用**：`AUDIT` logger 改挂 `AsyncAppender`（队列 2048、`neverBlock=true`、`discardingThreshold=0`，只有队列满才丢弃），内存环形缓冲仍同步写；审计事件库写入由独立有界队列 + 单线程虚拟线程消费者批量 insert（`AuditEventWriter`），高价值事件同步等待有超时；Reactor 另挂 `onErrorDropped` hook 记录未消费异常。〔FACT｜lake-service/src/main/resources/logback-spring.xml〕〔FACT｜AuditEventWriter.java〕〔FACT｜ReactiveConfiguration.java#installErrorDroppedHook〕
- **后果**：极端突发下文件审计可能丢尾部事件（内存缓冲仍可见最近 200 条），库写入队满丢普通事件并计数；事件循环不被阻塞；换回同步 appender 会重新引入阻塞。

### ADR-21：作业失败分级用退出码契约（0/3/4/其余）
- **背景**：调度器需要区分「可重试的瞬时故障」与「重试也没用的数据/契约错误」，否则要么重试污染、要么把人工问题拖成 Sensor 超时。
- **采用**：`BatchApp` 统一映射 `RetryableJobException`→退出码 3、`BlockingJobException`→4、其余非 0→MANUAL；`FailureClass` 在服务侧与 `ops.batch_runs` 落 `failure_class`；`scheduled-batch.sh` 原样返回退出码，Airflow 只在 3 上做有上限重试，readiness Sensor 遇 BLOCKING/MANUAL 直接失败；quality ERROR 与审批/门禁阻断都用 4。〔FACT｜FailureClass.java〕〔FACT｜BatchApp.java〕
- **后果**：退出码成为跨模块契约，新增作业必须按语义抛对应异常；调度与告警可按 `failure_class` 分流。

### ADR-22：管道互斥按管道键租约，先杀后抢
- **背景**：并发闸门只限制数量，不阻止 transform 与 quality 同时读写 silver/gold；作业名加锁无法覆盖将来同类作业。
- **采用**：`LakeJobs.lockKeyOf(job)` 把会读写同一批业务表的作业映射到管道键（当前 `orders`，含 init/ingest/transform/evolve/quality/maintain/retention/all）；认领时用 `batch_pipeline_locks` 条件 UPDATE 抢锁，抢不到跳过队头；租约有效性由 `batch_runs.status=RUNNING + heartbeat_ms` 推导；失联 owner 必须先 `executor.cancel` 确认停止才释放，停不掉保持 owner 并审计隔离；本实例 RUNNING 丢租约立即中止；终态同事务释放租约。〔FACT｜LakeJobs.java〕〔FACT｜JdbcPipelineLeaseStore.java〕〔FACT｜JobDispatcher.java〕
- **后果**：不会出现半写入表被并发检查/重写；多实例部署时租约表是跨实例唯一互斥点。

### ADR-23：到达与处理看板不建第四份进度表，靠事实源派生 + 写入账本补运行归属
- **背景**：进度表一旦重跑、回填、maintain 就会撒谎；`updated_at` 反推不出「哪次运行写完」，日常窗口重写还会抹掉首次完成时刻。
- **采用**：`ops.data_readiness` 用 `check_kind` 分 GATE（调度闸门，含 schema 抽样）与 INVENTORY（库存扫描：字节/到达时刻/到达依据）；`transform` 通过 `LayerWriteRecordWriter` 向 append-only `ops.layer_writes` 记每次真实写入（`first_done` 区分首次完成），V13 从老 `layer_progress` 迁移；`PipelineCalendarService` 按业务日 × 层派生矩阵/月历 + 对账/延迟/DQ，短 TTL + 单飞缓存、不落库；展示时区单点下发，业务日仍 UTC。〔FACT｜PipelineCalendarService.java〕〔FACT｜LayerWriteRecordWriter.java〕〔FACT｜sql/ddl/85_ops_layer_writes.sql〕
- **后果**：看板与运行历史/质量结果天然一致；历史日没有写入事件时如实退回推断口径并标注，不伪造 `run_id`；库存表膨胀由 `RetentionJob` 按 `checked_ms` 清理。

### ADR-24：质量检查契约化（observed > threshold / scope / lookback / owner）
- **背景**：不同检查项各写比较逻辑与范围谓词会让新检查项落地成本高、口径漂移；回填跳过证据行不能冒充 PASS。
- **采用**：所有检查统一「越大越差」的 `observed` 与允许上限 `threshold`（模板 `${threshold}` 渲染），范围谓词由 `QualitySql` 按 `scope`/`source`/`lookbackDays` 生成；`DAY` 项按逻辑日写结果并支持 `/api/governance/dq/trend`，`FULL_TABLE` 项只跑一次（`logical_date=NULL`）且读侧按 scope 选区；跨层对账用去重键（bronze `count(DISTINCT order_id)`）且两侧谓词逐字对齐 gold 装载口径；owner 标签由检查项来源表查 `GovernanceCatalog` 派生，告警侧只按标签路由；`QualityContractGuardTest` + golden SQL 守卫模板与契约。〔FACT｜QualityChecks.java〕〔FACT｜QualitySql.java〕〔FACT｜QualityOwnerService.java〕
- **后果**：新增检查项主要改注册表 + SQL 模板；趋势只覆盖 DAY 项；质量告警可按 owner 分派到责任人而不在规则里写人名。

### ADR-25：审计事件集中化 + 哈希链 + 保留期清理边界
- **背景**：内存/本机日志在多实例/重启后查不到完整审计；合规要求可证明「没被改」且删除有据可查。
- **采用**：`lake_audit.events` 作为事实源（应用账号只 INSERT/SELECT，数据库层只追加），`AuditEventWriter` 有界队列批量写；按 `chain_id` 连续 `seq` + `prev_hash/hash` 组成哈希链，AUDITOR 可通过 `/api/audit/verify` 与 `audit-verify.sh` 校验并定位第一个断点；清理唯一口子 `audit-retention` 用独立维护账号分批删，每批先写 `audit.purged` 证据行记录被删区间末尾 `(seq, hash)`，链校验用它对齐前缀；`legal_hold` 整链保护，`audit.purged` 不参与后续清理；列表查询 keyset 分页 + 90 天上限 + 降级内存缓冲，查询本身也写审计。〔FACT｜AuditEventStore.java〕〔FACT｜AuditChainService.java〕〔FACT｜AuditRetentionJob.java〕
- **后果**：多实例/重启后仍可审计；链校验能发现库内改动与中间缺失，但**无外部锚点/WORM 时不能宣称防篡改**（整链删除或维护账号伪造证据仍不可检出，见 `docs/SECURITY.md`）。

### ADR-26：对外错误码是契约，HTTP 状态只是传输语义
- **背景**：调用方/前端靠文案或状态码分支会在文案改写后悄悄坏掉；不同出口（异常、鉴权短路、静态 404、SSE 首帧）各自拼错误体会漂移。
- **采用**：`ErrorCode` 枚举单一事实源（域名前缀 + 原因，如 `QUERY_SQL_FAILED` / `BATCH_RUN_NOT_FOUND`），每码声明 HTTP 状态、默认文案、对外 `hint`、仅日志 `operatorHint`；领域异常实现 `CodedException` 自带 code 与 `details`；`ErrorMapper` 沿 cause 链取第一个命中项；所有出口共用 `ApiErrorWriter`（429/503 补 `Retry-After`），SSE 流已提交后只发一条 `error` 事件；`RequestIdFilter` 让响应头/错误体 `traceId`/访问日志同源；`GET /api/errors` 提供码表，`docs/ERROR_CODES.md` 由枚举生成并 CI 比对；5xx 固定文案，异常原文与运维命令只进日志；码发布后只增不改不删。〔FACT｜ErrorCode.java〕〔FACT｜ApiErrorWriter.java〕〔FACT｜ErrorMapper.java〕〔FACT｜RequestIdFilter.java〕
- **后果**：前端与外部调用方只按 code 分支；新增场景先判断是否复用既有码、差异放 `details`。

### ADR-27：备份最小实现只支持同批次冷备，恢复后必须只读校验与重置临时态
- **背景**：跨批次拼装（热点元数据配旧 warehouse）会产生看似恢复成功、实际不一致的数据；恢复后残留的 RUNNING/锁/窗口/租约会让服务状态撒谎。
- **采用**：`backup.sh` 暂停写入后生成同批次 manifest + pg dump + warehouse 对象同步 + 配置校验和（不带 `--delete`），高频元数据点单独落盘；`restore.sh` 只接受 `metadata_id == batch == backup_id`（跨批次退出码 4），按 manifest 回拷后执行 `60_restore_reset.sql`（RUNNING→ABORTED+recoverable、QUEUED→ABORTED、清空临时态表、计数归零、释放管道租约；保留幂等键/日志/审计原文/事件）；`restore-verify` 只读对比 snapshot/行数/分区/schema_hash 与语义指标，不一致退出码 4；备份门 `BackupFreshnessGuard` 约束 maintain/retention 破坏性操作。〔FACT｜bin/backup.sh〕〔FACT｜bin/restore.sh〕〔FACT｜RestoreVerifyJob.java〕〔FACT｜BackupFreshnessGuard.java〕〔FACT｜60_restore_reset.sql〕
- **后果**：RPO/RTO 目标见 `docs/BACKUP_RESTORE.md`；不做 HA/跨区复制/表级恢复/完整审批流，演练记录手工落 `docs/drills/`。

### ADR-28：质量/保留/就绪等旁路失败不改变主链路结果，但信号写入失败必须可重试
- **背景**：血缘/层写入账/审计这类旁路失败若让作业失败，会把数据已经写成功变成假失败；而 `readiness` 作业的全部价值就是发布信号，写不进去却返回 0 会让调度永远看到 STALE。
- **采用**：`LineageWriter` / `LayerWriteRecordWriter` / 流水账类写入失败只提示不改退出码；`ReadinessJob` / `ReadinessScanJob` 的信号写库失败抛 `RetryableJobException`（退出码 3），落地分区不存在等结论正常写 `ready=false` 并返回 0；`RetentionJob` / `MaintainJob` 的审计写失败让作业 FAILED；`QualityJob` ERROR 失败抛 BLOCKING（4）。〔FACT｜ReadinessJob.java〕〔FACT｜ReadinessScanJob.java〕〔FACT｜LayerWriteRecordWriter.java〕〔FACT｜RetentionJob.java〕
- **后果**：不同旁路按「丢了会不会影响决策」区别对待，不能一刀切。

### ADR-29：恢复/清理环境的服务配置用独立文件 + 环境变量注入
- **背景**：恢复环境与生产共用 `conf/platform.properties` 容易误把恢复目标写回生产，或在恢复后启动失败但原因不明。
- **采用**：`conf/platform.restore.properties.example` 作为恢复模板（目标 `platform.restore.target`、备份/恢复 pg 连接、维护参数），`lake-service` 不读该文件的 `lake.*`，用 `LAKE_CONF_FILE` / `LAKE_BATCH_ENABLED=false` 等环境变量注入；恢复环境只读启动；`bin/stack.sh` 生成的 `conf/platform.stack.properties` 不覆盖本地配置。〔FACT｜conf/platform.restore.properties.example〕〔FACT｜docs/BACKUP_RESTORE.md〕
- **后果**：恢复与生产配置解耦；演练/恢复步骤有可复制模板。

---

## 7. 跨切面关注点

### 7.1 认证与授权

两种模式，由 `lake.security.mode` 选择：

- **local（demo 默认）**：HTTP Basic + 静态账号——viewer(QUERY)、**analyst(QUERY+ANALYST)**、operator(QUERY+BATCH)、auditor(AUDITOR)、admin(BATCH+OPS，唯一能写 `actuator` 的账号)。口令失败按「账号+IP」与「IP」两个维度做 60 秒滑动窗口限速（默认 5 次，超限 429），只计「猜错口令」，缺凭据/权限不足不计数；过滤器、登录页、登录态回显共用同一份计数。〔FACT｜lake-service/src/main/resources/application.yml〕〔FACT｜AuthAttemptGuard.java〕
- **external（生产）**：网关完成认证后注入 `X-Forwarded-User`（或 `X-Auth-Request-User`）/ `X-Forwarded-Roles` + `X-Auth-Shared-Secret`；缺密钥/错密钥/缺身份头/身份头不合法一律 401（fail closed），静态账号完全不生效。角色经 `roles-allowed` 白名单过滤，未知值丢弃并记 `auth.denied{reason=unknown-role}`；错误共享密钥也按 IP 限速（防在线爆破）。网关必须剥离客户端自带的这些头；仅当直连方命中 `trusted-proxies` CIDR 才解析 `Forwarded` / `X-Forwarded-For`，否则 `client_ip` 取直连地址并标注来源。〔FACT｜ApiAuthWebFilter.java〕〔FACT｜TrustedProxyCatalog.java〕
- **路径角色映射**：`/api/query*|tables*|semantics*|governance*|pipeline*|config`→QUERY；`/api/tables/*/sample`→QUERY|AUDITOR；`/api/batch/runs`（列表 POST）→QUERY，其余 `/api/batch/**` GET→QUERY / 非 GET→BATCH；`/api/audit/sql*` 与 `/api/audit/verify`→AUDITOR；其余 `/api/audit*`→QUERY|AUDITOR；`actuator/**` GET/HEAD→BATCH、其他方法→OPS（写操作成功记 `actuator.write`）；未列出的路径认证通过即可（`/api/errors` 等）。公开路径含 `/`、`/index.html`、`/entry.js`、`/error`、`/ui/**`、`/actuator/health|info`、`/api/auth/session|login`、`/favicon.ico`、`/swagger-ui.html|/swagger-ui/**`、`/v3/api-docs`、`/webjars/`。〔FACT｜ApiAuthWebFilter.java〕
- **安全响应头**：`SecurityHeadersFilter` 在 `HIGHEST_PRECEDENCE` 上给所有响应（200 / 401 / SSE / 静态资源）加 CSP（`default-src 'self'`、`script-src 'self'`、`frame-ancestors 'none'`，仅 `style-src` 为 Element Plus 内联样式留 `unsafe-inline`）、`X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer`、`X-Frame-Options: DENY`；落地页跳转因禁内联脚本落在 `static/entry.js`。〔FACT｜SecurityHeadersFilter.java〕〔FACT｜entry.js〕
- **过滤器与 RequestId 顺序**：`SecurityHeadersFilter`（0）→ `RequestIdFilter`（+1，写 `X-Request-Id` 与 MDC/exchange attribute）→ `WebAccessLogFilter`（+2，计时/访问日志）→ `ApiAuthWebFilter`（+3，鉴权）。四级固定 order：401/403 也先带安全头、带 traceId、进访问日志；不能共用同一个 order（否则相对顺序取决于 bean 扫描顺序）。〔FACT｜SecurityHeadersFilter.java〕〔FACT｜RequestIdFilter.java〕〔FACT｜WebAccessLogFilter.java〕〔FACT｜ApiAuthWebFilter.java〕
- **引擎侧与审计库授权**：Trino LDAP + `rules.json` 做 catalog/schema/table 三级控制并对 masked/restricted 视图分别 `GRANT SELECT`（viewer / analyst / masked_reader）；HMS 用 Ranger 插件模板；审计库 `lake_audit_app` 只 INSERT/SELECT、`lake_audit_maintenance` 只 SELECT/INSERT/DELETE（`infra/postgres/audit_roles.sql`，`bin/infra.sh audit-roles` 落地），四组角色要对齐。详见 `docs/SECURITY.md`。〔FACT｜infra/trino/auth/rules.json〕〔FACT｜docs/SECURITY.md〕

### 7.2 错误处理策略

对外错误码是契约：`ErrorCode` 枚举为单一事实源（code / HTTP 状态 / message / hint / operatorHint），领域异常实现 `CodedException` 自带 code 与 `details`（如 Trino `sqlState`），`ErrorMapper` 沿 cause 链取第一个命中项，非法 JSON→`CLIENT_BAD_JSON`、非只读/多语句→`QUERY_SQL_INVALID`、Trino 拒绝→`QUERY_SQL_FAILED`、连不上 Trino→`QUERY_ENGINE_UNAVAILABLE`(503)、配额→`QUOTA_EXCEEDED`(429)、取消冲突→`BATCH_CANCEL_CONFLICT`(409)、作业未知→`BATCH_JOB_UNKNOWN`(400)、依赖/就绪未过→`BATCH_NOT_READY`(409)、排队满→`BATCH_QUEUE_FULL`(429)、审计范围过大→`AUDIT_RANGE_TOO_WIDE`(400)、兜底 `SYS_UNEXPECTED`(500)。所有出口（Controller 异常、鉴权过滤器短路、静态资源 404、SSE 首帧前失败）共用 `ApiErrorWriter` 返回 `ApiError{code,status,message,hint,details,traceId}`，429/503 补 `Retry-After`；SSE 流已提交后只发一条字段一致的 `error` 事件；**5xx 一律固定文案，异常原文与部署命令只进日志**；`GET /api/errors` 对外提供码表，`docs/ERROR_CODES.md` 由枚举生成并在 CI 比对，发布后只增不改不删。〔FACT｜ErrorCode.java〕〔FACT｜ErrorMapper.java〕〔FACT｜ApiErrorWriter.java〕〔FACT｜ApiExceptionHandler.java〕〔FACT｜QueryController.java#query〕

### 7.3 日志与可观测性

日志出口：普通日志 `logs/lake-service.*.log.gz`、审计 `logs/audit.log`（独立 logger，90 天，`AsyncAppender` 队列 2048/`neverBlock`/队列满才丢）+ `lake_audit.events`（事实源）+ 内存环形缓冲，批作业日志 `logs/batch/{id}.log`（同时实时搬进 Postgres `lake_batch.batch_log_lines`，本地/K8s 执行器共用）。`RequestIdFilter` 给每条访问日志带 `traceId`（与错误体/响应头一致）；Reactor 全局 `onErrorDropped` hook 把未消费异常带堆栈记服务日志；5xx 打 error 带堆栈，4xx 用 info 打 `code/traceId/operatorHint` 不打堆栈。〔FACT｜lake-service/src/main/resources/logback-spring.xml〕〔FACT｜RequestIdFilter.java〕〔FACT｜ReactiveConfiguration.java〕〔FACT｜AuditEventWriter.java〕

指标侧：Micrometer 同时暴露 `/actuator/metrics` 与 `/actuator/prometheus`（后者需 BATCH 角色）；可选 `monitoring` profile 起 Prometheus + Grafana（9 个 panel），**8 条告警规则**（5 核心 + 新鲜度 + ERROR/WARN 质量失败）与 SLO 对应，质量告警带 `owner` 标签路由、Alertmanager 模板 `infra/alertmanager/alertmanager.yml.example`；`IcebergTableMetrics` 每 60s 补 5 个湖表 gauge，`GovernanceMetrics` 补新鲜度/质量 gauge 且读失败不清零；审计写入指标 `lake_audit_written_total` / `lake_audit_write_failed_total` / `lake_audit_dropped_total` / `lake_audit_queue_depth`。访问日志在 `doFinally` 记录整段耗时（SSE 为全流时长），SQL 走 POST body 不会记原文。〔FACT｜GovernanceMetrics.java#gauge〕〔FACT｜AuditEventWriter.java〕〔FACT｜WebAccessLogFilter.java〕〔FACT｜infra/prometheus/rules/lake-slo.yml〕〔FACT｜infra/alertmanager/alertmanager.yml.example〕

### 7.4 配置管理方式

两套配置分工：`platform.*`（连哪个湖 + 入湖/就绪/管道/备份/维护/审计保留期，五级覆盖，全项目唯一来源）与 `lake.*`（服务怎么跑，`application.yml` 绑定）。`platform-common` 读到的关键平台键：
- `platform.ingest.mode|format|source.uri|allow-fixture`（入湖来源与 fixture 边界）、`platform.readiness.min-files|require-success-marker`；
- `platform.pipeline.arrival-deadline-hour` / `reconcile-grace-days` / `readiness-retention-days`（管道看板与库存保留）；
- `platform.backup.target-uri` / `manifest-uri` / `max-age-minutes` / `require-for` / `allow-force` / `pg.*` 与 `platform.maintain.snapshot-retention-days` / `retain-last` / `orphan-retention-hours` / `platform.restore.target`（G03）；
- `platform.audit.event-retention-days`（审计保留期，供 `audit-retention`）；`platform.spark.timezone` 默认 UTC，展示时区由 `platform.display.zone`（默认 `Asia/Shanghai`）单点定义。

`/api/config` 按角色回显：QUERY 拿 catalog/database、查询上限与 `display` 时区；BATCH 及以上额外拿 platform 摘要（S3 等密钥打码）、warehouse、writeMode、trinoUrl、命令模板与 `ingestSource`。新增服务配置：`lake.batch.dependencies`、`readiness-jobs` / `readiness-sources` / `readiness-ttl-minutes`、`max-concurrent-backfill`、`lake.audit.store` / `db.*` / `queue-capacity` / `batch-size` / `flush-ms` / `write-timeout-ms` / `page-max-days` / `auto-ddl` / `query-text-retention-days`、`lake.pipeline.cache-seconds` / `arrival-deadline-hour` / `reconcile-grace-days`。〔FACT｜PlatformConfig.java〕〔FACT｜QueryController.java#config〕〔FACT｜LakeProperties.java〕〔FACT｜application.yml〕〔FACT｜conf/platform.properties.example〕

### 7.5 线程模型

WebFlux 请求线程即 Netty 事件循环；所有阻塞 IO（Hikari 取连接、`rs.next()`、子进程 `waitFor()`、SSE 日志游标、`Statement.cancel()`、状态库读写、审计库读写）统一 `subscribeOn(blocking)` 到虚拟线程调度器 `blockingScheduler`，避免一个慢查询/慢写堵死整个服务。所有后台定时器（心跳、对账、调度、列表 SSE、湖表/治理指标、审计写队列）统一 `onBackpressureLatest()` + `concatMap(fn, 1)` 或独立虚拟线程单线程循环：上一轮没跑完只保留最新 tick，不叠并发轮次；`subscribe` 都带错误消费者，定时器不会因一次异常静默退出。`AuditEventWriter` 单线程消费保证同实例 `seq` 顺序；高价值事件在请求线程最多等 `write-timeout-ms`。JDBC 本身未响应式（Trino 无 r2dbc 驱动），响应式只加在 Web 层与流控上。〔FACT｜LakeConfiguration.java#blockingScheduler〕〔FACT｜BatchJobService.java#startMaintenance〕〔FACT｜JobDispatcher.java#start〕〔FACT｜AuditEventWriter.java〕

### 7.6 时间与日期口径

统一按 `docs/TIME_SEMANTICS.md`：存储与计算只用 UTC（`LocalDate.now()` / `ZoneId.systemDefault()` / `SimpleDateFormat` 不再写），业务日 = UTC 日标签；展示与「今天」日界用 `PlatformConfig.displayZone()`（默认 `Asia/Shanghai`），经 `/api/config` 下发前端；绝对时刻用 epoch 毫秒（`started_ms` / `finished_ms` / `checked_ms` / `recorded_ms` / `written_ms` / `at_ms`）；JDBC 边界传 `LocalDate` / `LocalDateTime` 不传 `Timestamp`；HTTP/service 日期参数用 `LocalDate`，非法日期由 `support/ApiDates` 统一映射 `BATCH_KEY_INVALID`；时区常量只有 `PlatformConfig.DEFAULT_DISPLAY_ZONE` 一处。门禁 `TimeSemanticsGuardTest`。〔FACT｜PlatformConfig.java〕〔FACT｜ApiDates.java〕〔FACT｜docs/TIME_SEMANTICS.md〕

---

## 8. 同步检查与待办

### 8.1 覆盖范围与一致性

本文覆盖 10 个业务/技术模块（platform-common、spark-batch、lake-adhoc、lake-service 查询链路、编排链路、治理链路、审计链路、管道日历链路、lake-ui、§3.8 支撑层）。本轮（2026-12-18）以当前源码为真相源重新核对全部 `〔FACT｜路径〕`，修正了以下系统性漂移：

- **批作业提交/调度契约**：新增 `logical_date` / `run_kind` / `run_seq` / `failure_class` 列与迁移；`RunSemantics` 解耦「归因」与「同日能跑几次」；依赖门（`dependencies` + `BatchDependencyGuard` 启动校验与 DAG 对账）、就绪门（`readiness-jobs` + `ReadinessService`）、回填并发上限（`max-concurrent-backfill`）、管道互斥租约（`batch_pipeline_locks` + 先杀后抢 + 丢租约中止）落地；作业清单 9→13（+`readiness`/`readiness-scan`/`audit-retention`/`restore-verify`；后三者页面标 `cliOnly`），`all` 白名单 10→14。
- **G07 数据质量体系化**：检查 7→12（新增跨层行数/金额对账、status/品类币种值域、单商户占比突变）；`scope` / `lookbackDays` / `${threshold}` 契约化 + `QualitySql` 范围推导 + golden SQL 守卫；`/api/governance/dq/trend` 趋势；`GovernanceMetrics` 质量 gauge 增 `owner` 标签（`QualityOwnerService` 派生）与 Alertmanager 模板；`--inject-missing-rows` 验证对账阻断。
- **到达与处理监控 P0-P2**：`ops.data_readiness` 12 列双轨（GATE/INVENTORY）、`ops.layer_writes` 写入账本（V13 从 `layer_progress` 迁移）、`readiness-scan` 库存物化 + Airflow inventory DAG、`POST /api/pipeline/calendar` + `GET /api/pipeline/days/{date}`（月历与角色默认、92 天上限、展示时区）、`bronze.source_dt`（V9/V9b/V12）与 `silver.dt`（V11）分区演进、`PipelineView` 第 8 个页面；`RetentionJob` 清 INVENTORY 行。
- **G04 审计与安全闭环**：`lake_audit.events` 集中审计表（51/52）、哈希链与 `AuditChainService`、`GET /api/audit/verify`、`audit-verify.sh`、`audit-append-only-check.sh`、`security-smoke.sh`；`AuditQueryService` keyset 分页 + 90 天上限 + 库挂降级；`AuditEventWriter` 有界队列 + 高价值同步；`audit-retention` 与 `audit.purged` 链对齐；可信代理 CIDR、角色白名单、external 限速；`bin/infra.sh audit-roles`。
- **G03 备份/恢复/防门**：`bin/backup.sh` / `restore.sh` / `backup-manifest.py` / `install-backup-tools.sh`、`RestoreVerifyJob`、`BackupManifest`、`BackupFreshnessGuard`；`maintain` 拆 `--compact`（默认）与 `--cleanup`（须审批 + 新鲜备份门），`retain-last` 默认 10、孤儿默认 240h 且参数下限校验；`retention --execute` 同门；恢复重置 SQL（60）。
- **错误码与时间口径**：`ErrorCode` 枚举 + `GET /api/errors` + `docs/ERROR_CODES.md` 生成校验、`ApiErrorWriter` 全出口统一、`RequestIdFilter` 统一 traceId；`PlatformConfig.displayZone()` 单点展示时区与 `TIME_SEMANTICS.md` / `TimeSemanticsGuardTest`。
- **数量**：Swagger path 24→30（新增 `POST /api/batch/runs`、`GET /api/batch/readiness/{job}`、`POST /api/pipeline/calendar`、`GET /api/pipeline/days/{date}`、`GET /api/audit/verify`、`GET /api/governance/dq/trend`、`GET /api/errors` 等，以 `/v3/api-docs` 实际为准）；状态库迁移链 31–60；DDL 模板 8→11（建表 7→10）、迁移 V1–V13、质量 SQL 7→12、转换 SQL 2→3（按日删 gold）、入湖 SQL 1→2（入湖账）；`lake.ui` 页面 7→8；`bin/` 脚本 14→20+。

已核对的外部文档：`README.md`、`AGENTS.md`、`infra/README.md`、`docs/ARCHITECTURE.md`、`docs/INGEST_CONTRACT.md`、`docs/OBSERVABILITY.md`、`docs/SECURITY.md`、`docs/CONCURRENCY.md`、`docs/STORAGE.md`、`docs/NAMING.md`、`docs/CODING_STANDARDS.md`、`docs/TIME_SEMANTICS.md`、`docs/ERROR_CODES.md`、`docs/BACKUP_RESTORE.md`、`docs/PIPELINE_CALENDAR_DESIGN.md`、`docs/REACTIVE.md`、`docs/QUERY_ENGINE_SELECTION.md`、`docs/gap/*`、`scheduler/README.md`、`bin/README.md`。目录/类/端点/配置键/表结构均与当前源码核对；未运行验证项见 §8.3。

### 8.2 历史演进记录

- **G07 质量体系化（2026-12-17，commit `51101ce` / `1197067`）**：12 项检查、scope/lookback/threshold 契约、`/api/governance/dq/trend`、owner 标签与 Alertmanager 模板、质量页逻辑日与趋势展示。同步 §1.1/§3.1/§3.6/§4.4a/§4.12/§4.13/§5.1/ADR-24、§7。
- **G03 备份恢复与防门（2026-12-14 ~ 12-16）**：`bin/backup.sh` / `restore.sh` / `backup-manifest.py`、`RestoreVerifyJob`、`BackupFreshnessGuard`、`maintain` 分档与 `--approval`、`retention --execute` 过门、`60_restore_reset.sql`、`docs/BACKUP_RESTORE.md` / `conf/platform.restore.properties.example`。同步 §1.2/§1.4/§1.5.8/§3.2/§4.6/§4.6a/§4.6d/§4.10/ADR-17/27。
- **G04 审计与安全闭环（2026-12-15 ~ 12-17，commit `5d69679` / `5dc68dd`）**：`lake_audit.events` 集中事件表与哈希链、分页/降级查询、`/api/audit/verify`、`audit-retention` + `audit.purged`、`security-smoke.sh`、`audit-verify.sh`、`audit-append-only-check.sh`、可信代理/角色白名单/external 限速、审计库角色分离。同步 §1.1/§1.2/§2.2/§3.8/§4.12/§5.2/ADR-20/25/§7.1–7.3。
- **到达与处理监控 P0-P2（2026-12-12 ~ 12-17，含 `dccc8b0` 写入账本）**：`ops.data_readiness` 12 列 + `ReadinessJob`/`ReadinessScanJob`、`POST /api/pipeline/calendar` + 单日接口、`PipelineView`（矩阵/月历/角色默认）、`ops.layer_writes`（V13）与 `LayerWriteRecordWriter`、bronze `source_dt` / silver `dt` 分区演进（V9/V9b/V11/V12）、Airflow inventory/backfill DAG、`retention` 清 INVENTORY。同步 §1.1/§1.2/§1.4/§2.2/§2.3/§3.1/§3.2/§3.6/§3.7/§4.2–§4.6c/§4.13/§5/ADR-2/23。
- **提交契约与运行控制（2026-12-10 ~ 12-14）**：`logical_date` / `run_kind` / `run_seq` / `failure_class`、`RunSemantics`/`RunKind`/`FailureClass`、依赖门 `BatchDependencyGuard`、就绪门 `ReadinessService`、管道租约 `batch_pipeline_locks` 与先杀后抢、`max-concurrent-backfill`、回填 `--logical-date` 与 `delete_gold_day`、`GET /api/batch/readiness/{job}`、错误码契约 `ErrorCode`/`ApiErrorWriter`/`RequestIdFilter`、时间语义 `TIME_SEMANTICS.md` 与展示时区。同步 §1.1/§2.2/§2.3/§2.4/§3.4/§3.5/§3.8/§4.7/§4.9/§4.10/§4.11/§4.15/§5/§6/§7。
- **入湖契约落地（2026-12-09）**：`ingest` 改为只读外部落地目录，造数拆到 CLI 专用 `fixture-source`；新增 `IngestSourceGuard` / `IngestSchemaGuard`，缺列/改类型拒绝、上游新列 V4 自动 `ADD COLUMNS`（并发冲突重读 schema 重试一次）；`--backfill --logical-date --backfill-key` 提供 `backfill-<key>` 幂等回填，并在删除前校验同一 key 未跨逻辑日复用；`--days` 明确为临时读取窗口而非数据就绪水位线；`quality` 新增 bronze 重复率（WARN 观测）；页面触发 `ingest` / `all` 自动补 `--ingest-source`。同步 §1.2/§1.4/§2.2/§2.3、§3.1/§3.2/§3.5、§4.3/§4.4a、§4.12、§7.4、§8.1。
- **响应式链路与批作业一致性收口（2026-12-02 ~ 12-04，commit `84a3340` / `85bf34c` / `8723c61` / `498bc0c` / `53eeee2` / `82efedc`）**：统一方法签名格式门禁；批作业取消先落 ABORTED 再停资源，终态与名额归还同事务，新增 `queued_ms` / `recoverable` 与对账覆盖；K8s 停机先落终态、终态前等日志 EOF；查询结果加字符预算，客户端断开补 `cancelled` 审计，SSE 首事件前返回真实状态码；配额 LISTEN 改阻塞通知并补偿丢失唤醒。同步 §2.4、§3.4/§3.5/§3.8、§4.7/§4.9/§4.10/§4.11/§4.12/§4.13、§5.2/§5.3、ADR-6/7/10/18–20、§7.1–7.5。
- **SSE / ETag 与控制台安全（2026-11-30 ~ 12-01，commit `1af746a` / `f0c97ce` / `ebfbc59` / `438d3de`）**：批作业列表改共享轮询 SSE，详情与列表加 ETag；全局安全响应头与 `entry.js` 落地页脚本；Controller 返回值统一 `Mono`/`Flux`。同步 §4.10/§4.12/§7.1。
- **全量 FACT 校准（2026-11-27）**：按当前源码逐条修正 HLD 的路径与行号，补齐治理/质量/血缘/保留/脱敏/登录审计整条能力线（§3.6、§4.4a、§4.4b、§4.6a、§4.7、§4.12、§4.13、§5.1、ADR-16/17），更新数量与验证摘要。
- **命名规范与静态门禁（2026-11-27，commit `1ae8f39`）**：新增 `docs/NAMING.md` 作为命名单一事实源，根 pom 把 Checkstyle naming 绑到 `mvn validate`，`lake-service` 新增 `NamingArchitectureTest`（6 条 ArchUnit）；`QuotaHelper`→`QueryQuotaService`、`SqlGuard` 与领域异常移入 `query/service`、`BatchIdentity`→`batch/model`、`RunningRunRegistry`→`batch/store`。
- **run id 随机后缀加宽（2026-11-26，commit `e3e4cc0`）**：从 6 位改成 12 位十六进制，消除同分钟批量生成撞号。同步 §4.10、§5.3。
- **配额编排下沉（2026-11-26，commit `8073142`）**：`QueryService` 的 `*WithQuota` 内部编排 `QueryQuotaService`，Controller 不再直接依赖；同步 §3.4、§4.7、§7.2。
- **`all` 链补 quality（2026-11-25，commit `3d00145`）**：`resolvePlan()` 改为 init→ingest→transform→[evolve]→quality→maintain→show；同步 §3.2、§4.4a。
- **CLI 直跑日志与 `log_file` 回填（2026-11-25，commit `94264e4`）**：`dev-batch.sh` 用 `BATCH_RUN_LOG` + `tee` 落文件，`RunRecordWriter` 把路径写进 `ops.batch_runs.log_file`；`show` 另补 ops 表行数（commit `dc466ad`）。
- **Spark 4.1.4 / Iceberg 1.11.0 升级（2026-11-24，commit `768f89c`）**：Scala 2.13、三项兼容开关、血缘/质量快照 ID 改按 `committed_at` 取最新（commit `4058470`）；同步 §1.3、§4.1、§5.3。
- **数据治理能力上线（2026-11-20 起）**：资产目录/敏感分级（commit `b7e7e28`）、数据质量（commit `6edff0b`）、版本级血缘与保留治理（commit `67f5c17`）、脱敏与新鲜度/质量告警（commit `80f7eb8`）；本次全面补入 HLD。
- **状态库访问迁移到 `spring-jdbc`（2026-11-23）**：从手写 `Connection`/`PreparedStatement` 改为 `JdbcTemplate` / `TransactionTemplate`，事务场景统一落到 `stateTx`；H2 单测覆盖。同步 §3.5、§3.8。
- **即席查询方案收敛**：`trino-adhoc` → 官方 CLI → 最终 `lake-adhoc`（官方 trino-jdbc 薄封装 + `SqlParams` + `TableFormatter` + `TrinoViews`）；同步 §1.2/§3.3/§4.1/§4.14、ADR-11。
- **工程化收口（2026-11-22）**：CI / 全栈 compose / 冒烟 / codeql / dependency-review；容器模式关闭批作业，`stack.sh` 生成配置不覆盖本地。
- **K8s Watch 与日志搬运（2026-11-22/23）**：终态与 Pod 发现改 Watch API（带 `resourceVersion` 续接），日志按标签 follow 批量入库；同步 §4.10。
- **P2 可观测性与外部调度（2026-11-22）**：Prometheus registry、可选 `monitoring` profile、告警规则（现 8 条）、`bin/scheduled-batch.sh` + Airflow/DS；同步 §4.12/§4.15/§4.16、ADR-12/14。

### 8.3 验证摘要

> 本轮（2026-12-18）是**文档反向同步**，未实跑测试；下表区分「本轮已核对（静态）」与历史实测/待重跑。

| 项 | 结果 |
|---|---|
| 静态核对 | 已逐条比对源码：`LakeTables`/`SqlResources` 的 DDL 13 文件（11 模板 + 2 片段）/12 语句、迁移 V1–V13、质量 12 项、作业 13+all、状态库 DDL 31–60、控制器 8 个共 30 个映射、`bin/` 脚本与 `LakeProperties`/`application.yml` 配置键；未发现文档与源码矛盾的已知项 |
| surefire 报告 | 上一轮（2026-12-09 记录）：`platform-common` 57、`spark-batch` 37、`lake-service` 211，均 0 失败；**2026-12-10 ~ 12-18 新增覆盖未在本轮重跑**（G03/G04/G07/管道日历/依赖门/错误码/时间语义等有对应测试类，建议 `bin/test.sh -pl platform-common`、`-pl spark-batch`、`-pl lake-service` 重跑确认） |
| `mvn -B -ntp validate` | 命名 + 格式两道 Checkstyle 门禁（`naming.xml` / `formatting.xml`），本轮未跑 |
| `bin/smoke.sh` / `bin/security-smoke.sh` | 运行时未重跑（需服务与 infra 运行） |
| `bin/audit-verify.sh` / `bin/audit-append-only-check.sh` | 运行时未重跑；需 `bin/infra.sh audit-roles` + 受限账号 |
| `bin/backup.sh --dry-run` / `bin/restore.sh --dry-run` | 运行时未重跑；G03 演练记录见 `docs/drills/` |
| Prometheus | 历史：target=up、规则 **8 条**、Grafana 9 个 panel；本轮未重跑 |
| `/v3/api-docs` | 静态统计 30 个 path（以运行时 `/v3/api-docs` 为准） |
| 外部鉴权 | `ApiAuthWebFilterTest` 覆盖无密钥/错密钥/缺身份头/未知角色/限速等（历史覆盖）；本轮未重跑 |
| 并发写 | 双写入者冲突为 `CommitFailedException` 或内部重试，最终行数与成功数一致（历史实测） |
| 存储清理 | 历史：`maintain --compact` / `--cleanup --approval` 跑通；本轮未重跑 |
| 保留治理 | 历史：`retention` 默认 dry-run 与 `--execute --approval` 落 `ops.retention_audit`；本轮未重跑 |
| 全栈 | 历史：`bin/stack.sh up --no-data` + `bin/stack.sh smoke` 容器模式通过 |
| 即席查询 CLI | 历史：`java -cp` 直起，`select 1` 约 0.6s，`--sql` / `--sql-file` / `--params` / 缺参跳过正常 |

### 8.4 待确认项

`〔INFER〕` 标注汇总（需人工确认）：（本轮无）

需重跑确认的验证项：§8.3 中所有「未重跑/未实跑」项——surefire、`mvn validate` 双门禁、`bin/smoke.sh`、`bin/security-smoke.sh`、审计链/只追加验收、备份恢复演练、Prometheus 序列数、`/v3/api-docs` path 数、全栈与保留治理实测；文档只保证与当前代码结构一致，不替代 CI 结果。演练/恢复目标（RPO/RTO）与 `arrival-deadline-hour` 仍为待业务确认的占位值（见 `docs/BACKUP_RESTORE.md`、`docs/PIPELINE_CALENDAR_DESIGN.md`）。

`〔INFER｜设计意图〕` 类标注（非待办，供背景理解）：ADR 各条背景来自 README「几个刻意的设计」与「几个关键设计决定」、各设计稿（`docs/gap/*`、`docs/PIPELINE_CALENDAR_DESIGN.md`）及代码注释，属可溯源的设计意图陈述。
