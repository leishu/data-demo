# lakehouse-demo

[![CI](https://github.com/leishu/data-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/leishu/data-demo/actions/workflows/ci.yml)
[![CodeQL](https://github.com/leishu/data-demo/actions/workflows/codeql.yml/badge.svg)](https://github.com/leishu/data-demo/actions/workflows/codeql.yml)

Spark 做批处理、Iceberg 做存储与表格式层、Trino 做即席查询的湖仓脚手架，外面套一个 Spring Boot 4
服务层做查询接口与作业编排。三条命令就能在本地跑通，不装 Hadoop、不装 Docker 也行；要接集群时只改 3 个配置项。

```
 上游落地文件(Parquet/CSV/JSON)          HTTP 调用方 / 控制台
        │                                      │
        │  Spark Batch  (spark-batch)          │  Spring Boot 4 (lake-service, JDK 21)
        ▼                                      ▼
┌──────────────────────────────────────────────────────────┐
│ Iceberg 表格式层                                          │
│   ODS  bronze_orders   →  DWD  silver_orders  →  ADS      │
│   (按事件时间分区)        (MERGE 去重)          gold_daily_revenue │
│   catalog: hadoop(本地) / hive(HMS)   storage: 本地/MinIO │
│   快照 · 时间旅行 · schema 演进 · 隐藏分区 · 小文件治理    │
└──────────────────────────────────────────────────────────┘
        ▲ 写入                                 ▲ 即席查询
        │                                      │
   Spark 4.1.4                            Trino 476 (JDBC)
```

## 版本矩阵

| 组件 | 版本 | 说明 |
|---|---|---|
| JDK | 17（批处理）/ 21（服务层） | Spark 4.1 要求 Java 17+；`lake-service` 用 21 |
| Spark | 4.1.4 (Scala 2.13) | 批处理；Spark 4.x 已移除 Scala 2.12 支持 |
| Iceberg | 1.11.0 | `iceberg-spark-runtime-4.1_2.13`，表格式仍用 v2（Trino 476 兼容） |
| Trino | 476 | 服务端镜像 `trinodb/trino:476` + 官方 `trino-jdbc`（lake-service 查询与 lake-adhoc 即席查询共用） |
| Spring Boot | 4.2.0 | WebFlux + Actuator，Spring Framework 7 / Reactor Netty / Jakarta EE 11 |
| 控制台 | Vue 3.5 + vue-router 4 + Vite 7 | 独立工程 `lake-ui/`，构建产物进 `static/ui/` |
| 日志 | log4j2（批处理）/ logback（服务层） | Spark 发行版绑死 log4j2；Web 服务用 Boot 默认的 logback |
| Hadoop | 3.4.2 | 由 Spark 4.1 传递依赖，`hadoop-aws` 按此对齐 |
| Lombok | 1.18.34 | 编译期生成访问器 / 构造器 / `log`；`provided` 不进产物，fat jar 单独 exclude |

## 目录结构

```
lakehouse-demo/
├── platform-common/          公共层：配置、Iceberg DDL、转换 SQL、SQL 脚本解析
│   └── src/main/
│       ├── java/com/demo/lake/common/
│       │   ├── config/PlatformConfig.java  本地/集群配置归一化
│       │   ├── catalog/LakeTables.java     三层表 DDL 装载 + 配置绑定
│       │   ├── catalog/TransformSql.java   MERGE / 汇总 SQL 装载
│       │   ├── catalog/Migrations.java     存量表结构迁移 SQL 装载
│       │   ├── catalog/TableRef.java       catalog.db.table
│       │   ├── catalog/TablePartitioning.java 读 SHOW CREATE TABLE 的 PARTITIONED BY（分区演进幂等判定）
│       │   ├── sql/SqlScript.java          读脚本、按分号切分
│       │   ├── sql/SqlTemplate.java        ${var} 占位符渲染（DDL/转换/迁移共用）
│       │   ├── sql/SqlResources.java       外置 SQL 模板注册表
│       │   ├── cli/Args.java               极简参数解析
│       │   └── cli/SqlParams.java          即席查询 ${var} 替换 + 缺参跳过（供 lake-adhoc 调用）
│       └── resources/sql/
│           ├── ddl/                        建库/建表 + 表属性片段
│           ├── transform/                  bronze→silver / silver→gold
│           └── migrate/                    V1–V14 结构迁移（含 V11/V12 分区演进、V14 gold 加 channel）+ 列定义片段
├── spark-batch/              批处理：init / ingest / transform / evolve / maintain / show / verify-sql / quality / retention / readiness / readiness-scan
├── lake-adhoc/               即席查询：官方 trino-jdbc 薄封装 + SqlParams 预处理 + 表格输出
├── lake-service/             Spring Boot 4 服务层：查询/作业 REST + SSE 流 + 控制台页面
│   ├── src/main/java/.../support/  StateDbDdl（DDL 装载）+ StateDbTables（表名常量）
│   └── src/main/resources/sql/state/  状态库 DDL：schema / 表 / 索引 / 迁移列定义（H2/Postgres）
├── lake-ui/                  Vue 3 控制台（Vite）：查询台 / 表浏览 / 批作业 / 指标语义 / 到达与处理 / 审计 / 数据治理 / 配置
├── sql/adhoc/                可以直接丢给 Trino 的查询脚本
├── infra/                    docker-compose: Postgres + MinIO + Hive Metastore + Trino
│   ├── lake-service/         全栈模式的 lake-service 镜像（jar + JRE 21）
│   ├── prometheus/           抓取配置与 SLO 告警规则
│   ├── grafana/              数据源、面板与自动装载配置
│   ├── trino/auth/           LDAP + 表级授权模板（profile=security）
│   └── ranger/               HMS Ranger 插件配置模板与安装步骤
├── .github/                  dependabot.yml（依赖更新）+ workflows/ + codeql/
│   ├── workflows/            ci.yml / codeql.yml / dependency-review.yml
│   └── codeql/               codeql-config.yml（排除 test 源码，降低假阳性）
├── scheduler/                外部调度示例：Airflow DAG / DolphinScheduler 任务入口 / 接入说明
├── bin/                      便捷脚本（build / stack / smoke / scheduled-batch / dev-batch / infra ...）
└── conf/platform.properties.example   集群模式配置模板
```

## 快速开始（本地，免 Docker）

```bash
# 1. 编译 + 跑测试（会真实建表、MERGE、加列、清理快照）
bin/build.sh          # 自动找 ~/soft/jdk-21* / /usr/lib/jvm/java-21*；也可 export JAVA21_HOME 指定
                      # 整个 reactor 用 JDK 21 构建，spark 模块编译目标是 Java 17

# 2. 生成显式契约夹具（测试替身，不是生产数据；生产用外部落地目录）
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties

# 3. 一条命令跑完 init → ingest → transform → quality → maintain → show
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties
#    日志同时留在终端并落到 logs/batch/<runId>.log；ops.batch_runs.log_file 会记下路径，
#    控制台「日志尾部」可直接回放。想换目录用 LAKE_BATCH_LOG_DIR。

# 4. 想连 schema 演进一起看（加 channel 列 + 回填 + 时间旅行前的快照对比）
bin/dev-batch.sh --job all --evolve --conf conf/platform.fixture.properties

# 5. 没有 Trino 也能校验 SQL（用 Spark 执行同一份脚本）
bin/dev-batch.sh --job verify-sql --sql-file sql/adhoc/01_daily_revenue.sql

# 6. 起服务层（查询 REST + 作业编排 + 控制台）
bin/lake-service.sh build && bin/lake-service.sh start   # http://localhost:8088/

# 7. 或者：一键全栈（Docker infra + Trino + 容器化服务），再跑端到端冒烟
bin/stack.sh up          # 首次会构建 jar、起 infra、生成夹具、跑一遍批处理、起服务
bin/stack.sh smoke       # 端到端冒烟（容器模式自动跳过批作业项）

# 8. 可选：起 Prometheus + Grafana（指标/SLO 面板在 docs/OBSERVABILITY.md）
bin/infra.sh up monitoring     # Prometheus http://localhost:9090 / Grafana http://localhost:3000
```

> `bin/build.sh` 只收到 `-DskipTests` / `-pl ...` 这类参数时会自动补 `install`，不用手写生命周期目标。
> 只动批处理时 `mvn -pl spark-batch -am package` 用 JDK 17+ 也能构建；只有 `lake-service`
> 要求 JDK 21（模块内已挂 enforcer，版本不对会直接给出提示而不是 javac 的晦涩报错）。
>
> **单模块跑测试用 `bin/test.sh`**（`bin/test.sh -pl lake-service`）：它会自动补 `-am`，
> 否则上游 `platform-common` 会从 `~/.m2` 取旧快照——轻则「找不到新增类」，重则编译通过但跑的是
> 上一次 install 的行为。手工敲 `mvn -pl <模块> -am test` 也行，别漏 `-am`。

本地模式用 **Hadoop catalog**：元数据就是 `warehouse/lake/*/metadata/*.metadata.json`，
数据是 Parquet。`data/fixtures/orders/dt=*/` 是**显式契约夹具**（测试替身，不是生产数据），
由 `fixture-source` 作业生成（按天幂等：分区已有 `_SUCCESS` 且 `_fixture_meta` 里的
`orders-per-day` 与本次一致就跳过重算，`--orders-per-day` 变了或加 `--force` 才覆盖重建）；
`ingest` 只读外部落地目录，不再造数、不创建落地区。
真实接入只需把 `--ingest-source` 指向上游落地根目录（如 `s3a://lake/landing/orders`），
生产配置固定 `platform.ingest.mode=external + allow-fixture=false`。全程不需要任何外部服务。

跑完之后你会看到（默认 7 天 × 2000 单）：

```
bronze_orders         14,385 行   ← 含 3% 重复 + 10% 迟到数据
silver_orders         14,000 行   ← MERGE 去重后，一行一个订单
gold_daily_revenue     约 2,300+ 行 ← 按 天 × 商户 × 品类 × 渠道 聚合（原 783 行按 channel 拆分，实际行数以运行为准）
```

契约登记表、schema 契约与 G01 拆分状态见 [docs/INGEST_CONTRACT.md](docs/INGEST_CONTRACT.md)。
再跑一次 `--job ingest --days 3 --conf conf/platform.fixture.properties` 然后 `--job maintain`，就能看到小文件治理的效果：
bronze 从 18 个文件（每分区 2 个）合并回 9 个（每分区 1 个，平均 30KB → 更大文件）。

单独跑某一步：

```bash
bin/dev-batch.sh --job init
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties --days 7 --orders-per-day 2000
bin/dev-batch.sh --job ingest --days 7 --conf conf/platform.fixture.properties
bin/dev-batch.sh --job transform
bin/dev-batch.sh --job maintain                      # 默认只做安全压缩（rewrite_data_files / rewrite_manifests）
bin/dev-batch.sh --job show
```

## 服务层（Spring Boot 4 + JDK 21）

`lake-service` 把「查」和「跑」包装成 HTTP：查询走 Trino（Hikari 连接池），批作业走独立进程。

```bash
export JAVA21_HOME=~/soft/jdk-21.0.12      # 也可以不设，脚本会自动找 ~/soft/jdk-21*
bin/lake-service.sh build                  # 打包（release 21）
bin/lake-service.sh start                  # 后台启动，默认 8088
open http://localhost:8088/                # 内置查询控制台
open http://localhost:8088/swagger-ui.html # 接口文档（OpenAPI 3 / Swagger UI，可在线调试）
```

接口文档：`/swagger-ui.html` 是可视化页面，OpenAPI JSON 在 `/v3/api-docs`（YAML 在 `/v3/api-docs.yaml`）。
文档本身公开；点右上角 **Authorize** 填 `viewer / viewer`（或 `operator / operator`）后就能 Try it out，
真正的 `/api/**` 仍走 Basic 认证与角色校验。

| 接口 | 说明 |
|---|---|
| `POST /api/query` | `{"sql":"select ...","maxRows":100}` → 列定义 + 行 + 耗时 + `truncated` |
| `POST /api/query/stream` | 同上，但走 SSE：`meta` → `rows`… → `done`，出错则发 `error` |
| `GET /api/semantics` | 指标目录：口径表达式、来源表与允许的维度 |
| `POST /api/semantics/render` | 按指标/维度/过滤生成 SQL，`engine=trino\|spark` 可看两种方言 |
| `POST /api/semantics/query` | 执行语义查询（固定 Trino 方言），同样受配额与审计约束 |
| `POST /api/semantics/query/batch` | 批量语义查询：`metrics`（最多 5 个，不重复、同来源表）共享 `dimensions`/`filters`/`limit`，合成一条 SQL，占 1 个配额 |
| `POST /api/exports/approvals` | 导出审批（PRD Q7）：`POST` 提交申请、`GET` 查列表、`POST /{approvalId}/decision` 由 `EXPORT_APPROVER` 批准/拒绝；审批单绑定申请人、导出类型与请求指纹，禁止自审 |
| `POST /api/query/export` / `POST /api/semantics/export` | 导出结果为带溯源水印的 `.xlsx`（工作表背景斜向平铺水印 + 顶部高对比水印横幅 + 页眉页脚 + 文档属性 + 隐藏表；金额/小数列千分位右对齐，整数计数列只右对齐不加千分位）；默认须带 `X-Export-Approval: <approvalId>` 且一次性消费，写高价值 `query.export` / `semantic.export` 审计 |
| `GET /api/tables` | 当前库的表清单 + 字段清单（读 Trino 的 `information_schema`，字段 `comment` 即 DDL 里的中文名） |
| `GET /api/governance/assets` | 治理资产清单：`GovernanceCatalog` ∪ `information_schema` ∪ Iceberg 指标，含 owner / 域 / 分层 / 敏感级别 / 保留天数 / 新鲜度 SLA / 多久没更新 |
| `GET /api/governance/dq?limit=50&offset=0&failedOnly=false` | 质量检查结果（`ops.dq_results`）历史明细分页，含 observed / threshold / 证据 / 所属 run_id；`failedOnly=true` 只返回失败行；`total` 是当前筛选下的历史行数；表不存在返回空页 |
| `GET /api/governance/dq/latest` | 质量检查最新状态：每项检查取最新一次观测（DAY 项只认逻辑日非空、FULL_TABLE 项只认 `logical_date IS NULL`），行数 ≤ 检查项数（只含有观测记录的项），失败在前；治理页徽标与「最新状态」表格都读它 |
| `GET /api/governance/dq/checks` | 已登记的质量检查项（`QualityChecks` 注册表 12 项）：name / label / severity / scope / source / table / threshold（默认阈值）/ owner（资产目录责任人）；治理页「检查项总数 / 未检查」的分母 |
| `GET /api/governance/dq/thresholds` | 质量阈值配置：12 项检查的注册表默认阈值 + 状态库覆盖值（生效值 / 是否覆盖 / 理由 / 修改人 / 时间 / 责任人）；读接口需要 `QUERY` |
| `PUT /api/governance/dq/thresholds/{check}` | 修改某检查项阈值（body `{threshold, reason}`，理由必填）：写覆盖表 + 高价值审计 `dq.threshold.update`；需要 `BATCH`；新阈值在下次提交 `quality`/`all` 时以 `--dq-thresholds` 下发 |
| `DELETE /api/governance/dq/thresholds/{check}?reason=` | 删除覆盖、恢复注册表默认阈值，写 `dq.threshold.update`（reset=true）；需要 `BATCH` |
| `GET /api/governance/lineage?table=gold_daily_revenue&limit=50&offset=0` | 表级/列级血缘（声明在转换 SQL 注释里）+ 该表最近写入的 run_id / snapshot_id（`ops.lineage_runs`，分页信封在 `runs`）；`limit` / `offset` 只作用于最近写入 |
| `GET /api/governance/retention?limit=50&offset=0` | 保留作业执行前后的审计事件（`ops.retention_audit`）分页，含 dry_run / 命中分区与行数 |
| `GET /api/tables/{t}/sample?limit=10` | 采样一张表 |
| `GET /api/config` | QUERY 只回显目录名、查询上限与作业卡片标题；Trino / warehouse / HMS、连接池与命令模板仅 BATCH/OPS 可见；`batch.jobs` 带标题/描述/分组/是否仅命令行 |
| `POST /api/pipeline/calendar` | 到达与处理日历：LANDING/ODS/DWD/ADS × 业务日 + KPI + 对账 + RUN/DQ 信号；body 带 `from/to/source/axis/view`，`from/to` 默认近 14 个业务日，`axis=BIZ_DATE\|ARRIVAL_DATE`，`view=MATRIX\|CALENDAR`（省略按角色：BATCH/OPS 矩阵、只读角色月历；月历缺省整月），跨度上限 92 天 |
| `GET /api/pipeline/days/{date}` | 单日详情：四层完整字段 + runs + DQ + bronze 批次 + 可复制的 `nextAction`（只给文本，不触发作业） |
| `POST /api/batch/{job}` | 触发批作业，202 + runId；job 走白名单；body 带 `idempotencyKey`/`logicalDate`/`runKind`（可省略），`idempotencyKey` 用于去重 |
| `POST /api/batch/runs` | 运行列表查询（幂等只读，QUERY 角色）：body 带 `limit`/`date`；列表 = 状态库 `lake_batch.batch_runs` ∪ `ops.batch_runs` 历史（按 id 合并，库内记录优先），历史读不到时降级返回 `history.status` |
| `GET /api/batch/runs/{id}` | 单条运行详情与日志尾部 |
| `GET /api/batch/runs/{id}/events` | 作业跟踪 SSE：`status` / `log` / `ping` / `end` |
| `POST /api/batch/runs/{id}/cancel` | 取消作业（BATCH 角色）：排队中直接落 ABORTED；运行中先落 ABORTED，再杀本地进程 / 删 K8s Job；已终态幂等返回；本地执行器跨实例取消返回 409 |
| `GET /actuator/health` | 带 `trino` 组件的健康检查 |

> 除静态页面、接口文档与 `/actuator/health`、`/actuator/info` 外，所有接口都要 HTTP Basic 认证；配额超限返回 429。
> 生产环境由网关 / IdP 接管文档访问：设 `springdoc.api-docs.enabled=false` 与
> `springdoc.swagger-ui.enabled=false` 即可关掉公开端点。
> 指标、审计与 SLI/SLO 定义见 [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md)。

几个刻意的设计：

- **SQL 默认只读**。`SqlGuard` 只放行 `select/with/show/describe/desc/explain`，且必须单条语句；
  `EXPLAIN ANALYZE` 会把内层语句真实执行一遍，所以只读模式下会继续按白名单校验内层 SQL
  （Trino JDBC 的 `setReadOnly` 只是驱动标记，不做服务端拦截）。
  要放开把 `lake.query.allow-writes` 置 true。给外部一个「能跑任意 SQL」的接口太危险。
- **时间是权威 epoch 毫秒，不靠时区约定**。`ops.batch_runs` 的 `started_ms` / `finished_ms`
  直接存绝对时刻（BatchApp 写入，InitJob 为老表按 UTC 墙钟回填）；旧的 `timestamp` 墙钟列已废弃。
  绝对时刻编进 schema，JVM / 会话时区怎么变都不会让历史列表偏移 8 小时。
- **有语义层，口径只维护一份**。`platform-common` 的 `SemanticCatalog` 定义 GMV / 净收入 /
  退款率等指标；调用方只能选指标、白名单维度和过滤条件，服务端生成 SQL 并执行（也走配额与审计）。
  `SemanticSqlRenderer` 支持 Trino / Spark 两种方言（引号风格不同、口径一致），
  方便把同一份定义下推到别的引擎的调用方。
- **有资产目录，责任人/级别只维护一份**。`platform-common` 的 `GovernanceCatalog` 用 Java 常量登记
  每张湖表的 owner / 业务域 / 分层 / 敏感级别 / 保留天数 / 新鲜度 SLA，`GovernanceCatalogTest` 守卫；
  服务把目录与 `information_schema`、Iceberg 快照指标合并成 `/api/governance/assets`，表浏览页直接渲染徽标。
- **有数据质量作业**。`quality` 在 `QualityChecks` 登记表上跑 12 项检查：bronze 重复率（观测）/ 唯一性 / 非空 /
  金额范围 / 退款率 0~1 / 净收入一致性 / 行数波动（全表口径），外加跨层对账（bronze↔silver 行数、silver↔gold 金额）、
  域完整性（status ERROR / category+currency WARN）与单商户占比突变（WARN，两日窗口）；
  SQL 在 `sql/quality/`（阈值只在 `QualityChecks`，模板用 `${threshold}`），结果写 `ops.dq_results`（observed / threshold / 证据 / run_id / snapshot_id / logical_date）；
  日常按 `--days` 窗口给每个有数据（`bronze ∪ silver` 按 `event_time` 取日期并集）的日子写一组检查（`logical_date=D`），无数据日跳过，
  `FULL_TABLE` 项的 `gold_row_count` 保持全表口径（`NULL`）；
  ERROR 项失败即作业 FAILED，WARN 只记录。`--inject-faults` 注入重复单与负金额（dt 与 event_time 都落在昨天），
  `--inject-missing-rows <n>` 按 `event_time` 删掉 silver 昨天最多 n 个订单号对应的行验对账阻断；
  治理页 `#/governance` 能看到失败证据并点 run_id 跳回作业日志，行上展开看近 30 天趋势（`/api/governance/dq/trend`）；
  **阈值配置化（P1）**：状态库表 `lake_batch.dq_thresholds` 存覆盖项，治理页「阈值设置」（仅 BATCH 角色可见）可修改/恢复默认，
  修改必填理由并写审计 `dq.threshold.update`；服务提交 `quality` / `all` 时把覆盖值拼成 `--dq-thresholds name=value,...` 下发作业。
  **质量失败通知与发布闸门（P1）**：`quality` 作业 FAILED 时按检查项责任人（`GovernanceCatalog` owner）经 webhook/日志逐项通知并写 `dq.failed.notified` 审计；
  `lake.batch.quality-gate-jobs`（默认 `show`）在提交前检查同逻辑日 ERROR 级失败并 409 `BATCH_NOT_READY` 阻断。
- **有版本级血缘与保留治理**。每个写数据的作业结束把 `run_id → table → snapshot_id` 写进 `ops.lineage_runs`（建表/维护不记），
  不改业务表结构；表级/列级血缘声明就写在 `sql/transform/*.sql` 头部的 `@lineage` 注释里，
  `LineageCatalogTest` 防止改了 SQL 忘改声明。`bin/dev-batch.sh --job retention` 默认 dry-run 列出待删分区，
  加 `--execute` 才真删；`--execute` 必须带 `--approval <ticket>` 并通过新鲜备份门（见「备份、恢复与容灾」）。
  前后都写 `ops.retention_audit`（含审批号），治理页可查。库存表 `ops.data_readiness` 也在这条作业里
  按 `checked_ms` 只留最近 30 天（只删 `INVENTORY`，GATE 行不动；`platform.pipeline.readiness-retention-days` 可改）。
- **API 需要鉴权**（demo 级）。`/api/**` 走 HTTP Basic：`viewer/viewer` 只读查询，
  `operator/operator` 额外能触发作业、看 actuator 指标和 `/api/config` 的内部拓扑；
  actuator 写操作（如改日志级别）另需 `admin/admin` 的 `OPS` 角色；页面、`/actuator/health`、`/actuator/info` 公开。
  生产环境请设 `lake.security.enabled=false`，由网关 / IdP 做认证授权（静态口令只适合本机演示）。
- **查询有配额**。全局并发上限（`max-concurrent-queries`）+ 单账号滑动窗口
  （`max-queries-per-minute`）都放在 Postgres，多实例共享同一份额度：并发名额用
  `lake_batch.query_counters` 的分片原子计数（最多 32 片，总和等于上限），
  `query_leases` 只记录谁占了哪一片，实例崩溃没归还时由下一次请求按数据库时钟回收；
  限流用 `query_windows` 的一秒桶计数，60 个桶覆盖滑动窗口，不再「每次请求一行」。
  等不到名额返回 **429** 而不是一直挂着；内部读运行历史不占配额。
  等名额走 Postgres `LISTEN query_slot_free` 推送（专用长连接，一次通知按空位唤醒多个本地等待者），
  LISTEN 不可用时退化为低频轮询（`quota-fallback-poll-ms`，默认 300ms）；
  `acquire-timeout-ms` 是最后兜底，防止通知丢失导致请求永久挂起。
  并发上限要按 Trino 能同时跑的查询数配，不是按服务实例数放大。运行历史/治理目录这类内部轮询
  走独立的 `trino-internal` 小连接池（`internal-pool-size`，默认 2），不跟用户查询抢连接。
- **Trino 挂了服务照常启动**（连接池 `initializationFailTimeout=-1`），查询返回 **503** 并给出
  「先起 Trino」的提示，而不是 500 或起不来。健康检查则如实报 `DOWN`。
- **批作业用子进程**，不在 Web 容器里养 SparkSession：内存、线程、崩溃隔离都更省心，
  换成 `spark-submit --master yarn ...` 也只改 `lake.batch.command-template`。
  页面触发 `ingest` / `all` 时服务会自动补 `--ingest-source`（`lake.batch.ingest-source`，
  默认本地契约夹具 `data/fixtures/orders`；生产改成真实落地区，留空则不追加）。
- **运行列表用 ETag + SSE，不再每 6 秒轮询**：`POST /api/batch/runs`（原 GET，为收拢参数为 POST + body，ETag 语义不变）返回 ETag（列表内容的 SHA-256），
  带 `If-None-Match` 时按 RFC 9110 精确匹配实体标签（支持列表、`*`；弱标签不算命中），内容没变才回 304，
  避免多标签页/代理缓存下误判导致前端一直拿旧列表。控制台改订阅 `GET /api/batch/runs/events`
  （`event:runs` 推完整列表，内容不变不推，10s 注释心跳），断线由前端退避重连。单条作业详情仍走原有的
  `/api/batch/runs/{id}/events`（status/log/end）。
- **作业走调度器，不再由请求线程直接 fork**。提交只落一条 `QUEUED` 记录；`JobDispatcher`
  按提交顺序认领（Postgres 用 `FOR UPDATE SKIP LOCKED`），名额是 `lake_batch.batch_counters`
  的条件加一、终态时减一，多实例共享同一个并发上限（`lake.batch.max-concurrent-jobs`）。
  `QUEUED` 另有独立深度上限 `lake.batch.max-queued-jobs`（默认 10），在提交锁里原子检查，
  满了直接 429，防止刷接口堆满状态库或同一作业排一长串互踩 warehouse。
  执行方式可切：
  `local` 是本机子进程（默认），`kubernetes` 通过 K8s Job API 提交、用 Watch API 长连接接收终态并把 Pod 日志搬进状态库，
  且可带 `Idempotency-Key` 去重——抢占幂等键和写入 `QUEUED` 在同一事务里，同一 key 并发重复 POST
  也只会得到同一条运行记录。
- **同一逻辑日能跑几次，由作业的运行语义决定**（`RunSemantics`，声明在 `LakeJobs.METAS`）：
  只读巡检（`show` / `verify-sql` / `restore-verify`）、审计写入（`quality` / `readiness`）与幂等 DDL（`init`）
  每次提交都是新记录，同一天可以跑多次；业务写入（`ingest` / `transform` / `evolve` / `maintain` /
  `retention` / `all`）同一逻辑日只有一条，重复提交返回原记录、失败原地重排。
  唯一约束落在 `(job, logical_date, run_kind, run_seq)` 上，`run_seq` 在提交锁内分配。
- **服务无状态**。批作业的 RUNNING 状态不放内存，而是写进 infra 里已有的 Postgres
  （`lake_batch.batch_runs`）；只有执行器还活着的 run 才续心跳（`RunningRunRegistry`），
  服务重启或开多个实例都能看到同一份列表。终态写库失败时心跳也会停，对账会按时把僵死作业
  先尝试从湖表终态归档恢复，否则落「实例失联」终态（对账周期默认 60s）。
  湖表 `ops.batch_runs` 仍由 BatchApp 写终态，作为跨引擎的长期归档。
  停机时本地执行器先把 RUNNING 作业落成 `ABORTED`（原因「服务停机，作业被强制中止」）再杀子进程，
  等待线程随后看到的退出不会重复落终态；不再留 RUNNING 孤儿等心跳对账。
  本地和 K8s 执行器都会把日志行实时搬进状态库的 `lake_batch.batch_log_lines`（每 run 只留尾部 2000 行，
  默认保留 7 天）。本地执行器读 `logs/batch/{id}.log`，每拍把当前新增日志按 64KB 块全部搬完（不再限 500 行/拍、
  也不在 2000 行 backlog 处丢最旧行），Spark 启动和 shuffle 的突发日志不会缺；K8s 执行器按 `lake-job` 标签找到 Pod，
  用 follow 流读 stdout/stderr，作业结束/超时/取消时关流。SSE 首帧共享日志为空时会惰性重探，
  所以请求落到非执行实例也能看到后续日志；老记录仍可退回本机日志文件。
  同一 runId 的多个详情订阅共用一条轮询源（按 `runId + tail` 复用，末尾订阅断开时自动回收），
  开多个标签页不会把状态库查询翻好几倍。
- **服务层不侵入 Spark 代码**。Spring 只在 driver/服务侧；批处理 jar 要进 `spark-submit`、
  要能序列化到 executor，塞一个 `ApplicationContext` 只会让集群问题更难查。
- **阻塞 IO 一律 offload**。WebFlux 的请求线程就是 Netty 事件循环，Hikari 取连接、`rs.next()`、
  等子进程都得 `subscribeOn(blocking)` 到虚拟线程上，否则一个慢查询就能让整个服务不响应。
  JDBC 本身没变成响应式（Trino 没有 r2dbc 驱动），响应式只加在 Web 层与流控上。
- **长任务用 SSE，不用轮询**。查询结果和作业跟踪都是一条长连接推到底，前端不再定时打接口；
  客户端断开时服务端 `stmt.cancel()` / 停掉日志游标，不白算也不空转。
- **运行历史落湖表，但不依赖它**。作业结束时 BatchApp 往 `ops.batch_runs` 写一行终态
  （`--no-record` 可关），服务端用 `information_schema` 探测表在不在，读不到就只降级提示；
  记账失败也不会把作业退出码改掉——它与作业结果无关。


## 控制台（Vue 3 + Vite）

`lake-service` 自带单页控制台，源码在 `lake-ui/`（Vue 3.5 + vue-router 4 + Vite 7），
构建产物写到 `lake-service/src/main/resources/static/ui/`，所以 jar 里自带页面，不需要额外的 Web 服务器。

时区口径（**所有页面统一**）：绝对时刻——审计 `at`、作业起止、治理检查/写入时间、表快照、管道到达/扫描/
生成时刻、右上角健康检查时间——一律按**展示时区（默认北京时间）**渲染，走 `lake-ui/src/utils.js` 的
`fmtTime / fmtMinute / fmtDate`，不跟浏览器时区漂（否则同一个分享链接在两台机器上时间不同）；
**数据日期 / 业务日 / 分区 `dt`·`source_dt`** 仍是 **UTC 日标签**（业务日 D = 北京时间 D 08:00 → D+1 08:00）。
新增页面要显示时间就用这几个函数，别再写 `new Date(x).toISOString()`。

显示格式统一是 `YYYY年MM月DD日 HH:mm:ss`（时刻）/ `YYYY年MM月DD日`（日期）/ `YYYY年MM月`（月份）：
原来不显示秒的地方（`fmtMinute`）改后仍不显示秒；时间轴那种一格三十几像素的列用
`fmtDayCompact`（`12月05日`，年份在 tooltip 里）；业务日 / `dt` / `source_dt` 是 UTC 日标签，
用 `fmtDay` 做字面改写（不做时区换算）；接口参数、分组键、日期控件用**机器值**
`toIsoDate` / `todayDate`（`YYYY-MM-DD`）——两者不能混用。

展示时区**不在前端写死**：`GET /api/config` 的 `display` 段（`zone` / `offsetMinutes`）由服务端
`platform.display.timezone`（默认 `Asia/Shanghai`）下发，页面启动时调 `configureDisplayZone()` 写进
`utils.js` 的 `displayZone`。改时区只改配置，不要再去改前端常量。完整口径见
[docs/TIME_SEMANTICS.md](docs/TIME_SEMANTICS.md)。

| 页面 | 能做什么 |
|---|---|
| 查询台 `#/query` | SQL 编辑器（Ctrl/⌘+Enter 执行）、结果边到边渲染（SSE）、表格（类型标注、数值右对齐、NULL 置灰）、耗时/截断提示、QueryStats、复制 TSV；P1/P2 新增：历史/收藏抽屉（按当前用户隔离）、参数化模板抽屉（白名单变量安全替换）、结果导出 Excel（`query.export` 审计）、表格/柱状/折线图切换 |
| 表浏览 `#/tables` | 三层表清单 + 采样预览（20/50/200 行，表头带字段中文名）；表项带分层/敏感级别/新鲜度徽标，选中后显示负责人、业务域、保留期、SLA 和最近更新时间；一键「在查询台打开」 |
| 批作业 `#/jobs` | 按白名单触发作业、运行记录自动刷新、点开看退出码/耗时/日志尾部（RUNNING 时用 SSE 实时跟）；运行中可确认后取消作业 |
| 指标语义 `#/semantics` | 选指标/维度/过滤，预览 Trino / Spark 两种方言 SQL，或直接执行语义查询 |
| 到达与处理 `#/pipeline` | 按业务日看上游到达与四层（LANDING/ODS/DWD/ADS）处理：顶部状态条 + 四张 KPI（今日到达、覆盖业务日、有缺口、应到未到）、**矩阵/月历两种视图**（矩阵=共享时间轴 + 柱状图可切业务日/到达日、阶段行固定按业务日；月历=整月七列网格，格内只给状态色与两个量）、RUN/DQ 旁证行与右侧区间面板；明细表点击行打开单日抽屉（四层数字、跨层对账、延迟、运行、质量、入湖批次、下一步命令）。视图缺省按角色（BATCH/OPS 矩阵、只读角色月历），切换同时换窗口（矩阵近 14 天 / 月历整月）。明细表的「完成时间」优先取 `ops.layer_writes` 写入账本里该日该层的首条首次完成记录（`transform` 每写完一层就把本轮实际写过的业务日逐日追加一行，带 `run_id`；重写记 `REWRITE` 不冒充首次完成），账本启用前的历史日退回 `min/max(updated_at)` 推断并以灰字标注——**页面上的时刻一律北京时间（UTC+8），「数据日期」仍是 UTC 日标签**（业务日 D = 北京时间 D 08:00 → D+1 08:00；`kpi.today` 与到达日归集用北京日界，`future` 仍按 UTC 判，见 `docs/PIPELINE_CALENDAR_DESIGN.md` §4.6）。60s 轮询、切后台暂停，URL 记录 `from/to/axis/view/status/date` |
| 审计 `#/audit` | 最近审计事件（动作/身份/字段/SQL 指纹）；按事件 ID 调阅脱敏 SQL 原文、置位/解除法律保全。列表 QUERY 或 AUDITOR 角色都能看（viewer / analyst / operator / auditor 四个账号，`admin` 不行），原文与保全需 AUDITOR 角色 |
| 数据治理 `#/governance` | 质量检查失败项、表级资产档案、表/列血缘（可反查写入 run 与快照）、保留审计事件；点 run_id 跳到对应作业日志 |
| 配置 `#/config` | 目录名 / 查询上限 / 作业卡片对所有角色可见；仓库 / Trino 连接 / 作业命令模板仅 BATCH / OPS 回显，可展开原始 JSON |

首次打开先走登录页（演示账号 `viewer` / `analyst` / `operator` / `auditor` / `approver` / `admin`，密码与用户名相同；`approver` 是 PRD Q7 的导出审批人）；
口令只留在内存，不写 `sessionStorage` / `localStorage`，因此刷新页面要重新登录，XSS 拿不到持久化凭据。
顶栏显示当前账号与角色，「退出」清内存凭据。服务本身仍是无状态 Basic，没有服务端会话；
`external` 模式下登录页会提示由网关接管认证（生产应由网关发 HttpOnly Cookie，前端不碰口令）。

```bash
bin/build-ui.sh                    # 首次会 npm install，然后 vite build
npm --prefix lake-ui run dev       # 开发模式 5173，/api 与 /actuator 代理到 8088
npm --prefix lake-ui run mock      # 没有 Trino / Docker 时：4173 起个假后端，纯验前端
npm --prefix lake-ui run lint      # ESLint（Vue + JS）
npm --prefix lake-ui run typecheck # vue-tsc 类型检查
npm --prefix lake-ui run test      # Vitest 单测（如 PipelineView 纯函数口径）
```

`bin/build.sh` 会先构建前端再打包；只编后端时用 `SKIP_UI=1 bin/build.sh`（认不到 node 也会自动跳过）。

几个实现上的取舍：

- **同源托管，不做 CORS**：前端和接口同一个端口，省掉跨域配置；开发期靠 Vite proxy，而不是给后端开 CORS。
- **hash 路由**：`#/query`，静态资源托管不需要服务端做 history fallback。
- **`/ui/` 需要显式跳转**：Spring 只有根路径有 welcome page，目录请求不会自动找 `index.html`。
  WebFlux 没有 `ViewControllerRegistry`，所以用一条 `RouterFunction` 把 `/ui`、`/ui/` 307 到 `/ui/index.html`。
- **缺资源返回 404**：`NoResourceFoundException` 是 `ResponseStatusException` 的子类，`ErrorMapper` 统一按
  状态码翻译，兜底的 `Exception` handler 就不会把它吞成 500（前端加载旧 assets 时会踩到）。
- **深链可分享**：`#/query?sql=select...&run=1` 打开即执行，`#/jobs?run=<runId>` 直达某次作业的日志。
- SQL 存 localStorage，结果只在内存里，不落盘。

### 错误码与排障

接口的机器可判字段是 `code`（不是中文 message，也不是 HTTP status）。错误体长这样：

```json
{
  "code": "BATCH_RUN_NOT_FOUND",
  "status": 404,
  "message": "没有这个运行记录: run-123",
  "hint": "先用 POST /api/batch/runs 确认 runId",
  "details": { "runId": "run-123" },
  "traceId": "0af7651916cd43dd"
}
```

- 完整码表见 [docs/ERROR_CODES.md](docs/ERROR_CODES.md)，运行时也能从 `GET /api/errors` 取；
  改了 `ErrorCode` 枚举必须重新生成文档（命令写在文档开头），CI 会比对。
- `traceId` 与响应的 `X-Request-Id`、访问日志是同一个值；报 5xx 时把它给运维就能串起日志。
- 429 / 503 看 HTTP `Retry-After` 退避；前端按 `code` 分支（401 跳登录、429 重试），
  网络失败用本地伪码 `CLIENT_NETWORK`。

## 接集群（HMS + MinIO + Trino）

```bash
# 0. 首次：装 Docker Engine + Compose v2（含镜像加速，约 3 分钟）
bash bin/install-docker.sh        # 装完 newgrp docker 或重新登录

# 1. 起基础设施（Postgres 存 HMS 元数据，MinIO 存数据；Trino 按需另行拉起）
bin/infra.sh up                   # 起 Postgres + MinIO + HMS；首次构建 HMS + 拉镜像，约 5-10 分钟，常驻约 0.75 GB
bin/infra.sh doctor               # 端口 / HTTP 自检（Trino 未起时自动跳过相关项）

# 2. 用集群配置跑批（Hive catalog + s3a 仓库）
cp conf/platform.properties.example conf/platform.properties
bin/build.sh                     # 预生成 classpath（含 -Ps3 的 iceberg-aws-bundle + hadoop-aws）
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties  # 本地夹具
bin/dev-batch.sh --job all --ingest-source data/fixtures/orders  # 运行时只做 java -cp

# 3. Trino 即席查询（默认不起 Trino，常驻约 0.8 GB，用完 bin/infra.sh stop trino 回收）
bin/infra.sh up trino
bin/trino-query.sh --list
bin/trino-query.sh --sql-file sql/adhoc/01_daily_revenue.sql
bin/trino-query.sh --sql "select count(*) from iceberg.lake.silver_orders" --stats
# 占位符参数化：${var} 由 platform-common:SqlParams 预处理，缺参的语句自动跳过
bin/trino-query.sh --sql-file sql/adhoc/04_time_travel.sql --params snapshot_id=123456
```

> 即席查询由 `lake-adhoc` 模块承载：协议层用**官方 `trino-jdbc`**（与 lake-service 同一套 client，只要 JDBC URL，不依赖 `trino` 命令或 `docker exec`），
> 项目只保留 `${var}` 预处理（`platform-common` 的 `SqlParams`，复用 `SqlScript.split()` 切句）和表格显示层（`TableFormatter`，处理中文对齐）。
> `bin/build.sh` 预生成 classpath，`trino-query.sh` 用 `java -cp` 直起（不再每次走 Maven），一次 JVM 完成预处理 + 执行 + 输出；`--limit`（默认 200）做客户端截断。

> 安装、镜像加速、端口、扩展新依赖（Kafka/ClickHouse/Redis……）和排错，全部见
> **[`infra/README.md`](infra/README.md)**。
>
> 两点与老版本的差异：MinIO 社区镜像 2026 年已从 Docker Hub / Quay 下线，compose 改用
> `bitnamilegacy/minio` 归档镜像（仅限本地开发）；HMS 镜像在 `infra/hive/` 里补了 Postgres
> 驱动和幂等的 `-initOrUpgradeSchema`，不会再出现「第二次启动因表已存在而退出」。
> 生产上通常换成企业自己的 HMS / 对象存储，配置只改 `platform.catalog.type / hive.uri / warehouse`。

### S3 依赖：为什么 IDE 会报「找不到依赖项」

这两个包只在 `spark-batch` 的 `s3` profile 里声明，**默认构建不激活、也不会下载**，所以第一次在 IDE 里勾上 profile 就会报红：

| 坐标 | 作用 | 体积 |
| --- | --- | --- |
| `org.apache.iceberg:iceberg-aws-bundle:1.11.0` | Iceberg 的 `S3FileIO`，读写 metadata / data 文件 | ~30 MB |
| `org.apache.hadoop:hadoop-aws:3.4.2` | Spark 的 `s3a://` 文件系统，传递引入 `com.amazonaws:aws-java-sdk-bundle`（版本由 Hadoop 3.4.2 决定） | 1 MB + 268 MB |

坐标本身在中央仓库（和阿里云镜像）都存在，缺的是本地仓库副本。两条命令解决：

```bash
# 1) 首次：父 pom 和 platform-common 得先进本地仓库，否则依赖树解析不出来
mvn -N install -DskipTests
mvn -pl platform-common install -DskipTests
# 2) 预下载 s3 相关依赖（含传递依赖）
mvn -Ps3 -pl spark-batch dependency:go-offline
```

IDEA 侧同时确认：Maven 面板勾选 `s3` profile、`Settings → Build Tools → Maven → Local repository` 指向 `~/.m2/repository`、没开 Offline work，然后 `Reload All Maven Projects`。

`hadoop-aws` 的版本必须与 Spark 发行版自带的 Hadoop 对齐（Spark 4.1.4 官方包是 3.4.2），不一致会在运行期报 `NoSuchMethodError`；换集群时用 `-Dhadoop.version=` 覆盖。

已经有 Spark 集群时，用 `bin/submit-batch.sh` 提交（自动 `--packages` 拉 Iceberg runtime）：

```bash
SPARK_MASTER=yarn bin/submit-batch.sh --job all \
  --catalog-type hive --hive-uri thrift://hms:9083 --warehouse s3a://lake/warehouse
```

## 工程化：CI、全栈与冒烟

功能能跑不等于可重复验证。这一层把「三条命令跑通」变成机器保证：

```bash
bin/stack.sh up          # 一键全栈：构建 jar → 起 infra/Trino → 跑批 → 起服务容器
bin/stack.sh up --monitoring   # 再加 Prometheus(:9090) + Grafana(:3000)，SLO 面板自动装载
bin/stack.sh smoke       # 端到端冒烟（容器模式，批作业检查自动跳过）
bin/stack.sh batch --job all   # 批作业在宿主机跑（容器内没有 Maven/Spark 运行时）
bin/stack.sh down        # 停服务与 infra，保留数据卷
```

- **CI（`.github/workflows/ci.yml`）**：PR / push 跑 JDK 21 + Node 22 的 `mvn verify`
  （含 Spark 真实建表/MERGE/加列/清理快照的集成测试），并归档 surefire 报告与 jar；
  `build` 通过后所有 PR / push / 手动触发都跑 E2E：先起 Postgres/MinIO/HMS、生成本地契约夹具，再以外部源模式跑
  `bin/dev-batch.sh --job all --ingest-source data/fixtures/orders`（init → ingest → transform → quality → maintain → show）、再起 Trino、
  启动服务、执行 `bin/smoke.sh`。
- **CodeQL（`.github/workflows/codeql.yml`）**：PR / push（master/main）与每周一用 JDK 21
  构建整个 Maven reactor 后做 Java/Kotlin 安全扫描，用 `security-extended` 查询集，
  排除 `src/test`（见 `.github/codeql/codeql-config.yml`）；告警进 Security → Code scanning，
  并在 PR 上显示。私有仓库需先开启 GitHub Code Security，否则 SARIF 上传会被拒绝。
- **Dependabot（`.github/dependabot.yml`）**：每周检查 Maven / npm / GitHub Actions 依赖，
  minor/patch 合并成一个 `deps` PR（major 单独 PR，不 `ignore`，避免挡掉大版本安全修复）；
  `.github/workflows/dependency-review.yml` 在 PR 上展示依赖 diff 并拦下新增高危漏洞。
  需在 GitHub 设置里先开 Dependency graph + Dependabot alerts 才生效。
- **全栈模式（`infra/docker-compose.full.yml`）**：在原有 infra 之上加 `lake-service` 容器。
  容器里的服务关闭批作业（`LAKE_BATCH_ENABLED=false`），因为镜像只带 JRE，没有
  `bin/dev-batch.sh` 需要的 Maven/Spark classpath；批作业用 `bin/stack.sh batch` 在宿主机执行。
  `bin/stack.sh` 会生成 `conf/platform.stack.properties`（集群模式：HMS + MinIO），
  不覆盖你自己的 `conf/platform.properties`。
- **可观测性（P2）**：`lake-service` 内置 Micrometer Prometheus registry，`/actuator/prometheus`
  可被直接抓取；`bin/infra.sh up monitoring` 起 Prometheus + Grafana，自动装载 SLO 告警规则
  和「Lakehouse · lake-service SLI/SLO」面板（详见 [`docs/OBSERVABILITY.md`](docs/OBSERVABILITY.md)）。
- **外部调度（`scheduler/`）**：`bin/scheduled-batch.sh` 调用服务并等终态——业务写入作业按
  `(job, 逻辑日期)` 幂等，只读/审计作业按服务端下发的语义不带键（每次都真跑），
  退出码直接当调度任务状态；Airflow DAG 把 `ingest → transform` 每日串跑、`maintain` 单独定时、
  `readiness-scan` 独立每 6 小时刷一次落地库存（`dag_lakehouse_inventory.py`，观测链路，不挡日更），
  DolphinScheduler 与 crontab 也有对应入口（详见 [`scheduler/README.md`](scheduler/README.md)）。
- **权限（`docs/SECURITY.md`）**：服务支持 `lake.security.mode=external`，只信任网关注入的身份头 +
  共享密钥（无密钥 fail closed）；另附 Trino LDAP + 表级授权规则与 HMS Ranger 插件模板。
  生产化的权限 / 审计 / 合规设计见 [`docs/gap/G04_DESIGN.md`](docs/gap/G04_DESIGN.md)。
- **并发写（`docs/CONCURRENCY.md`）**：`IcebergConcurrentWriteTest` 用两个写入者并发提交同一张表，
  验证乐观锁不会产生静默数据丢失；HMS catalog 的提交语义与集群手动确认步骤也写在文档里。
- **湖表指标**：`IcebergTableMetrics` 每 60s 查 `$files` / `$snapshots`，把文件数、平均文件大小、
  快照数打到 Prometheus（Grafana 面板已加两屏），配置见 `lake.metrics.iceberg.*`。
- **存储清理（`docs/STORAGE.md`）**：表属性已开 `write.metadata.delete-after-commit.enabled`；
  另附 bucket lifecycle 模板（`bin/storage-lifecycle.sh`）与 `maintain` 的 `remove_orphan_files`，
  前者清分片/非当前版本，后者做引用感知的孤儿文件清理。
- **冒烟脚本（`bin/smoke.sh`）**：健康检查、401 鉴权、配置回显、表清单、同步查询、SSE、
  语义层 render/query、资产目录、质量结果、血缘、保留审计、审计事件、只读守卫、Prometheus 指标抓取；服务开了批作业时还会真的
  提交一次 `show` 并等到 `SUCCEEDED`。容器模式用 `SMOKE_BATCH=0` 跳过批作业项。
  失败非零退出，可直接放进 CI；检查项数以脚本末尾打印的为准（容器模式少了批作业那几项）。

## 批处理作业

| job | 做什么 | 关键点 |
|---|---|---|
| `init` | 建库 + 三层表 + `ops.batch_runs` | 幂等；表属性含 `format-version=2`、CoW 写模式；运行历史表放独立 `ops` namespace，不进业务表清单 |
| `ingest` | 只读外部落地目录 → 写入 ODS | 日常窗口从 bronze 的 `max(source_dt)` 水位线之后增量列 `dt=` 目录（无水位线回退 7 天，`--days` 可显式覆盖；追平今天则成功跳过；另按落地文件 mtime 探测水位线之前的重投日一并重读），不造数、不创建落地区；目录缺失/窗口内无文件/schema 与契约不兼容即失败；上游新增列自动 `ADD COLUMNS` 后当次写入，改类型/缺列拒绝；每行带 `run_id` 可回溯批次 |
| `fixture-source` | 生成显式契约夹具（CLI 专用） | 测试替身，不是生产数据；需 `--allow-fixture` + 路径含 `fixtures/`，不进服务白名单；含 3% 重复单 + 10% 迟到，用于验重投收敛与按事件时间入分区；按天幂等跳过：已有 `_SUCCESS` 且 `_fixture_meta` 的 `orders-per-day` 一致就跳过，`--force` 强制重建 |
| `transform` | ODS→DWD `MERGE`，DWD→ADS `INSERT OVERWRITE` | 两个入口用**同一个 `--days` 窗口**（默认 7）；只扫近 N 天分区、只更新变化的行。gold 若比 silver 宽一天就会每天全表重写，把所有分区的 `updated_at` 刷成同一时刻。日常窗口与 SQL 过滤条件对齐为最近 `--days` 个 UTC 自然日 `[today-(days-1), today]`（上界 `< tomorrow`，不再提前写出未来分区）；每层写完后把本轮实际写过的业务日逐日追加进 `ops.layer_writes`（键 `(logical_date, layer, run_id)`，带 `first_done` 标记；`--logical-date` 回填同样记账但已有数据的日子记 `first_done=false`）；首次运行 `init` 会用 V13 把老表 `ops.layer_progress` 的首次完成记录搬进新账本 |
| `evolve` | 加 `channel` 列并回填 | 纯元数据变更 + CoW 重写，用来演示 schema 演进 |
| `maintain` | 默认只做安全压缩：`rewrite_data_files` / `rewrite_manifests`；`--cleanup` 才清过期快照 + 孤儿文件 | 建议按天调度；`--cleanup` 是破坏性操作，必须带 `--approval <ticket>` 并通过新鲜备份门（不通过退出码 4），阈值由 `platform.maintain.*` 配置，`orphan-retention-hours >= snapshot-retention-days * 24 + 24`（默认 7 天 / 10 个快照 / 240h） |
| `show` | 快照、历史、分区布局、数据抽样 | 只读巡检 |
| `verify-sql` | 用 Spark 执行 ad-hoc 脚本 | 跳过 `@trino-only` 语句，其余做最小方言适配 |
| `restore-verify` | 恢复后只读校验（CLI 专用，不进 `--job all`） | `--manifest <path>`：先验同批次（`metadata_id/batch == backup_id`），再逐表比对 snapshot / 行数 / 分区数 / schema_hash 与指标口径（`gmv`）；一致退出 0，不一致退出 4；不写任何表 |
| `quality` | 跑 12 项数据质量检查（含跨层对账 / 域完整性 / 分布异常） | 日常按 `--days` 窗口逐日覆盖有数据的日子（`logical_date=D`），无数据日跳过；`gold_row_count` 保持全表口径（`NULL`）；ERROR 失败即作业 FAILED；`--inject-faults` 注入脏数据，`--inject-missing-rows <n>` 注入缺失行验对账阻断 |
| `retention` | 按保留期列/删旧分区 + 库存表清理 | 默认 dry-run，`--execute` 才真删；`--execute` 必须带 `--approval <ticket>` 且新鲜备份门通过（不通过退出码 4）；业务表按 `retentionDays`，`ops.data_readiness` 按 `checked_ms` 留 30 天（只删 `INVENTORY`）；前后写 `ops.retention_audit`（含审批号） |
| `readiness` | 单日调度闸门 | 只查 `--logical-date` 那一天，做分区/文件数/schema 抽样，写 `check_kind='GATE'` 行；结果供 `/api/batch/readiness/{job}` 查询 |
| `readiness-scan` | 落地区库存扫描 | 扫 `--days`（默认 92）窗口内每天的 `dt=` 目录，每天写一行 `check_kind='INVENTORY'` 的库存（文件数/字节/到达时刻）；目录不存在也写行，不进 `--job all` |

每个 job 跑完（无论成功失败）都会往 `ops.batch_runs` 落一行终态：`run_id / job / status / 耗时 / 日志路径`。
`run_id` 由 lake-service 生成并通过 `BATCH_RUN_ID` 环境变量注入，所以服务重启后从表里读回的记录
还能和原来的日志文件对上；不想记账加 `--no-record`。

`bronze_orders` 每行的 `run_id` 用的是同一个值，可以直接 join `ops.batch_runs` 定位数据是哪次任务导入的
（`maintain` 清理快照后仍可查）。老仓库首次跑 `ingest` 会先 `ADD COLUMNS` 补列，并删掉 `run_id` 为空的历史行。

作业名和页面文案只在 `platform-common` 的 `LakeJobs` 里定义一次：`BatchApp` 的注册键、`--job` 的取值、
服务端 `lake.batch.allowed-jobs` 的默认白名单都取它；标题/描述/分组/是否仅命令行在 `LakeJobs.METAS`，
由 `GET /api/config` 的 `batch.jobs` 下发给页面，前端只负责渲染。改名字时不会出现「页面还认、进程不认」的错位。

## 备份、恢复与容灾

> **快照不是备份**：Iceberg 快照和时间旅行跟 warehouse 在同一套 metadata/对象存储里，一起坏。
> 灾难恢复靠独立备份桶 + `pg_dump`；完整恢复目标、恢复步骤与演练模板见
> [`docs/BACKUP_RESTORE.md`](docs/BACKUP_RESTORE.md)，设计依据见 [`docs/gap/G03_DESIGN.md`](docs/gap/G03_DESIGN.md)。

**恢复目标（最小实现）**：覆盖 HMS 元库 / 状态库（`lake_batch` + `lake_audit`）/ warehouse；
RPO 24h、RTO 4h；**只支持同批次冷备份**（元数据与数据同一 `backup_id`，跨批次组合一律拒绝，退出码 4）；
元数据 15–60 min 高频备份作为可选增强。

```bash
# 1) 冷备份（先 --dry-run 看计划；--scope metadata 只备元数据，15–60 min 一个点）
bin/backup.sh --scope full --dry-run
bin/backup.sh --scope full --target file:///tmp/lake-backup     # 产出 <backup_id>/manifest.json + sha256，原子发布
bin/backup.sh --scope metadata --target file:///tmp/lake-backup

# 2) 空环境恢复（--confirm 必填；恢复前先看 --dry-run 的清单）
bin/restore.sh --backup <backup_id> --backup-root /tmp/lake-backup --target /tmp/lake-restore --confirm
#    → pg_restore 状态库与 HMS 元库 → warehouse 对象回拷 → 状态重置 SQL（RUNNING/QUEUED 作废）
#    → 可选 --start-service 只读启动，体检 /actuator/health 与 POST /api/batch/runs

# 3) 恢复后只读校验：同批次 + 每表 snapshot_id / 行数 / 分区数 / schema_hash + 指标口径（gmv）
bin/dev-batch.sh --job restore-verify --manifest /tmp/lake-backup/<backup_id>/manifest.json \
  --conf conf/platform.restore.properties
#    一致退出 0，不一致退出 4（BlockingJobException）

# 4) 恢复演练记录写到 docs/drills/YYYY-MM-DD.md（模板见 docs/BACKUP_RESTORE.md）
```

**破坏性操作的最小防护门**（`RetentionJob` / `MaintainJob` / `stack.sh` / `infra.sh`）：

- `maintain --cleanup`（清过期快照 + 孤儿文件）与 `retention --execute`（真删分区）必须带
  `--approval <ticket>`，并通过**新鲜备份门**：`platform.backup.manifest-uri` 可读、
  `now - finished_ms <= platform.backup.max-age-minutes`（默认 1440）、manifest `tables` 覆盖目标表、
  `retention.legal_hold` 为 `false`；不通过统一抛 `BlockingJobException`（退出码 4）。
- 只有 `platform.backup.allow-force=true` 且带 `--reason` 时 `--force` 才能越过门，并打 `AUDIT event=backup.gate.force`。
- `--force` 审计写入 `ops.retention_audit.detail`（`approval=<ticket>`）；`maintain` / `retention` 的每次清理都打 `AUDIT` 日志。
- `bin/stack.sh clean` / `bin/infra.sh clean` 必须显式 `--yes`（缺了 `exit 2`），`LAKE_ENV=prod` 直接禁用。
- 配置模板：`conf/platform.restore.properties.example`（演练/恢复环境）。
  `bin/dev-batch.sh --job maintain --cleanup --approval OPS-1234` 与
  `bin/dev-batch.sh --job retention --execute --approval OPS-1234` 是受门控的两个入口。

## 即席查询脚本（`sql/adhoc/`）

| 脚本 | 内容 |
|---|---|
| `01_daily_revenue.sql` | 每日 GMV / 退款 / 净收入 / 退款率 |
| `02_top_merchants.sql` | 商户 GMV 排行 |
| `03_partition_pruning.sql` | 两条 `EXPLAIN` 对比分区裁剪 |
| `04_time_travel.sql` | `$snapshots`、`FOR VERSION AS OF`、`FOR TIMESTAMP AS OF` |
| `05_table_health.sql` | `$files` / `$partitions` 小文件与分区巡检 |
| `06_refund_by_category.sql` | 品类退款率（经方言适配可用 Spark 校验） |
| `07_channel_mix.sql` | 渠道结构（需先跑过 `--job evolve`） |

### 脱敏视图（`platform-common/src/main/resources/sql/view/`）

明细表另有按角色授权的 Trino 视图：`*_masked`（analyst，merchant_id 明文）与
`*_restricted`（viewer，merchant_id 也哈希）。服务启动后在后台线程异步创建，不占启动线程（避免
Trino 慢时拖住 readiness）；若 Trino 或基础表还没就绪，会按指数退避补建
（`lake.views.retry-initial-delay-ms` / `retry-max-delay-ms`，默认 5s→60s），
就绪后采样自行恢复，不必重启服务。纯 Trino 环境用 `bin/init-views.sh --user etl` 手动建
（`--print-only` 先看渲染后的 SQL）。列口径与验证命令见 [SECURITY.md](docs/SECURITY.md#4-敏感列分级视图--列掩码)。

## 几个关键设计决定

**1. 行级写一律 copy-on-write，不用 merge-on-read。**
读取侧（Trino）处理 MoR 的 delete file 跨引擎容易踩坑：Spark 写出来的删除文件，
Trino 的 Iceberg connector 必须按 position/equality delete 正确合并，版本不齐时结果会静默出错。
CoW 的代价是写放大，换来的是「Spark 写、Trino 读」零兼容问题。如果以后只让 Spark 读，
或者两端版本都验证过，把 `platform.write-mode=merge-on-read` 打开即可。

**2. ODS/DWD 用 `days(event_time)` 隐藏分区，不用入湖日期。**
上游落地文件按 `dt=YYYY-MM-DD` 分目录，但写入时 Iceberg 按 `event_time` 自己路由——
迟到数据会进正确的历史分区，不需要重跑整个目录。
在此之上各表再挂一个"身份分区"（bronze `source_dt`、silver `dt`），让「按投递日查入湖量」
「按月按业务日汇总」这类查询也能裁剪：`dt`/`source_dt` 与 `days(event_time)` 是一对一关系，
分区数不增长，只是给同一个文件多一条可裁剪的路径。**不要删掉 `days(event_time)`**——
按 `event_time` 的窗口查询（silver 的质量检查）全靠它。

**3. 去重用 `MERGE` + `row_number()`，不做全量覆盖。**
`WHEN MATCHED AND s.event_time > t.event_time` 保证只更新真正变了的行；
`WHERE event_time >= current_date() - INTERVAL 7 DAYS` 让每次只碰最近几个分区。

**4. 快照和文件要定期治理。**
`rewrite_data_files` 合并小文件、`rewrite_manifests` 控制元数据规模、`expire_snapshots` 清历史。
不管的话元数据目录会越滚越大，Trino 查询规划也会变慢。

**5. 统一 UTC。**
`spark.sql.session.timeZone=UTC`，避免「按天汇总」在不同时区下结果对不上。
存储与计算只用 UTC、业务日是 UTC 日标签、北京时间只做展示与「今天」日界、JDBC 边界不传
`Timestamp`、绝对时刻用 epoch 毫秒、时区常量单一来源——六条规则与反例见
[docs/TIME_SEMANTICS.md](docs/TIME_SEMANTICS.md)。

## 踩过的坑（都在代码里做了兜底）

- **JDK17+ 反射限制**：`.mvn/jvm.config` 已配好 `--add-opens`；用 `spark-submit` 部署时放进
  `--conf spark.driver.extraJavaOptions` / `spark.executor.extraJavaOptions`。
- **Scala 2.13 原生带 `scala.jdk.CollectionConverters`**：Spark 4.1 已是 Scala 2.13，
  Iceberg 的 `CALL ... rewrite_data_files` 无需再显式引 `scala-collection-compat`（已从 pom 移除）。
- **Spark 4.1 + Iceberg 1.11 的参数绑定**：Iceberg SQL 扩展注入的 parser 会丢掉 `?` 参数上下文
  （SPARK-59672），`spark.sql(sql, args)` 报 `UNBOUND_SQL_PARAMETER`；`PlatformConfig` 已显式打开
  `spark.sql.legacy.parameterSubstitution.constantsOnly=true` 走 analyzer 兜底（Iceberg 1.12 才从扩展侧修）。
- **Spark 4 行为对齐**：`spark.sql.ansi.enabled=false` 保持 3.5 的非 ANSI 语义（否则非法 cast/除零直接抛异常）；
  s3a 的 Magic Committer 也显式关掉（`spark.hadoop.fs.s3a.committer.magic.enabled=false`），
  Spark 4.1 起它默认开启。Log4j/Slf4j 版本与 Spark 4.1.4 对齐（2.24.3 / 2.0.17），
  版本错配会在建 SparkSession 时报 `ServiceLoaderUtil.loadServices` 的 `NoSuchMethodError`。
- **Hadoop catalog 不支持 namespace 元数据**：`CREATE DATABASE ... COMMENT 'xxx'` 会报
  `metadata is not supported`，所以建库 DDL 故意不带 COMMENT。
- **Trino 查元数据表**：`silver_orders$snapshots` 里的 `$` 要加双引号：
  `FROM iceberg.lake."silver_orders$snapshots"`。
- **Trino 脚本想在 Spark 上校验**：`date_add('day', -6, current_date)` 这类 Trino 语法 Spark 不认，
  `TrinoDialect` 只做最小替换（`date_add` / 带引号的 `INTERVAL` 字面量），
  带 `@trino-only` 标记的语句（`$snapshots` 元数据表、`FOR VERSION AS OF`）直接跳过——
  别指望它当通用方言翻译器用。
- **跑批前先构建**：`bin/dev-batch.sh` 现在是 `java -cp` 薄封装，依赖 `bin/build.sh`
  生成的 jar 和 `spark-batch/target/classpath.txt`；没构建过会直接报错退出，
  不会再偷偷跑一次 `mvn package`（并发作业抢同一个 `target/` 的老问题已消除）。
