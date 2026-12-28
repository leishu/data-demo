# G03_DESIGN — 备份、恢复与容灾的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §3.1「G03」的配套设计稿，回答「怎么实现、怎么验收」。
> 状态：设计稿（2026-12）。G03.1 的 RPO/RTO 数值需业务 / 合规 / 运维三方签字；G03.2 / G03.3 的脚本可先在
> 本地 compose + 夹具环境落地；G03.4 的 HA 以「快速重建」为 demo 基线，托管 HA 由部署环境提供。
> 与 G02 的关系：G02 管「作业按什么顺序跑、失败怎么分级」，G03 管「这些状态和数据没了怎么回来」。
> G03 复用 G02 的 `run_id` / `logical_date` / `failure_class` / 退出码，不另起一套运行模型。

## 1. 结论

G03 的落点不是「在控制台加一个备份按钮」，而是先把**恢复单元**定义清楚，再为每个单元定 RPO/RTO、
备份频率、恢复入口和验收方式。

- **快照不是备份**。Iceberg 快照和时间旅行只能解决「表还在、catalog 还能读」时的误操作；
  同一个 HMS / 对象存储 / catalog 出问题，快照会一起没。它最多是恢复链的第一道缓冲，不能当容灾。
- **备份不是「有文件」，而是「有 manifest、有校验、有演练记录」**。没有恢复过、没有对过行数和口径的备份，
  只能算「可能有用的一堆字节」。
- **恢复单元不止业务表**。至少包括：catalog 元数据（HMS + Postgres）、湖表数据与 Iceberg metadata、
  lake-service 状态库（`lake_batch` / `lake_audit`）、`ops.*` 治理产物、配置与密钥、日志与审计。
  每一类丢失的后果和恢复方式都不同，不能用一个 `pg_dump` 概括。
- **元数据与数据必须同批次恢复**。冷备份自带同批次的 `postgres/metastore.dump`，manifest 用
  `metadata.metadata_id == backup_id` 记录这层绑定；热备点只能用于「warehouse 还在」的元数据单点恢复，
  或显式授权、降级验收的跨批次组合。默认不做「热点元数据 + 旧 warehouse」的拼装。
- **HA 和备份解决的不是同一件事**。HA 解决实例/可用区故障，备份解决逻辑损坏、误删和区域级灾难；
  做了 HA 仍然要备份，做了备份也不等于服务能自动切换。
- **先做 RPO/RTO 与元数据恢复，再做数据复制和 HA**。没有恢复目标和恢复顺序，跨区复制和 HA 只会变成
  「多买一份资源」，出事时仍然不知道怎么切、切过去是否可信。
- **复用现有能力，不重造存储层**：`ops.batch_runs` 的跨引擎归档、状态库版本化 DDL、
  `ShowJob` / `quality` / `verify-sql`、`../../bin/stack.sh` 的 compose 编排、`JobDispatcher` 的数据库锁，
  都是 G03 的现成积木。

### 1.1 四种「恢复」不要混

| 能力 | 解决什么 | 不解决什么 | 现有锚点 |
|---|---|---|---|
| Iceberg 快照 / 时间旅行 | 表还在、catalog 可读时的误删、误改、错误写入；可回到某个 snapshot | catalog / 对象存储 / 区域整体丢失；快照被 `expire_snapshots` 清掉后 | `../../sql/adhoc/04_time_travel.sql`、`MaintainJob` |
| 备份 / 恢复 | 逻辑损坏、误删表、误清快照、状态库损坏、区域故障 | 秒级自动切换；单实例故障的连续可用 | 本文；目前没有 |
| HA / 故障切换 | 单实例、单可用区故障；缩短 MTTR | 逻辑错误、误删、跨区域灾难 | `JobDispatcher` 的数据库锁、无状态服务；基础设施 HA 目前没有 |
| 业务保留（retention） | 按合规/成本删除旧数据 | 任何恢复；删掉的数据不会因为「有备份」就自动回来 | `RetentionJob`、`GovernanceCatalog` |

> 一句话：快照管「手滑」，备份管「灾难」，HA 管「机器坏了」，retention 管「该删了」。四者互补，不能互相替代。

### 1.2 职责边界（实现时不要越界）

| 层 | 负责 | 不负责 |
|---|---|---|
| 备份编排（外部 cron / CI / 备份服务） | 备份窗口、`pg_dump`、对象复制、manifest、校验、保留与告警 | 业务语义、作业调度、恢复后的数据口径 |
| 对象存储 / Postgres / HMS / Trino | 持久化、版本控制、跨区复制、PITR、实例健康 | 湖表一致性、恢复顺序、恢复后的校验 |
| `spark-batch` | manifest 生成、恢复后只读校验（`restore-verify`）、表级恢复辅助、破坏性作业的守卫 | 通用备份调度、跨集群复制、服务状态库恢复 |
| `lake-service` | 运行态、日志尾部、审计、只读验证入口；恢复期间以 `lake.batch.enabled=false` 启动 | 备份编排、对象复制、恢复脚本 |
| 调度器 | 备份窗口内暂停/恢复 DAG；备份成功后放行 `maintain` 清理 | 备份产物校验、恢复决策 |
| 业务 / 合规 | RPO/RTO 签字、保留期、删除权、演练验收 | 具体命令与脚本 |

**备份编排必须独立于被保护的系统**：不要只把备份做成 `lake-service` 的一个定时任务，也不要只依赖
Airflow 自己。lake-service、Spark、Airflow 同时不可用时，备份仍要能跑；备份脚本要能在独立主机/CI 上执行。

**「独立」的具体含义是运行时依赖独立，不只是进程独立**：`../../bin/backup.sh` / `bin/restore.sh` 只依赖

- `pg_dump` / `pg_restore` / `psql`（或等价的 Postgres 客户端）；
- S3 兼容客户端（`aws` / `mc`）与对象存储只读或复制凭据；
- `sha256sum`、`tar`，以及一个能算 UTC ISO 时间戳的 shell（`date -u`，复杂逻辑再要 `python3`）。

**不依赖 JDK、Maven、Spark、`../../spark-batch/target/classpath.txt`，也不复用 `bin/dev-batch.sh` 的启动逻辑**。
`dev-batch.sh` 是「`java -cp` + Maven classpath」的薄封装，在灾备主机上大概率没有这些东西；
把备份脚本挂在它后面，等于把「备份能不能跑」绑定在被保护栈的构建产物上。
`pg_dump` 有服务端就够，`pg_restore` 只需要目标库可连——备份链路上不该出现 JVM 启动失败这种故障模式。
需要校验行数/口径时，才由 `restore-verify`（Spark 作业）在恢复环境里补做，那是**恢复后**的步骤，不是备份的前置条件。

## 2. 现状与缺口（代码锚点）

| 子任务 | 已有 | 缺口 |
|---|---|---|
| G03.1 RPO/RTO | 没有任何书面目标；`expire_snapshots` 默认 `retain-last=5` | 没有按表分层定义 RPO/RTO，也没有「恢复到哪个点」的口径 |
| G03.2 元数据备份 | 状态库 DDL 版本化（`../../lake-service/src/main/resources/sql/state`）；`ops.batch_runs` 归档；`--no-record` | 没有 HMS / Postgres 的定期备份、没有 manifest、没有空库恢复脚本 |
| G03.3 数据保留与跨区复制 | Iceberg 快照、`MaintainJob` 的 `expire_snapshots` / `remove_orphan_files`；`../../infra/storage/lifecycle.json` | 快照保留是教学值；没有备份桶、没有跨区复制、没有表级恢复路径 |
| G03.4 关键组件 HA | `lake-service` 无状态；`JobDispatcher` 用 Postgres 锁与计数；日志尾部进 `JdbcLogStore` | Postgres / HMS / Trino 都是单实例；没有故障切换与快速重建 runbook |
| G03.5 恢复演练 | 无 | 没有演练脚本、没有记录模板、没有「备份不可用」的判定 |
| G03.6 误删防护 | `retention` 默认 dry-run、`ops.retention_audit`、审计事件 | `maintain` 默认直接 `expire_snapshots` / `remove_orphan_files`；没有备份新鲜度门、没有双人审批、`stack clean` 无二次确认 |

### 2.1 恢复单元矩阵

先按「丢了会怎样」拆单元，而不是按组件拆。下表是 G03 的实现清单，也是 RPO/RTO 的讨论对象。

| 恢复单元 | 具体内容 | 丢失后果 | 现有保护 | G03 补什么 |
|---|---|---|---|---|
| Catalog 元数据 | HMS 的 Postgres（库/表/分区/表参数/`metadata_location`） | 表「消失」或指向错误位置；数据文件还在也读不到 | 无备份；HMS 单实例 | 定期 `pg_dump` + 空库恢复 + manifest 校验 |
| 湖表数据 + Iceberg metadata | `../../warehouse` 下的 `metadata/*.json`、manifest、数据文件 | 业务数据丢失；快照/时间旅行一起丢 | Iceberg 快照、`expire_snapshots` | 独立备份桶 + 对象复制 + 恢复后行数/口径校验 |
| 服务状态库 | `lake_batch.batch_runs`、`idempotency`、`batch_log_lines`、锁/配额表；`lake_audit.events`、`lake_audit.query_text` | 运行历史、幂等键、日志尾部、审计事件链、查询原文保险箱丢失 | 状态库 DDL 版本化；`ops.batch_runs` 归档可对账；审计事件有哈希链 | 定期 dump + 恢复后重置临时表 + 与归档对账 + 验审计链 |
| `ops.*` 治理产物 | `batch_runs`、`dq_results`、`lineage_runs`、`retention_audit`、`data_readiness`、`layer_progress`、`layer_writes` | 质量/血缘/保留审计历史丢失；不影响业务表 | 随 warehouse 一起存在 | 纳入数据备份；恢复后重跑 readiness / quality，不信任旧信号 |
| 配置与密钥 | `../../conf/platform.properties`、`application.yml` 覆盖、环境变量、S3/HMS/Trino 凭据、审计密钥 | 恢复出来的系统连不上存储 / 解不开审计原文 | 部分在 Git；部分在本地未入库 | GitOps / Vault 版本化；备份只存引用，不存明文 |
| 日志与审计 | `logs/batch/*.log`、`../../logs/audit.log`、`lake_audit.events`、`lake_audit.query_text` | 排障证据、合规审计丢失 | `JdbcLogStore` 存尾部 2000 行；审计事件落共享库 `lake_audit.events`（哈希链），本机文件 + 内存缓冲兜底 | 日志集中采集；审计事件随状态库备份，恢复后先校验哈希链；长期归档与外部锚点仍归 G04.7 |

> demo 里 HMS 元数据库和 lake-service 状态库共用同一个 Postgres（`metastore` 库，`lake_batch` / `lake_audit`
> 两个 schema）。生产建议拆成两个实例，至少两个库：HMS 坏了不能把运行态一起带走，反之亦然。
> 如果继续共用，备份要按「一个 Postgres 实例 + 两个逻辑单元」处理，恢复时一起回到同一个点。

### 2.2 失败场景与第一动作

| 场景 | 影响 | 第一动作 | 恢复来源 | 不要做 |
|---|---|---|---|---|
| 误删一张表 / 一批分区 | 单表数据缺失 | 先停写入与调度；确认是 `DELETE` 还是 `DROP` | 时间旅行 / 快照；快照已过期则用备份 | 先跑 `init` 补空表；先跑 `maintain` |
| 误清快照 | 时间旅行窗口丢失，数据文件可能还在 | 停止 `remove_orphan_files`；从备份找旧 metadata | 备份中的 metadata JSON + `register_table` | 手工改 metadata JSON 路径；直接删孤儿文件 |
| HMS 元数据库损坏 | 所有表「消失」或指向错误 | 停 Trino / Spark / lake-service；保留现场 | Postgres 备份 + warehouse 备份 | 在坏库上跑 `schematool -initSchema` |
| 状态库损坏 | 运行历史、幂等键、日志尾部丢失 | 停服务；确认 `ops.batch_runs` 归档是否可用 | 状态库备份；归档用于对账 | 让服务带着旧 `QUEUED/RUNNING` 直接启动 |
| 对象存储前缀被删 | 数据文件或 metadata 缺失 | 停写入；冻结 bucket lifecycle / 复制删除 | 对象备份 / 版本控制 / 跨区副本 | 用 `mc mirror --remove` 把备份也删掉 |
| 区域故障 | 整栈不可用 | 切 DNS / LB；在备区恢复 | 跨区副本 + 元数据备份 | 等主区恢复再决定 |
| 实例 / 可用区故障 | 单点不可用 | 重启 / 切副本 | HA；不需要恢复数据 | 把 HA 当备份，忽略逻辑损坏 |
| 坏版本写坏数据 | 数据被错误逻辑覆盖 | 回滚代码；确定最后一个正确快照 | 时间旅行 / 备份；需要数据 diff | 直接恢复到「最近备份」，可能把坏数据也带回来 |
| 密钥丢失 | 加密备份 / 审计原文解不开 | 从 KMS / Vault 找密钥或托管恢复 | 密钥托管 / escrow | 把密钥和备份放在同一个故障域 |

## 3. 逐项设计

### 3.1 G03.1 定义 RPO/RTO（先做）

#### 3.1.1 口径

- **RPO（Recovery Point Objective）**：最多能接受丢多长时间的数据。它由「备份频率 + WAL/复制延迟」
  决定，不由备份保留期决定。
- **RTO（Recovery Time Objective）**：从确认灾难到服务恢复可用、并且**通过校验**的最长时间。
  「服务进程起来」不算 RTO 达成；恢复后的行数/口径校验也算在 RTO 里。
- **可回溯窗口**：能回到多久以前，由「快照保留 + 备份保留」共同决定。要 7 天可回溯，
  快照和备份都不能短于 7 天。
- **备份点（backup point）**：manifest 里记录的每个表的 snapshot ID / metadata location。
- **恢复点（restore point）**：这次恢复实际选中的快照或备份；可以等于备份点，也可以更早。

#### 3.1.2 建议目标（待签字）

下表的数值是**建议起点**，不是承诺。真正签字时按业务可接受停摆时间、数据重算成本、存储成本调整；
如果某行达不到，就在「前提」列写清楚要加什么（更高备份频率、WAL 归档、跨区复制、重跑上游）。

| 恢复单元 | 丢失影响 | 建议 RPO 起点 | 建议 RTO 起点 | 达到前提 |
|---|---|---|---|---|
| `gold_daily_revenue`（ADS） | 对外报表直接错 | ≤ 1 个日更周期（建议先按 24h） | ≤ 2h | 每日全量备份 + 元数据小时级备份；若业务要求 <24h，必须把备份提到小时级并演练 |
| `silver_orders`（DWD） | 下游 gold 可重算，但历史去重结果丢失 | ≤ 24h | ≤ 4h | 每日备份；bronze 可重放时优先重算 |
| `bronze_orders`（ODS） | 可重放则影响小；不可重放则丢原始事实 | ≤ 24h，或不短于落地区保留期 | ≤ 8h | 落地区保留 ≥ RPO；否则 bronze 也必须独立备份 |
| `ops.*` 治理产物 | 质量/血缘/保留审计历史丢失 | ≤ 24h | ≤ 8h | 随 warehouse 备份；接受部分历史不可恢复 |
| 服务状态库（运行记录/幂等/日志尾部） | 运行历史断档；RUNNING 状态不可信 | ≤ 1 个备份周期（建议 15–60 min） | ≤ 1h | 状态库小时级 dump + `ops.batch_runs` 归档对账 |
| Catalog 元数据（HMS） | 所有表不可读 | ≤ 1 个备份周期（建议 15–60 min） | ≤ 1h | HMS Postgres 高频 dump 或托管 PITR |
| 审计事件（含原文保险箱） | 合规调查证据缺失、哈希链断档 | 随状态库备份周期（建议 15–60 min）；要求更高时上 PITR / 跨区复制 | ≤ 4h | `lake_audit.events` 已与状态库同库并纳入 dump；恢复后先跑 `bin/audit-verify.sh` 验链；保留期策略与备份保留分开定 |
| 配置 / 密钥 | 恢复环境连不上或解不开 | 变更即版本化 | ≤ 30 min | GitOps + Vault/KMS；密钥单独托管 |

几条硬约束：

- **不要把「快照保留 5 个」当成 RPO**。`retain-last` 是快照个数，不是时间；业务量小的时候 5 个快照可能覆盖
  很多天，业务量大时可能只覆盖几小时。生产用「时间窗口 + 最少个数」双约束。
- **RPO 不能小于备份系统自身的可靠性**。如果备份任务经常失败，实际 RPO 是「最后一次成功备份」到现在的距离，
  不是配置里写的频率。必须监控「最后一次成功备份距今多久」。
- **RTO 要按最坏路径算**：发现 → 决策 → 准备环境 → 恢复 Postgres → 恢复对象 → 启动 → 校验 → 切流量。
  只算 `pg_restore` 的时间会严重低估。
- **跨表一致性**：冷备份窗口内所有表在同一时点；热备份（不停写全量复制）按表快照，不保证 bronze/silver/gold 是同一批次。
  对账类报表要求跨表一致时，用冷备份或恢复后重跑 `transform`。

#### 3.1.3 约束、签字与验收

- 备份窗口：建议放在日更批处理完成之后、下一次调度之前；窗口内暂停 `maintain` 和写入作业。
  demo 可接受 15–30 分钟停顿；生产按业务低峰定。
- 保留期：日备 30 天、周备 12 周、月备 12 个月是常见起点；具体由合规和成本决定，并与 G08.4 冷热分层对齐。
- 签字产物：本文 §3.1.2 的表就是模板；签字版另存 `docs/BACKUP_SLA.md`（或公司 Confluence），
  仓库只保留模板与变更记录。签字方至少包括业务 owner、运维、合规。
- **验收**：每个恢复单元都有一行 RPO/RTO；每一行都能指到 §3.2.3 映射表里的某一行
  （频率 + 保留 + 产物），再加上具体的恢复步骤和演练记录；
  一次演练的实测 RTO 不超过目标，超过则必须调整目标或补自动化，不能「先签字再说」。
  注意「元数据 15–60 min」这条 RPO 只能由 §3.2.5 的高频元数据点撑起来，冷备份的 24h 顶不上。

### 3.2 G03.2 元数据备份与恢复

#### 3.2.1 备份范围

| 对象 | 内容 | 是否必须 | 说明 |
|---|---|---|---|
| HMS 元数据库 | Hive Metastore 的 Postgres schema（库/表/分区/表参数） | 必须 | 关键是 `TABLE_PARAMS` 里的 `metadata_location`；没有它，warehouse 里的 metadata JSON 找不到入口 |
| 服务状态库 | `lake_batch.*`、`lake_audit.query_text` | 必须 | 运行记录、幂等键、日志尾部、锁/配额、查询原文保险箱 |
| Iceberg metadata | `metadata/*.json`、manifest list、manifest、`version-hint.text`（Hadoop catalog） | 必须 | 当前 metadata JSON 是表的入口；Hive catalog 的入口在 HMS 表参数里 |
| 湖表数据文件 | `data/**`（Parquet 等） | 必须 | Iceberg 数据文件不可变，适合增量复制 |
| 非密配置 | `../../conf/platform.properties` 的非密部分、`application.yml` 覆盖、compose/Trino/HMS 配置 | 建议 | 只存配置与校验和；密钥存引用，不存明文 |
| 密钥 | S3/HMS/Trino 凭据、`LAKE_AUDIT_KEY` 等 | **不备份明文** | 由 Vault/KMS 托管；备份里只记录 key id / 路径 |
| 日志 | `logs/batch/*.log`、`../../logs/audit.log` | 可选 | 排障与合规价值高；优先走集中日志，不塞进数据库 dump |
| 调度定义 | Airflow / DolphinScheduler 的 DAG 定义 | 建议 | 以 Git 为准；调度器自己的元数据库另行备份 |

> 不要把 `../../conf/platform.properties` 里的明文口令打进备份包。demo 的示例配置含 S3/HMS 口令，
> 生产必须换成 Vault/KMS 引用；备份只保存「配置模板 + 校验和 + 密钥引用」。

#### 3.2.2 备份产物与 manifest

备份按「一次备份一个目录」组织，目录名用 UTC 时间戳，不可变：

```text
s3://<backup-bucket>/<env>/<backup_id>/          # 冷备份（全量一致点，自带同批次元数据点）
  manifest.json                    # metadata.metadata_id == backup_id
  postgres/metastore.dump          # 本批次的 HMS/状态库 dump（同批次元数据点就是它）
  postgres/lake_batch.dump         # 可选：按 schema 的逻辑 dump，便于选择性恢复
  postgres/lake_audit.dump         # 可选
  warehouse/                       # 对象复制，保持原路径；或只存 inventory + 复制前缀
  config/checksums.txt             # 非密配置 + 版本号 + sha256
  backup.log

s3://<backup-bucket>/<env>/metadata-<ts>/        # 高频元数据点（§3.2.5），不含 warehouse
  metastore.dump
  SHA256SUMS
```

两种目录不互相覆盖：冷备份有自己的 `backup_id`，高频元数据点用 `metadata-<ts>` 前缀，
`latest.json`（冷）与 `latest-metadata.json`（热点）分别指向各自最新。

**冷备份必须自带同批次元数据点**：`postgres/metastore.dump` 不只是「顺手备的 HMS」，
它是这个 `backup_id` 的官方元数据点，manifest 用 `metadata.metadata_id == backup_id` 记录下来。
这样「恢复到某个冷备份」永远是单批次组合，不需要拿一个后取的热点去凑一个旧 warehouse——
那个「凑」的动作会让 `row_count` / `metrics` 这类期望值全部失效（见 §3.2.6 的组合规则）。

`manifest.json` 至少包含：

```json
{
  "backup_id": "20261215T020000Z",
  "env": "prod",
  "started_ms": 1797300000000,
  "finished_ms": 1797300120000,
  "repo_commit": "abc1234",
  "versions": {
    "spark": "4.1.4",
    "iceberg": "1.11.0",
    "trino": "476",
    "postgres": "16",
    "lake_service": "0.x"
  },
  "catalog": { "type": "hive", "name": "iceberg", "database": "lake", "uri": "thrift://hms:9083" },
  "warehouse_uri": "s3a://lake/warehouse",
  "postgres": {
    "dump": "postgres/metastore.dump",
    "sha256": "...",
    "server_version": "16",
    "started_ms": 1797300060000,
    "finished_ms": 1797300120000
  },
  "metadata": {
    "metadata_id": "20261215T020000Z",
    "source": "cold",
    "batch": "20261215T020000Z",
    "dump": "postgres/metastore.dump",
    "sha256": "...",
    "hms_schema_version": "3.1.3",
    "started_ms": 1797300060000,
    "finished_ms": 1797300120000
  },
  "tables": [
    {
      "table": "iceberg.lake.gold_daily_revenue",
      "metadata_location": "s3a://lake/warehouse/lake.db/gold_daily_revenue/metadata/00003-....metadata.json",
      "snapshot_id": 1234567890,
      "snapshot_ts_ms": 1797298800000,
      "row_count": 4200,
      "partition_count": 30,
      "schema_hash": "..."
    }
  ],
  "metrics": [
    { "name": "gmv", "sql_id": "semantic:gmv", "expected": 1234567.89, "tolerance": 0.0 },
    { "name": "net_revenue", "sql_id": "semantic:net_revenue", "expected": 1200000.0, "tolerance": 0.0 },
    { "name": "refund_rate", "sql_id": "semantic:refund_rate", "expected": 0.0279, "tolerance": 0.0001 }
  ],
  "object_inventory": { "files": 1234, "bytes": 987654321, "sha256": "..." },
  "config_sha256": "...",
  "retention": { "until": "2027-12-15", "legal_hold": false }
}
```

要点：

- `manifest.json` 是恢复的索引，不能只存在被保护的湖里。至少写两份：备份桶 + 外部 inventory/CMDB；
  同时保留 `latest.json` 指针。
- **`backup_id` 与时间戳必须同源**：`backup_id = UTC(started_ms)` 的 ISO basic 形式
  （`20261215T020000Z` ↔ `1797300000000`，可用 `date -u -d @1797300000` 反查）。脚本里只取一次时钟，
  由它派生 `backup_id`、`started_ms`、`finished_ms`；手写示例时更要用 `date -u` 验算，
  不要照抄别的时间戳——ID 与 epoch 差一年，恢复时按 ID 选备份会选错点。
  `postgres` / `metadata` 的 `started_ms` / `finished_ms` 是**该 dump 自己的**时间（在数据复制之后），
  晚于 `backup.started_ms` 是正常的；同批次看的是 `metadata_id`/`batch`，不是时间戳相等。
- 表的标识一律用**三段式** `catalog.database.table`：`platform.catalog.name=iceberg`、
  `platform.database=lake`，所以是 `iceberg.lake.gold_daily_revenue`（与 `sql/adhoc/*.sql` 一致）。
  只写 `lake.gold_daily_revenue` 会被解析成 `database.table` 的两段式，`restore-verify` 得靠猜 catalog 名。
  `catalog` 段同时给出 `type` / `name` / `database` / `uri`，恢复环境换 catalog 名时能直接比对。
- 每个表记录 `metadata_location` + `snapshot_id`。Hive catalog 从 HMS `TABLE_PARAMS` 读；
  Hadoop catalog 从 `metadata/version-hint.text` 与当前 metadata JSON 读。
- **`metadata` 段把「元数据点」和「数据批次」绑在一起**：冷备份里 `metadata.metadata_id` 默认等于
  `backup_id`（同批次），`batch` 指向它所服务的 warehouse 批次，`source` 取 `cold` / `hot`；
  热备点的 `latest-metadata.json` 只有 `metadata_id = <ts>`、没有 `batch`。
  恢复冷备份时 `restore-verify` 第一件事就是比 `metadata_id` / `batch` 与 `backup_id` 是否同批次；
  不同批次必须由恢复计划显式声明（见 §3.2.6 的组合规则），不能靠「都在同一个桶里」蒙混。
  `hms_schema_version` 用于恢复前对齐 HMS 镜像版本（§3.2.6 步骤 3 的自动升级陷阱）。
- **`metrics` 段是「口径期望」，不是装饰**：`restore-verify` 要验「gold 口径没变」，只比 `row_count`
  验不出来（行数对、金额错的坏恢复会漏过）。`name` / `sql_id` 取自 `SemanticCatalog` 现有五项
  （`gmv`、`orders`、`buyers`、`net_revenue`、`refund_rate`），`expected` 是备份时用同一口径算出的值，
  `tolerance` 默认 0（浮点比率用 1e-4）。`restore-verify` 按 `sql_id` 重算并与 `expected` 比对，
  超差即 `BlockingJobException`（退出码 4）。没有 `metrics` 段的 manifest 视为不完整，不允许用于恢复验收。
- 校验和：Postgres dump 用 sha256；对象文件用 size + ETag（注意分片上传的 ETag 不一定是 MD5），
  能算内容 sha256 的就算；行数用 Iceberg snapshot summary 的 `total-records`，没有 summary 时回退 `count(*)`。
- manifest 里记录仓库 commit 和组件版本。恢复到不兼容的运行时，比恢复失败更危险。

#### 3.2.3 备份频率、保留与产物（先定这张表，再谈流程）

§3.1.2 的每一行 RPO 都必须能在这里找到「谁、多久备一次、放哪、留多久、失败怎么发现」。
没有这张映射表，RPO 就只是纸面数字（比如状态库要求 15–60 min，但流程只有一天一次冷备份）。

| 恢复单元 | 备份方式 | 频率 | 保留 | 产物 | 支撑的 RPO |
|---|---|---|---|---|---|
| HMS 元数据库 | 热：`pg_dump -Fc`（MVCC 一致性快照，不停 HMS/不停写） | 15–60 min（或托管 PITR） | 30 天 + 12 周 + 12 月 | `metadata-<ts>/metastore.dump` | 15–60 min |
| 服务状态库 `lake_batch` / `lake_audit` | 热：同上；与 HMS 同实例时同一个 dump，分实例时单独 dump | 15–60 min（或 PITR） | 同上 | 同上 | 15–60 min |
| 湖表数据文件 + Iceberg metadata | 冷：对象同步（`aws s3 sync` / `mc mirror`，不带 `--delete`）+ 全量 manifest | 每日 1 次；开 CRR/版本控制时另有秒–分钟级副本 | 日备 30 天、周备 12 周、月备 12 个月 | `../../warehouse` 前缀 + `manifest.json` | 24h（靠 CRR 才 <24h） |
| `ops.*` 治理产物 | 随 warehouse 一起冷备 | 每日 | 同 warehouse | 同上 | 24h |
| 配置（非密） | Git tag + 校验和；变更即备份 | 每次变更 | 随 Git 历史 | `config/checksums.txt` | 变更即达 |
| 密钥 | **不进备份**，由 Vault/KMS 版本化 | 随密钥轮换 | 由密钥系统定 | 只存 key id / 路径 | 变更即达 |
| 日志（`../../logs/batch`、`logs/audit.log`） | 集中采集 + 每日归档 | 实时采集 + 每日归档 | 按合规 | 日志系统 / `logs/*.tar` | 分钟级（采集侧） |

四条由此推导出来的规则：

- **冷窗口只约束对象，不约束高频元数据点**。`pg_dump` 自己是一致性快照，HMS/状态库可以独立于冷窗口高频 dump——
  所以「15–60 min 的元数据 RPO」不需要停写，也不需要和每日冷备份同一个窗口。
  **但冷备份自身的元数据点不能这么算**：它仍必须在暂停窗口内取（§3.2.4 第 6 步），
  否则「warehouse + 元数据」就不是同一批次。
- **对象 RPO 就是冷备份间隔**（默认 24h）；要做到更短只能靠对象存储原生复制/版本控制，
  而不是「把冷备份跑得更勤」（全量同步的频率上限由带宽和 list 成本决定）。
- **备份频率 ≠ 保留期**：频率决定 RPO，保留期决定「能回到多久以前」。两者都要在配置里出现，
  不能只配 lifecycle 的过期天数。
- **冷备份仍然要带一份元数据点**，即使元数据 RPO 由高频元数据点撑着。冷备份的 `postgres/metastore.dump`
  是它自己的 `metadata_id`（`== backup_id`），不是「顺手多备的 HMS」——没有它，
  「warehouse + 元数据」就不成批次，冷备份只能当数据文件副本用，不能做全量验收。

#### 3.2.4 备份流程（冷备份默认）

冷备份是 demo 和大多数日更湖仓的默认方式：用短暂停写换跨表一致。生产规模更大、不能停写时，
再走「热备份（不停写的全量复制）+ 对象版本/复制 + 校验」，但要接受跨表不一定同一时点。
> 术语区分：本节的「热备份」指**不停写的全量复制**；§3.2.5 的「高频元数据点」只 dump Postgres，
> 不复制 warehouse，两者不是一回事，也不能互相替代。

1. **预检**：确认备份桶/账号可用、磁盘/带宽足够、目标目录不存在（不允许覆盖已有 backup_id）；
   检查没有正在跑的 `maintain` / `retention --execute`；获取备份锁（外部锁或 Postgres advisory lock）。
2. **暂停写入与维护**：调度器暂停日更 DAG；`lake.batch.enabled=false` 或停止服务提交；确认没有 RUNNING 作业。
   只暂停写入、不停止查询，减少对读用户的影响。
3. **暂停生效门（G1，必须显式通过才往下走）**：冷备份的跨表一致性完全建立在「暂停真的生效」上，
   所以这一步要可验证，不能只看「我已经停过了」：

   ```sql
   -- 状态库里不该再有未完成运行；有的话等它终态或先 abort，再重新取 manifest
   SELECT status, COUNT(*) FROM lake_batch.batch_runs
   WHERE status IN ('QUEUED', 'RUNNING') GROUP BY status;
   ```

   - 结果非空 → **abort 本次备份**，不要「边跑边备」：备份点在动，manifest 的行数和快照就对不上；
   - 对象侧再确认一次源前缀在暂停后没有新增对象（对比暂停时刻的 `list` 结果，或用 `--exclude` 排除
     已知的 `_tmp/` `staging/`），有新写入说明还有别的写入方（手工 Spark、别的服务实例、别的 DAG）；
   - 备份锁必须覆盖整个窗口：用 Postgres advisory lock 或 S3 上的 `backup.lock`（含 host/pid/开始时间），
     防止两个备份同时跑、互相覆盖 `latest.json`。
4. **采集清单与口径（只读，先落临时文件）**：列出所有需要备份的表，记录 `metadata_location`、当前 `snapshot_id`、
   行数、分区数、schema hash；用 `SemanticCatalog` 的口径算出 `metrics.expected`（见 §3.2.2）。
   此时 `metadata` 段还缺 dump 的 sha256/时间，所以**先写 `manifest.partial.json`**，
   等第 6 步 dump 完再补齐、第 9 步原子改名——不要在第 4 步就发布一个 `metadata` 段不完整的 manifest。
5. **先复制数据文件**：`aws s3 sync` / `mc mirror`，**不带 `--delete`**，保持原路径。
   Iceberg 数据文件不可变；复制顺序不影响正确性，但先数据后元数据更容易校验。
6. **再 dump Postgres（本批次元数据点）**：`pg_dump -Fc --no-owner --no-privileges`。HMS 和状态库同实例时整库 dump；
   分开时分别 dump，并记录两个 dump 的时间/LSN。HMS 的 `pg_dump` 本身是一致性快照，不需要停 HMS。
   dump 完成后补齐 manifest：在 `postgres` 段写 `dump` / `sha256` / `server_version` / 起止时刻；
   在 `metadata` 段写 `metadata_id = <backup_id>`、`source = cold`、`batch = <backup_id>`、
   `dump = postgres/metastore.dump`、同一个 `sha256`、`hms_schema_version` 与起止时刻。
   这一步是「冷备份自带同批次元数据点」的落地动作；漏了它，manifest 就不完整，
   `restore-verify` 会直接拒绝（没有 `metadata` 段的备份不允许用于验收）。
7. **复制配置与版本信息**：只复制非密配置、compose/Trino/HMS 配置、版本号；密钥写引用。
8. **轻量校验**：`pg_restore --list` 能读出对象；对象 inventory 文件数/字节数与源一致；
   manifest 每张表的 `metadata_location` 在备份里存在；复核 dump 的 sha256 与 `manifest.partial.json` 一致。
9. **原子发布 manifest**：补齐 `metadata` 段后把 `manifest.partial.json` 改名为 `manifest.json`，
   同时写 `latest.json`，上传到备份桶和外部 inventory；写 Prometheus 文本指标（最后成功时间、耗时、字节数）。
   `manifest.json` 一出现就意味着「同批次可恢复」，且 `metadata.metadata_id == backup_id`。
10. **恢复写入**：解除暂停；记录一次备份运行（外部记录即可，不要为了记账把备份做成湖内作业）。
11. **保留**：备份桶 lifecycle 只做「转低频/归档」，不早于保留期删除；需要防篡改时开对象锁/WORM。

> **备份顺序的原则**：数据文件先于元数据入口。恢复时只要 metadata JSON 指向的文件都在，表就能打开；
> 反过来，元数据在、文件缺，恢复会直接失败。冷备份窗口内顺序不敏感，但按这个顺序更容易排错。

#### 3.2.5 高频元数据点（Postgres 高频 dump）

元数据 RPO 要压到 15–60 min，靠的是独立于冷窗口的高频 dump，实现上比冷备份简单：

```bash
# 只 dump、不暂停、不碰 warehouse；可每 15/30/60 分钟跑一次（cron / systemd timer / 备份服务）
ts=$(date -u +%Y%m%dT%H%M%SZ)
pg_dump -Fc --no-owner --no-privileges \
  --file "metastore-${ts}.dump" "$LAKE_STATE_DSN"
sha256sum "metastore-${ts}.dump" > "SHA256SUMS.${ts}"
pg_restore --list "metastore-${ts}.dump" >/dev/null   # 可用性自检，失败即告警
# 发布到同桶的独立前缀，不覆盖冷备份目录、不覆盖 latest.json
aws s3 cp "metastore-${ts}.dump" "s3://${BACKUP_BUCKET}/${ENV}/metadata-${ts}/metastore.dump"
aws s3 cp "SHA256SUMS.${ts}"     "s3://${BACKUP_BUCKET}/${ENV}/metadata-${ts}/SHA256SUMS"
```

- 与冷备份的 manifest 分开发布：`metadata-<ts>/` 前缀只描述「最近的元数据点」，
  `latest-metadata.json` 记录 `metadata_id = <ts>`（与 `backup_id` 同格式的 UTC basic 时间戳，
  目录名是 `metadata-` + `metadata_id`）、`sha256`、`hms_schema_version`、起止时刻，
  **不含 `tables`/`metrics`/`batch`**；它支撑元数据 RPO，不支撑「整表可查」的验收。
- 热点的用途只有两个，别扩大：

  1. **元数据单点恢复**（warehouse 没丢、URI 没变，只是 catalog 挂了）：用热点 `pg_restore`，
     表能立刻打开；此时不存在「批次」问题，但也验不了 `metrics`——验收降级为「表可读 + 行数下限」；
  2. **跨批次组合**（warehouse 来自更早的冷备份）：**默认禁止**，必须先读 §3.2.6 的组合规则。

- 每次 dump 后至少做一次 `pg_restore --list` 的可用性检查；失败即告警，不要让它静默连挂三天。
- `pg_dump` 的版本必须 ≥ 服务端主版本；跨大版本恢复先在同版本 Postgres 上验证。
- 热点**不替代**冷备份：`pg_dump` 只备元数据，不备数据文件；warehouse 丢了只能靠冷备份。
  「有小时级元数据点」不等于「RPO 15 分钟」——对象侧丢了，恢复出来的表照样指向不存在的文件。

#### 3.2.6 恢复流程（空环境）

恢复的目标是「空环境 + 备份 → 可查询、可校验的服务」，不是「在原环境上覆盖」。优先恢复到新环境，
验证通过后再切流量；原环境保留现场，便于事故分析。

##### 恢复组合：默认同批次，跨批次必须显式声明

元数据点（HMS 表参数里的 `metadata_location`）和数据文件必须属于同一时点，否则表要么打不开、
要么行数/口径与期望值对不上。三种组合：

| 组合 | warehouse 来源 | 元数据来源 | 默认 | 验收强度 |
|---|---|---|---|---|
| **同批次**（默认） | 冷备份 `backup_id` | 同目录 `postgres/metastore.dump`（`metadata_id == backup_id`） | ✅ 唯一默认路径 | 全量：`snapshot_id` / 行数 / 分区数 / schema hash / `metrics` |
| 元数据单点 | 现存 warehouse（未丢失） | 热 `metadata-<ts>/`（`metadata_id = <ts>`，无 `batch`） | ✅ 允许（warehouse 没丢就没有批次问题） | 降级：表可读 + 行数抽检非空，不承诺口径 |
| 跨批次 | 冷备份 `backup_id` | 热 `metadata-<ts>/`（晚于该批次） | ❌ 需 `--allow-cross-batch --reason <ticket>` | 降级 + 必须证明每个 `metadata_location` 在副本里存在 |

硬约束（`restore-verify` 直接执行，不靠人记）：

1. **基线校验（与批次无关）**：`metadata.metadata_id` 必须存在；`metadata.dump` 路径必须可解析；
   `metadata.sha256` 与 `postgres.sha256` 必须存在且相等。任一项失败 → 退出码 4
   （manifest 不完整或损坏，不是「跨批次」）。
2. **批次校验（只对冷备份 manifest 生效，即含 `backup_id` 的那份）**：只有
   `metadata.metadata_id == metadata.batch == backup_id`，
   且 `metadata.dump` 指向本目录的 `postgres/metastore.dump`，才算**同批次**；
   其余情况（`batch` 缺失/不等、dump 指向别处、`metadata_id` 不等）一律视为**跨批次**。
   跨批次且恢复计划里没有 `allow_cross_batch=true` → 退出码 4，报错文案直接写「跨批次组合未授权」。
3. **选的是热点单点（`latest-metadata.json`）时**：它本来就没有 `backup_id` / `tables` / `metrics`，
   所以**不跑** `restore-verify` 的全量验收（没有期望值可比）。验收降级为
   `show` + `verify-sql` + 每表 `count(*)` 抽检非空，报告里标 `source: hot` / `metrics: skipped`。
   这类恢复**不能**用于「RTO/RPO 达标」的演练记录。
4. 允许跨批次时，`restore-verify` 逐表检查 `metadata_location` 指向的对象是否在恢复后的 warehouse 里；
   任何一个缺失 → 退出码 4（这正是「热点指向冷备份里没有的快照」的失败模式）。
5. 降级模式不许声称口径一致：报告里标 `cross_batch: true`（跨批次）或 `source: hot`（单点），
   演练记录与验收单都不能把它当成「RTO/RPO 达标」。

> 换句话说：**要验口径就必须同批次，要跨批次就必须放弃口径验收**。两条不能同时要，
> 因为 `metrics.expected` 是在某一时刻算的，换了时点就换了一组期望值。
> 想两者都要，就重跑一次冷备份，而不是拼装。

1. **选备份、验 manifest**：确认 `backup_id`、sha256、对象 inventory、版本兼容；记录恢复开始时间。
   默认只选**同批次**备份：`metadata.metadata_id == backup_id`、`metadata.batch == backup_id`、
   `metadata.dump` 指向本目录的 `postgres/metastore.dump`。不要选「最新但校验失败」的备份，
   宁可回退到上一个完整备份；也不要为了「新一点」拿热点去配旧 warehouse（见上面的组合规则）。
2. **准备同版本环境**：Postgres、HMS、对象存储、Trino、Spark、lake-service 版本与 manifest 一致；
   HMS 镜像按 `metadata.hms_schema_version` 对齐（步骤 3 的自动升级陷阱）。
   warehouse URI 默认保持同路径（见 §3.3.3 的「同 URI」约束）。
3. **恢复 Postgres**：先建库/角色，再 `pg_restore`。HMS 库和状态库都从**本批次**的
   `metadata.dump` / `postgres/*.dump` 恢复；跨批次必须已拿到 `allow_cross_batch` 授权。
   **不要跑 `schematool -initSchema`**；也**不要指望「确认版本后再升级」**——`../../infra/hive/entrypoint.sh`
   在 `IS_RESUME != true` 且 schema 已存在时是**无条件**执行 `-upgradeSchema`（探测到已建表就走升级，
   没有任何版本闸）。所以恢复旧备份时必须二选一：
   - 用与 manifest `versions` 同版本的 HMS 镜像（推荐，元数据 schema 与二进制配平）；
   - 或显式 `IS_RESUME=true` 启动，跳过 schematool，等升级方案评审后再改镜像。

   「旧备份 + 新版镜像」直接起容器 = 开机即升级，而且升级不可回退（HMS 的 schematool 没有 downgrade）。
   这一条要写进 runbook 的开机命令里，不能只写在设计稿。
4. **恢复 warehouse**：把数据文件与 metadata 复制回同路径；校验 manifest 里的 `metadata_location` 存在。
   如果只恢复当前快照，历史时间旅行会丢；这是可接受的 DR 取舍，但要和业务说清楚。
5. **重置临时状态（关键）**：恢复出来的 `QUEUED/RUNNING` 不能直接让服务接着跑，否则会在半恢复的湖上执行。
   这里要按**代码的 recoverable 语义**处理，而不是一律「作废」：

   - `recoverable='Y'` = 「这个终态不是作业真终态，等对账用 `ops.batch_runs` 覆盖」
     （`JdbcRunStateStore.FINISH_RECOVERABLE_RUN` / `MARK_LOST` 都是这么标的）；
   - `recoverable = NULL` = 「这就是真终态，别改」（代码里取消排队走 `FINISH_RUN`，不写 recoverable；
     `ADOPT_TERMINAL` 采纳湖表终态后也会清成 NULL；历史数据里可能见到 `'N'`）；
   - 对账只捞 `recoverable='Y' AND updated_ms >= now - recoverableWindowMinutes`（默认 360 分钟）。

   灾难前 `RUNNING` 的作业可能**其实已经写成功**（只是服务侧没收到终态）。所以：

   - `RUNNING` → 标 `ABORTED` + `recoverable='Y'`，并**把 `updated_ms` 刷成 now**，
     否则它会掉出 360 分钟的对账窗口，湖表的 SUCCEEDED 永远采纳不回来；
   - `QUEUED` → 标 `ABORTED` + `recoverable = NULL`（与代码的「取消排队」路径一致：
     `JdbcRunStateStore.finish()` 对 `QUEUED` 走 `FINISH_RUN`，不写 recoverable；作业从未执行，
     也不需要等湖表覆盖）；
   - **`idempotency` 表保持不动**（原因见下）。

   ```sql
   -- 1) 灾难前在跑的：作废 + 留 recoverable 标记，等对账从 ops.batch_runs 采纳真相
   UPDATE lake_batch.batch_runs
   SET status = 'ABORTED',
       exit_code = NULL,
       finished_ms = ?,
       duration_ms = ? - started_ms,
       updated_ms = ?,                 -- 必须是 now：对账只看 recoverable 窗口内的行
       heartbeat_ms = ?,
       handle = NULL,                  -- 旧集群的执行句柄已失效，别让 watcher 去轮询它
       failure_class = 'MANUAL',
       message = 'restore: 未完成运行作废，待对账采纳湖表终态',
       recoverable = 'Y'
   WHERE status = 'RUNNING';

   -- 2) 排队的：从未执行，按「取消排队」处理，不留对账标记
   UPDATE lake_batch.batch_runs
   SET status = 'ABORTED',
       exit_code = NULL,
       finished_ms = ?,
       duration_ms = 0,
       updated_ms = ?,
       heartbeat_ms = ?,
       handle = NULL,
       failure_class = 'MANUAL',
       message = 'restore: 排队中取消（从未执行）',
       recoverable = NULL
   WHERE status = 'QUEUED';

   -- 3) 锁/租约/计数/窗口都是临时态，恢复后必须清零；否则名额泄漏、管道被幽灵租约占住
   TRUNCATE lake_batch.server_locks;
   TRUNCATE lake_batch.query_leases;
   TRUNCATE lake_batch.query_windows;    -- 60 秒滑动窗口（一秒一桶），当前限流口径就落在这张表
   TRUNCATE lake_batch.query_counters;   -- QueryQuotaService 按需 INSERT，清空不会少分片
   TRUNCATE lake_batch.query_events;     -- 早期「每请求一行」的窗口实现，已不写入也不参与计算；
                                         -- 清它不是为了修窗口口径，而是遵守「临时态一律清零」，
                                         -- 免得恢复后留一张没人维护的表被当成有效状态源
   UPDATE lake_batch.batch_counters SET used = 0;
   UPDATE lake_batch.batch_pipeline_locks
   SET owner_run_id = NULL, acquired_ms = NULL, updated_ms = ?;
   ```

   **幂等键不用动，也别删**：`BatchJobService.findExistingRun()` 先按 key 查，
   查不到且语义不可重复时再按 `(job, logical_date, run_kind)` 查最新一条。我们只是把行标 `ABORTED`、
   没有删行，所以重提照样命中同一条并走 `isRetryableTerminal()` → 原地 requeue（同一个 `run_id`），
   不会多出第二条逻辑运行。删键反而丢掉两样东西：

   - 调用方自定义的 `Idempotency-Key` 映射（外部系统按 key 查「我那次提交」会查不到）；
   - 与 `ops.batch_runs` 归档对账时的一条线索。

   所以 `EPHEMERAL` 集合里**不含** `idempotency`。

   真正的重复执行风险不来自幂等键，而来自**顺序**：如果灾难前那次 `RUNNING` 其实已经写成功，
   而我们标成 `ABORTED` 后抢在对账之前放开提交，重提会 requeue 并**再写一遍**。
   所以本步骤的正确顺序是：
   **标 recoverable → 启动服务（`lake.batch.enabled=false`）→ 跑一轮对账 → 再允许提交**。
   对账跑完后，验收口径是：

   ```sql
   -- 应当只剩「湖表里确实没有终态」的那些（真正中断的作业）；
   -- 如果明明有湖表终态却还挂着 recoverable='Y'，说明对账没跑到 / 窗口设小了
   SELECT COUNT(*) FROM lake_batch.batch_runs WHERE recoverable='Y';
   ```

   注意两个上限：对账只捞 `updated_ms` 在 `lake.batch.state.recoverable-window-minutes`（默认 360）内的行
   ——所以第 1 条 UPDATE 必须把 `updated_ms` 刷成 now；每轮最多处理
   `lake.batch.state.recoverable-batch`（默认 50）条，恢复量很大时要临时调大或等几轮，别把「还没轮到」当成「对不上」。
   没有湖表终态的行会一直挂着 `recoverable='Y'`（滑出 360 分钟窗口后不再被捞）；一旦采纳，
   `ADOPT_TERMINAL` 会把 `recoverable` 清成 `NULL`。所以「还挂着 Y」只有两种解释：
   湖表确实没有终态，或还没轮到（受 `recoverable-batch` 限制）。这是预期行为：
   它表示「这条服务侧 ABORTED 可能不是真相」，重提时按 `ABORTED` 原地 requeue。

   具体表名以 `StateDbTables` 为准；SQL 要放 `sql/state/` 或恢复脚本的独立模板里，
   不要散落在 shell 字符串里。`batch_log_lines` 可保留（排障有用），按保留期清理即可。

   **清单要能自动对账**：`StateDbTables` 只是一个常量类，它**分不出**哪些是临时态表
   （`query_text` 要保留、`batch_log_lines` 要保留、`batch_runs` 只 UPDATE）。
   所以要先给「临时态」一个可判定的定义，测试才有意义：

   ```java
   // StateDbTables 里显式维护一个集合，语义是「恢复后必须归零」
   public static final Set<String> EPHEMERAL = Set.of(
           SERVER_LOCKS, QUERY_LEASES, QUERY_WINDOWS, QUERY_COUNTERS, QUERY_EVENTS,
           BATCH_COUNTERS, PIPELINE_LOCKS);
   ```

   `RestoreResetSqlTest` 再从 `EPHEMERAL` 生成期望（双向：模板清空的表 == `EPHEMERAL`），
   并断言 `EPHEMERAL` 不含 `BATCH_RUNS` / `BATCH_LOG_LINES` / `IDEMPOTENCY` / `QUERY_TEXT`。
   这样新增一张临时态表时，漏加进 `EPHEMERAL` 或漏改模板都会红；
   只断言「子集」不够（少清一张表也能过），必须双向相等。
6. **以「只读服务」启动**：`lake.batch.enabled=false`，先确认 `/actuator/health`（状态库 + Trino）正常；
   通过 `/api/batch/runs` 查运行记录、通过 `/api/audit/sql/{eventId}` 查原文保险箱（如果开启了审计且密钥可用）。
   `../../bin/restore.sh` 到这一步为止就结束——它不跑 Spark 作业（见 §4.3 的依赖约束）。
   这一步之所以能同时「禁止提交」和「允许对账」：`lake.batch.enabled=false` 只关掉
   `BatchJobService.submit()`（提交返回 403），心跳/对账定时器在 `@PostConstruct` 里注册，
   与这个开关无关——所以恢复服务起来后，步骤 5 标的 `recoverable='Y'` 里，**湖表有终态的那些**会被自动对账采纳。
   如果希望连对账也不跑（先人工看现场），把 `lake.batch.state.reconcile-seconds` 调大或暂时停掉 Trino 查询，
   但别把「禁止提交」误当成「对账也停了」。
7. **只读校验**：确认步骤 6 的对账至少跑过一轮（有湖表终态的行已从 `recoverable='Y'` 清掉）。
   - **同批次恢复**（默认）：跑 `restore-verify`（新增，见 §4.2）、`show`、`verify-sql`；
     对比 manifest 的 snapshot ID、行数、分区数、schema hash，以及 `metrics` 段的口径
     （`gmv` / `net_revenue` / `refund_rate`）。这是唯一算「全量验收」的路径。
   - **热点单点恢复**：没有 `tables` / `metrics` 段，**不跑** `restore-verify`；
     用 `show` + `verify-sql` + 每表 `count(*)` 抽检，报告标 `source: hot`，不算全量验收。
   - **跨批次恢复**：跑 `restore-verify`，但报告标 `cross_batch: true`、`metrics: skipped`，
     只验「每个 `metadata_location` 在副本里存在」。

   恢复后可跑的作业是**显式白名单**，判定依据是 `RunSemantics`，不靠「禁止清单」反推：

   | 作业 | `RunSemantics` | 恢复后 | 理由 |
   |---|---|---|---|
   | `restore-verify` | `READ_ONLY`（新增） | ✅ 第一步就跑 | 只读，对比 manifest 与口径；不一致用退出码 4 阻断 |
   | `show` / `verify-sql` | `READ_ONLY` | ✅ | 只读巡检 |
   | `readiness` / `readiness-scan` | `AUDIT_WRITE` | ✅ | 只写 `ops.data_readiness`，不碰业务表 |
   | `quality` | `AUDIT_WRITE` | ✅ | 只写 `ops.dq_results` |
   | `ingest` / `transform` / `evolve` / `all` | `WRITE_BUSINESS` | ⚠️ 校验通过并切流量后 | 会写业务表 |
   | `init` | `DDL_IDEMPOTENT` | ❌ | 会把缺表建成空表，掩盖恢复不完整 |
   | `maintain`（`--compact` / `--cleanup`） | `WRITE_BUSINESS` | ❌ | 会改写文件与快照；恢复环境没有「维护」这件事 |
   | `retention`（含 `--execute`） | `WRITE_BUSINESS` | ❌ | 会删数据；恢复窗口里只该做「验证」，不该做「清理」 |

   **放行集合只有 `READ_ONLY` + `AUDIT_WRITE`**；`DDL_IDEMPOTENT` 与 `WRITE_BUSINESS` 默认拒绝，
   业务写仅在校验通过并切流量后由调度器恢复。注意恢复环境里备份门可能是**满足**的
   （恢复点就是刚校验过的那个备份），所以 `retention` 的拒绝理由不是「备份门不满足」，
   而是「会删数据，且不属于恢复窗口该做的事」。
8. **对账与重跑信号**：用 `ops.batch_runs` 归档对账状态库；重跑 `readiness` / `readiness-scan`，
   重跑 `quality`；旧的 `ops.data_readiness` / `ops.dq_results` 可能代表灾难前的状态，不能直接放行下游。
9. **切流量**：把 DNS/LB 指到恢复环境；恢复调度器；观察一个调度周期；记录 RTO/RPO 实测值。
10. **留证**：保存 manifest、恢复日志、校验报告、异常清单；原环境在确认无取证价值后再清理。

> **恢复时禁止的顺序**：先 `init` 再校验、先 `maintain` 再校验、先让服务带 `QUEUED/RUNNING` 启动、
> 先放开提交再跑对账、先恢复状态库再恢复 HMS、先切流量再校验。
> 以上任意一条都会把「可恢复」变成「看起来恢复了」。
>
> 尤其注意第 5 步：把 `RUNNING` 一律标成非可对账终态（`recoverable` 置 `NULL` / `'N'`）等于**放弃对账**——
> 湖表里明明有 SUCCEEDED，状态库却坚持「这是一个真的 ABORTED」，之后无论对账跑多少轮都不会改。
> 判据是代码约定：`recoverable='Y'` 表示「服务侧终态不是真相，等湖表覆盖」，不是「可重试」。

#### 3.2.7 一致性与边界

- **冷备份 vs 热备份（不停写全量复制）**：冷备份跨表一致，RTO 简单；热备份不停写，但每张表是不同快照，不保证 bronze/silver/gold
  同一批次。对账/财务场景默认冷备份；热备份必须在校验里显式说明「跨表非同一时点」。
  这里的「热备份」不是 §3.2.5 的高频元数据点——后者只备 Postgres，不解决 warehouse 的数据时点。
- **Postgres 逻辑备份 vs PITR**：`pg_dump` 可移植、可校验，但 RPO 等于备份频率；生产优先用托管 PITR / WAL 归档
  把 RPO 压到分钟级，`pg_dump` 作为可移植副本和恢复演练材料。两者都要，不是二选一。
- **HMS 和状态库同实例**：一个 dump 覆盖两个逻辑单元，恢复点天然一致；但 HMS 故障会连带状态库。
  生产建议拆分；如果共用，至少保证 dump 包含两个 schema，并在 manifest 里标清楚。
- **HMS 启动的自动升级**：`../../infra/hive/entrypoint.sh` 在 `IS_RESUME != true` 且 schema 已存在时
  **无条件**执行 `-upgradeSchema`（探测到已建表就升级，没有版本闸）。所以「恢复到旧备份」必须配
  **同版本 HMS 镜像**，或显式 `IS_RESUME=true` 跳过 schematool；旧备份 + 新镜像 = 开机即升级，
  而 schematool 没有 downgrade，升级后回不到旧运行时。
- **审计事件的边界**：`lake_audit.events` 与 `lake_audit.query_text` 都在状态库同一个 Postgres 里，
  随状态库 dump 一起恢复；恢复后 `GET /api/audit` 从库里读，不再依赖重启即清空的内存缓冲。本机
  `../../logs/audit.log` 与每实例 200 条 `AuditBuffer` 只是兜底 / 降级读，**恢复完成、开放流量前**
  先跑 `bin/audit-verify.sh` 校验哈希链（保留期清理过的前缀靠 `audit.purged` 对齐），并确认审计密钥
  还在（否则原文保险箱解不开）。审计事件 RPO 随状态库备份周期；外部锚点 / WORM 仍归 G04.7 后半。
- **`--no-record` 的作业**：没有 `ops.batch_runs` 归档，状态库丢了就无法对账。关键作业不要用 `--no-record`。
- **备份自身**：备份桶不是「另一个目录」，要独立账号/区域/凭据、最小权限、对象锁；备份账号不能删备份，
  生产账号不能写备份桶。否则一次误删/勒索会把源和备份一起带走。

### 3.3 G03.3 数据保留与跨区复制

#### 3.3.1 三种保留

| 保留类型 | 目的 | 载体 | 谁控制 | 与 RPO 的关系 |
|---|---|---|---|---|
| 快照保留 | 时间旅行、误操作回滚 | Iceberg metadata + 数据文件 | `MaintainJob` / `expire_snapshots` | 决定「能回到多久以前」，不决定 RPO |
| 备份保留 | 灾难恢复、合规留存 | 独立备份桶 + Postgres dump | 备份策略 / lifecycle / 对象锁 | 决定「灾难时能回到哪个备份点」 |
| 业务保留 | 合规删除、成本治理 | 业务表 / `retention` 作业 | `GovernanceCatalog` / 业务 owner | 不提供恢复；删了就是删了 |

#### 3.3.2 快照保留策略

现状是教学值，不能直接上生产：

- `MaintainJob` 的 `EXPIRE_SNAPSHOTS` 用 `older_than = now`、`retain_last = 5`（`--retain-last` 可覆盖）；
- `REMOVE_ORPHAN_FILES` 默认 `orphan-retention-hours=168`（7 天）；
- `../../infra/storage/lifecycle.json` 对 `warehouse/` 的非当前版本保留 30 天，`staging/` 7 天。

生产改成「时间窗口 + 最少个数」双约束，并由配置驱动：

```properties
# 快照至少保留多少天（时间窗口）；0 或负数直接失败，不能把 cutoff 推到未来
platform.maintain.snapshot-retention-days=7
# 至少保留多少个快照（下限，不是主控制）
platform.maintain.retain-last=10
# 孤儿文件保留小时数；必须 > 快照保留窗口，见下面的余量规则
platform.maintain.orphan-retention-hours=240
```

实现约束：

- `MaintainJob` 把 `older_than` 从「现在」改成「现在 - `snapshot-retention-days`」，`retain_last` 取配置；
  两者同时传，避免「只看个数」或「只看时间」。
- `retain_last` 低于 2、`snapshot-retention-days <= 0`、`orphan-retention-hours < 24` 直接失败，
  不做「悄悄用默认值」的兜底。
- **余量必须为正**：`orphan-retention-hours >= snapshot-retention-days * 24 + 24`
  （7 天窗口 → 至少 192h，示例取 240h = 10 天）。等值也不行：先 `expire_snapshots` 再
  `remove_orphan_files`，两者同一时刻判过期，刚好等于窗口的文件会在「刚被快照释放」的同一秒被删，
  留不出「备份还没跑完/时间旅行查询还在读」的缓冲。配置校验要直接对此不等式 fail fast，
  而不是只在文档里写一句建议。
- `remove_orphan_files` 必须在 `expire_snapshots` 之后执行（`MaintainJob` 已是这个顺序）；
  顺序反了会先看到「还被快照引用」的文件，清理变成 no-op，白跑一趟还误以为已经清干净。
- `../../infra/storage/lifecycle.json` 只允许对 `warehouse/` 做「非当前版本转低频/归档」，
  **不要配按天删除当前对象的 `Expiration`**；`bin/storage-lifecycle.sh` 要拒绝这种配置。
- 备份期间暂停 `expire_snapshots` / `remove_orphan_files`；备份完成且校验通过后，才允许清理。
  **先备份，后清理**，顺序不能反。

#### 3.3.3 跨区复制

原则：**数据文件不可变，复制只增不删；元数据单独复制；恢复默认保持同 URI**。

| 方式 | RPO | 优点 | 风险 / 约束 |
|---|---|---|---|
| 对象存储原生跨区复制（CRR） | 秒–分钟级 | 自动、低延迟 | 删除标记也可能被复制；必须开版本控制/对象锁，或关闭删除复制 |
| 定时同步（`aws s3 sync` / `mc mirror`） | 同步间隔 | 简单、可控、可校验 | 不带 `--delete`；要有 inventory 校验；同步任务本身要外部化 |
| 备份专用桶（推荐） | 备份间隔 | 独立故障域、可对象锁、可长期保留 | 成本更高；恢复时路径/权限要预演 |
| 物理介质/离线副本 | 天级 | 防勒索/防账号失窃 | 操作成本高；演练少容易失效 |

落地建议：

- 至少两份：生产 warehouse + 独立备份桶（不同账号/区域）。有条件再加对象存储原生复制。
- 备份桶开版本控制 + 对象锁（如果提供商支持）；lifecycle 只转低频/归档，不在保留期内删除。
- 复制任务不能带 `--delete`；不要用 `mc mirror --remove` 把源端删除同步到备份。
- **恢复默认保持同 URI**：Hive catalog 的 `metadata_location`、Iceberg metadata 里的 `location`、
  manifest 里的文件路径都是绝对路径。换 bucket 名不是改一个配置项，必须重写元数据。
  跨区恢复优先用「同名桶 / S3 access point / DNS 别名」保持 URI 不变；确实要换名，
  单独做 location rewrite 工具并评审，不能手工改 JSON。
- 区域级故障时，恢复顺序是：对象存储可用 → Postgres/HMS 恢复 → Trino/Spark 恢复 → lake-service 恢复。
  对象存储没就绪就启动 HMS，只会得到一堆「表存在但读不到」的假象。

#### 3.3.4 表级恢复

不是所有事故都要整栈恢复。表级恢复更快，但要先判断「快照还在不在」：

| 情况 | 优先路径 | 备选 |
|---|---|---|
| 误 `DELETE` 一批行 / 分区 | 时间旅行到删除前快照，回滚/重放；CoW 下旧文件通常还在 | 从备份恢复该表，`register_table` |
| `DROP TABLE` | 从备份找 `metadata_location` + 数据文件，`register_table` 重新注册 | 恢复整个 HMS + warehouse（更慢） |
| 误清快照，但数据文件还在 | 从备份找旧 metadata JSON，`register_table` / 回滚到旧快照 | 没有旧 metadata 时，孤儿文件不能可靠重建表 |
| metadata JSON 损坏 | 从备份恢复 metadata 与 manifest | 恢复整表 |
| 对象前缀部分丢失 | 从备份补齐缺失文件，再用 manifest 校验 | 整表恢复 |

`register_table` 是 Iceberg 的「把已有 metadata 重新挂回 catalog」入口；它要求 metadata JSON 和数据文件都在，
并且路径可读。恢复后必须跑 `restore-verify`，不能只看 `SHOW TABLES` 有名字。

#### 3.3.5 与业务保留 / 删除权的关系

- `retention` 作业按 `GovernanceCatalog` 的保留期删业务数据；备份里可能仍有这些数据，直到备份保留期结束。
  这是合规上的「备份例外窗口」，需要法务确认，不能承诺「删除权请求立即从所有备份清除」。
- 含 PII 的备份必须加密、限制访问、记录调阅审计；备份保留期不应超过合规允许的上限。
- `legal_hold` 只保护 `lake_audit.query_text` 的原文，不自动保护湖表备份；如果某张表进入法律保全，
  备份策略要单独标记，不能按普通 lifecycle 删除。

#### 3.3.6 验收

- 在隔离环境删掉一张表 / 一个分区，按 §3.3.4 恢复；行数、分区数、gold 口径与 manifest 一致。
- 跑一次 `maintain` 清掉旧快照，确认「快照没了但备份还能恢复」；如果恢复不了，说明备份只备了 metadata
  没备数据，或保留窗口配置错了。
- 模拟主区不可用，在备区用同 URI 别名恢复；服务可查询，校验通过；记录实际 RTO。
- 用 `bin/storage-lifecycle.sh --dry-run` 检查配置：`../../warehouse` 下没有按天删除当前对象的规则。

### 3.4 G03.4 关键组件 HA

#### 3.4.1 目标分级

HA 不要求 demo 一上来就做多活。先把「单点故障后多久恢复」写清楚，再决定是「快速重建」还是「自动切换」。

| 组件 | 单点故障影响 | demo 基线（快速重建） | 生产目标 | 验收 |
|---|---|---|---|---|
| lake-service | 查询/提交接口不可用 | 重启进程；多实例 + LB | 2+ 实例，无状态，滚动发布 | 停一个实例，另一个继续服务；无重复作业 |
| Postgres（HMS/状态库） | 元数据/运行态不可用 | compose 重启 + 备份恢复 | 托管 HA / Patroni，自动 failover + PITR | 主库故障后连接恢复；RPO/RTO 达标 |
| HMS | 表元数据不可读 | 重启容器；HMS 无本地状态 | 2+ HMS 实例 + LB/VIP，共享 Postgres | 停一个 HMS，Trino/Spark 仍可读 |
| Trino coordinator | 查询不可用 | 重启；服务健康检查报 DOWN | Trino Gateway / 多集群，或快速重建 | 停 coordinator，查询 503 后恢复；无数据损坏 |
| 对象存储 | 读写失败 | 依赖提供商；本地 MinIO 重启 | 多副本/跨区复制 + 版本控制 | 单节点/单区故障不丢数据 |
| 调度器 | 作业不触发 | 重启 Airflow / cron | 调度器 HA + 独立备份 | 停一个 scheduler，DAG 继续 |
| 备份服务 | 备份停止 | 独立主机/CI，不依赖湖 | 独立账号 + 多路径 | 湖不可用时备份仍能跑 |

#### 3.4.2 lake-service 多实例

现有设计已经具备多实例基础，不需要重写：

- `JobDispatcher` 用 `FOR UPDATE SKIP LOCKED` 认领，`batch_counters` 条件加一，`batch_pipeline_locks`
  按管道互斥；并发提交在 `DbLocks.SUBMIT` 内完成，不会越过队列上限或撞 `run_seq`。
- 运行态在 Postgres，不在内存；`RunningRunRegistry` 只是本实例的活跃集合，失联由对账收敛。
- 日志尾部写 `lake_batch.batch_log_lines`（`JdbcLogStore`），任意实例都能 tail；本地 `logs/batch/*.log`
  只是兜底。多实例下 SSE/日志不依赖 sticky session。
- `server.shutdown=graceful` + `spring.lifecycle.timeout-per-shutdown-phase=20s` 已配置；LB 要支持
  SSE 长连接，读超时大于查询超时/心跳。

要补的：

- `StateDbHealthIndicator`：把状态库连通性挂到 `/actuator/health`，和 `TrinoHealthIndicator` 并列。
  现在只有 Trino 组件，状态库挂了健康检查仍可能显示 UP。
- readiness / liveness 分组：`/actuator/health/readiness` 不应把「Trino 暂时不可用」判成进程要重启；
  liveness 只看进程与状态库。具体分组按部署平台定。
- 多实例冒烟：两个实例同时提交同一 `(job, logical_date)`，断言只产生一条运行记录；kill 一个实例，
  另一个在一个对账周期内收敛 RUNNING。现有 `BatchJobServiceTest` 已覆盖单实例逻辑，需要补双实例集成测试。

#### 3.4.3 Postgres

- 生产优先托管 HA（RDS Multi-AZ / Cloud SQL / Patroni + etcd），开自动备份 + PITR；应用连 primary，
  failover 后由连接池重连。`lake-service` 的 Hikari `connectionTimeoutMs` 要小于请求超时，DB 不可用时快速 503，
  不要拖住事件循环。
- HMS 和状态库分实例/分库，限制爆炸半径；如果共用，至少保证备份/恢复按同一故障域处理。
- 恢复演练要覆盖「主库切备库」和「从 PITR 恢复到新实例」两种，不只测重启。
- 状态库短时间不可用时，服务应 fail closed（查询 503、提交 503），不能返回空结果冒充正常。

#### 3.4.4 HMS

- HMS 是无本地持久状态的服务，多实例共享 Postgres；Trino/Spark 通过 LB/VIP 连 `thrift://`。
- HMS 挂掉时，已有 Trino 查询可能失败，新查询无法规划；`TrinoHealthIndicator` 只做 `SELECT 1`，
  不一定能发现 catalog 不可用。生产健康检查要加一个 catalog 查询（例如查 `information_schema.tables`），
  或者由外部探针直接探 HMS 端口。
- 恢复顺序：Postgres → HMS → Trino/Spark。`../../infra/hive/entrypoint.sh` 在 `IS_RESUME != true` 时
  **无条件** `-upgradeSchema`（没有版本闸），所以恢复旧库必须用同版本 HMS 镜像或显式 `IS_RESUME=true`；
  旧库 + 新镜像 = 开机即升级且不可回退。
- demo 单容器只保证「重启后恢复」，不承诺自动切换；写清楚这是基线，不要把它宣传成 HA。

#### 3.4.5 Trino coordinator

- Trino 没有原生 active-active coordinator。生产用 Trino Gateway 或多集群路由，或者接受「coordinator 故障 →
  重启/切备 → 查询短暂 503」。worker 可以多实例，coordinator 是单点。
- `TrinoHealthIndicator` 已经把 Trino 连通性挂到 `/actuator/health`，Trino 挂时服务报 DOWN 但仍能启动；
  LB 应把查询流量摘掉，避免把 503 放大。
- 查询失败不写数据，Iceberg 提交是原子的；不需要为 Trino 故障做数据恢复，只需要恢复查询能力。

#### 3.4.6 对象存储

- 对象存储的 HA 主要靠提供商的多副本/跨区复制；应用层不做「双写」。本地 MinIO 只用于 demo。
- 开版本控制后，误删/覆盖可以从非当前版本恢复；但版本过期策略不能短于 RPO。
- `remove_orphan_files` 是引用感知的清理，不要用 bucket lifecycle 的「按天删当前对象」替代它。
- 对象存储故障时，Spark 写入失败、Iceberg 提交失败，作业应返回 RETRYABLE（退出码 3），由调度器有上限重试；
  不要吞掉异常写空数据。

#### 3.4.7 HA 验收矩阵

| 演练 | 操作 | 期望 |
|---|---|---|
| lake-service 实例故障 | 停一个实例 / kill 进程 | 另一个实例继续服务；RUNNING 作业在一个对账周期内收敛；无重复执行 |
| Postgres 主库故障 | 托管 failover / Patroni switchover | 服务在 RTO 内恢复；无半写事务；运行态一致 |
| HMS 故障 | 停一个 HMS 实例 | Trino/Spark 通过 LB 继续读；没有表元数据丢失 |
| Trino coordinator 故障 | 停 coordinator | 查询返回 503/健康 DOWN；恢复后查询正常；无数据损坏 |
| 对象存储抖动 | 模拟 5xx / 超时 | 作业返回 RETRYABLE；不产生空数据；恢复后重试成功 |
| 调度器故障 | 停 scheduler | 已提交作业继续；恢复后 DAG 继续；不重复提交 |

> HA 验收通过不等于 G03 通过：HA 之后仍要做备份恢复演练，因为 HA 不防逻辑损坏和误删。

### 3.5 G03.5 恢复演练制度化

#### 3.5.1 频率与范围

| 演练 | 频率 | 范围 | 目的 |
|---|---|---|---|
| 元数据恢复 | 每月 / 每次大版本升级前 | HMS + 状态库 + 空服务 | 验证「表能打开、运行记录能查」 |
| 全量 DR | 每季度 | 元数据 + 数据 + 状态库 + 服务 | 验证 RTO/RPO、跨区切换、校验流程 |
| 表级恢复 | 每季度或事故后 | 单表 / 单分区 | 验证时间旅行与 `register_table` |
| HA 故障切换 | 每季度 | lake-service / Postgres / HMS / Trino | 验证单点故障恢复 |
| 坏版本回滚 | 每次重大发布前 | 代码 + 数据快照 | 验证「最后一个正确快照」可定位 |

#### 3.5.2 隔离环境

- 独立账号/项目/namespace；独立 Postgres、HMS、Trino；对象存储用备份桶只读挂载或独立恢复桶。
- 不把生产写凭据带进演练环境；备份读取用只读账号；恢复环境不能回写生产。
- 尽量保持同版本、同 URI 别名；如果演练环境换 bucket，先验证 location rewrite 工具，不要临时手改。
- 演练结束销毁环境前，先保存 manifest、日志、校验报告；确认无取证价值再删。

#### 3.5.3 步骤

1. 选备份、校验 manifest/checksum；确认是同批次（`metadata.metadata_id == backup_id`）；
   记录开始时间、操作人、备份 ID、`metadata_id`。演练默认只练同批次路径，跨批次另立专项。
2. 起隔离栈（`../../bin/stack.sh` 的独立 compose project，或单独的演练 compose）。
3. 按 §3.2.6 恢复 Postgres、warehouse、状态库；重置临时状态；以 `lake.batch.enabled=false` 启动。
4. 跑 `restore-verify`，对比 manifest；跑 `show` / `verify-sql`；需要时跑 `quality`（写隔离环境的 `ops`）。
   演练默认是同批次恢复，所以 `restore-verify` 必须给出全量验收（含 `metrics`）；
   如果演练的是「热点单点」或「跨批次」，报告会标 `source: hot` / `cross_batch: true`，
   这类演练只能验「表能打开」，不能计入 RTO/RPO 达标。
   演练环境里允许跑的作业就是 §3.2.6 白名单那几行：`READ_ONLY` / `AUDIT_WRITE` 可以
   （`readiness` / `readiness-scan` / `quality` 只写 `ops.*`，不碰业务表），`DDL_IDEMPOTENT` /
   `WRITE_BUSINESS` 不跑（`init` / `maintain --cleanup` / `retention --execute` 一律不跑）。
   演练的目的就是验证「只靠备份能不能查」，顺手跑一次写入或清理，会把被测对象改掉，也让 RTO 失去意义。
5. 记录「服务可用时间」和「校验通过时间」；RTO 取后者。RPO 取「备份点」到「事故发生点」的差距。
6. 销毁环境；写演练记录；失败项开 issue，修复后重跑；下一次演练日期写进记录。

#### 3.5.4 记录模板

建议 `docs/drills/YYYY-MM-DD.md`（或公司工单系统）至少包含：

```text
drill_id:
date:
operator:
backup_id:
metadata_id:
batch_mode: same-batch | hot-only | cross-batch
scope: metadata | full | table | ha
environment:
started_at / finished_at:
rto_target / rto_measured:
rpo_target / rpo_measured:
checks:
  - manifest_sha256: pass/fail
  - table_count: pass/fail
  - snapshot_id: pass/fail
  - row_count: pass/fail
  - gold_metric: pass/fail
  - state_db_query: pass/fail
  - audit_text_access: pass/fail/skipped
issues:
follow_ups:
sign_off:
```

> 如果想把记录做成可查询的，可以后续加 `ops.restore_drills`；本期不先加，因为恢复失败时湖可能不可写，
> 外部记录才是权威。等 G03 稳定后再评估。

#### 3.5.5 自动化与 CI

- `bin/restore-drill.sh --backup <id> --target <env> --verify`：串起恢复 + 校验，失败非零退出。
- `restore-verify` 作业：只读，读 manifest，对比 live 表；不一致用 `BlockingJobException`（退出码 4），
  避免调度器重试一个「数据不对」的恢复。
- CI 只跑**元数据级**演练（小夹具 + 空库 + 状态库），不拉全量数据；全量 DR 在独立环境按季度跑。
- 监控：`lake_backup_last_success_timestamp_seconds`、`lake_restore_drill_last_success_timestamp_seconds`；
  告警「最后一次成功备份超过 RPO」「超过 100 天没演练」。备份脚本写 Prometheus 文本文件或 Pushgateway，
  不依赖 lake-service 的 `/actuator/prometheus`。

#### 3.5.6 验收

- 有带日期、备份 ID、耗时、校验结果、签字人的记录；
- 实测 RTO/RPO 与 §3.1.2 的目标对比，超了有整改项；
- 失败项有 issue、有复测；不能「演练失败但记录写通过」；
- 下一次演练日期已排期；超过周期未演练触发告警。

### 3.6 G03.6 误删防护

#### 3.6.1 威胁模型

| 操作 | 风险 | 现有行为 | 要补的 |
|---|---|---|---|
| `expire_snapshots` | 清掉时间旅行窗口，误删后无法回滚 | `maintain` 默认执行，`retain-last=5` | 时间窗口配置 + 备份新鲜度门 + 角色限制 |
| `remove_orphan_files` | 删掉未被当前快照引用的文件，可能误删待恢复数据 | `maintain` 默认执行，7 天阈值 | 备份窗口内暂停 + 阈值校验 + 审计 |
| `DROP TABLE` / `DROP DATABASE` | 表/库直接消失 | 取决于引擎权限 | 引擎层禁止普通账号；服务层不提供入口 |
| `ALTER TABLE ... SET TBLPROPERTIES` | 改保留/写模式，间接导致数据不可读 | 引擎权限 | 限制到 ETL/运维 principal，审计 |
| `DELETE` / `retention --execute` | 按保留期删数据 | `retention` 默认 dry-run | `--approval` + 备份新鲜度 + `legal_hold` |
| `bin/stack.sh clean` / `bin/infra.sh clean` | 删 Postgres/MinIO 数据卷，整栈没 | 只 warn，直接 `down -v` | `--yes` 二次确认；生产禁用 |
| bucket lifecycle | 按天删当前对象，直接毁数据 | `../../bin/storage-lifecycle.sh` 直接 apply | 拒绝 `../../warehouse` 的 `Expiration`；`--dry-run` 默认 |
| `mc mirror --remove` / `s3 sync --delete` | 把源端删除同步到备份 | 备份脚本自己控制 | 禁止 `--delete`；备份桶只增不删 |

#### 3.6.2 分层防护

1. **引擎层（依赖 G04.2）**：Trino LDAP/Ranger 把 `DROP`、`ALTER`、写基础表限制到 ETL/运维 principal；
   分析角色只读视图。Spark 用独立服务账号，不共用分析账号。`expire_snapshots` / `remove_orphan_files`
   只能由维护 principal 执行。
2. **服务层角色**：破坏性作业（`maintain` 的清理部分、`retention --execute`）要求 `OPS`/`MAINTAINER` 角色，
   不是普通 `BATCH`。控制台不提供 `DROP` 按钮；`maintain` 默认只做安全压缩，清理要显式开关。
3. **双人/审批**：破坏性操作要求工单号或审批 token（`--approval <ticket>`）；服务/作业把审批号写审计。
   demo 可以用配置开关模拟，生产接工单系统。
4. **备份新鲜度门**：破坏性操作前检查「最近一次**校验通过**的备份」是否在 RPO 内、是否覆盖目标表；
   不满足就拒绝。`--force --reason` 只用于 break-glass，必须审计并告警。
5. **审计**：成功和失败都记；`ops.retention_audit` 记保留评估/执行，`../../logs/audit.log` 记身份/动作/结果；
   非授权尝试也要留痕（403 + 审计事件）。
6. **配置守卫**：`maintain` 参数校验、`storage-lifecycle` 配置校验、`stack clean` 二次确认；
   配置错误 fail fast，不要用默认值兜底。

#### 3.6.3 `maintain` 拆分

现在 `maintain` 一次做四件事：`rewrite_data_files`（安全压缩）、`rewrite_manifests`（安全）、
`expire_snapshots`（破坏性）、`remove_orphan_files`（破坏性）。建议拆成两组语义：

```bash
# 安全：只合并小文件、重写 manifest；可以每天跑
bin/dev-batch.sh --job maintain --compact

# 破坏性：清快照/孤儿文件；需要审批 + 新鲜备份；建议每周/每月单独跑
bin/dev-batch.sh --job maintain --cleanup --approval OPS-1234
```

- `all` 里的 `maintain` 只跑 `--compact`，不自动清理；避免「全链路」顺手把快照清了。
- `--cleanup` 先打印只读预检（将过期的快照数、孤儿文件数、最早/最晚时间），再执行；
  预检结果写审计。
- `--cleanup` 在没有 `--approval`、没有新鲜备份、`snapshot-retention-days` 非法时直接失败；
  失败用 `BlockingJobException`（退出码 4），让调度器不要重试。
- `retention` 保持默认 dry-run；`--execute` 必须带 `--approval`，并且同样过备份新鲜度门。
- `--force` 只允许在 break-glass 场景，记录 reason、操作人、审批号，并触发告警。

#### 3.6.4 备份新鲜度门

`BackupFreshnessGuard`（新增，放 `spark-batch`，和 `IngestSourceGuard` 同层）读取备份 manifest：

```properties
# 备份 manifest 的地址；支持 file:// 与 s3a://，由 Hadoop FileSystem 读取
platform.backup.manifest-uri=s3a://lake-backup/prod/latest.json
# 超过这个时长视为不新鲜；建议等于或略小于 RPO
platform.backup.max-age-minutes=1440
# 哪些作业需要备份门；逗号分隔
platform.backup.require-for=maintain,retention
# 是否允许 --force 绕过；生产默认 false
platform.backup.allow-force=false
```

判断：

- manifest 不存在 / 解析失败 / `finished_ms` 缺失 → 拒绝；
- `now - finished_ms > max-age-minutes` → 拒绝；
- manifest 的 `tables` 不包含目标表 → 拒绝；
- `retention.legal_hold=true` 的表不允许 `retention --execute`；
- `--force` 只有在 `allow-force=true` 且带 `--reason` 时放行，并写审计 + 告警。

这不是替代引擎权限，而是纵深防御：即使有人拿到了维护账号，也不能在没有可恢复备份时清快照。

#### 3.6.5 验收

- 非授权账号执行 `DROP TABLE` / `expire_snapshots` 被引擎拒绝，审计有记录；
- 没有新鲜备份时 `maintain --cleanup` / `retention --execute` 失败，退出码 4，下游不继续；
- 有新鲜备份时清理成功，`ops.retention_audit` / `../../logs/audit.log` 能还原「谁在何时删了什么」；
- `--force` 被审计并告警；`allow-force=false` 时不可用；
- `bin/stack.sh clean` / `bin/infra.sh clean` 不带 `--yes` 不执行；
- `../../bin/storage-lifecycle.sh` 拒绝 `warehouse/` 的按天 `Expiration` 配置。

## 4. 变更清单汇总

### 4.1 SQL / ops 表

本期**不新增** ops 表：`restore-verify` 只读，演练记录放外部（`../drills` + 备份桶 manifest）。
如果后续要把演练记录做成可查询的，再加 `ops.restore_drills`（P2），不要为了记录让恢复依赖湖可写。

需要同步的现有 SQL：

- 恢复脚本里的临时状态清理 SQL 放 `../../lake-service/src/main/resources/sql/state` 或独立模板，
  表名以 `StateDbTables` 为准；不要在 shell 里手写一长串 SQL。
- 恢复模板必须覆盖 `StateDbTables` 里全部临时态表，本期清单是：
  `server_locks`、`query_leases`、`query_windows`、`query_counters`、`query_events`、
  `batch_counters`、`batch_pipeline_locks`（后两张是 `UPDATE` 归零/释放，不是 `TRUNCATE`）。
  `query_events` 是早期「每请求一行」的窗口实现，已不写入也不参与限流计算，
  清它只为守住「临时态一律清零」的一致性，不要把它误写成「清空就修好了限流窗口」。
- 如果新增恢复模板，登记到 `StateDbDdl` / `SqlResources` 并补守卫单测；
  并给「临时态」一个可判定的定义（`StateDbTables.EPHEMERAL` 集合，见 §3.2.6 第 5 步），
  再加 `RestoreResetSqlTest`：断言「模板清空的表」与 `EPHEMERAL` **双向相等**，
  且 `EPHEMERAL` 不含 `batch_runs` / `batch_log_lines` / `idempotency` / `query_text`。
  只断言子集不够——少清一张表也能过，那正是要拦的错。
- `MaintainJob` 的 `expire_snapshots` / `remove_orphan_files` 参数改成配置驱动；不新增手写 DDL。

### 4.2 Java

| 类型 | 位置 | 角色 |
|---|---|---|
| `RestoreVerifyJob` | `spark-batch/.../job/` | 批作业：先验批次（`metadata.metadata_id == backup_id` 默认放行；跨批次无 `allow_cross_batch` 直接退出码 4），再只读对比 manifest 与 live 表（snapshot_id / 行数 / 分区数 / schema_hash / `metrics` 口径），输出校验报告；不一致抛 `BlockingJobException` |
| `BackupFreshnessGuard` | `spark-batch/.../` | 守卫：读 manifest，校验新鲜度/覆盖范围；不通过拒绝破坏性操作 |
| `StateDbHealthIndicator` | `server/health/` | 健康检查：状态库连通性 |
| `StateDbTables` | `server/support/` | 现有常量类；新增 `EPHEMERAL` 集合，作为「恢复后必须归零」的单一判定依据（供恢复模板与守卫单测对账） |
| `MaintainJob` | 现有 | 拆 `--compact` / `--cleanup`；配置驱动保留窗口；接备份门 |
| `RetentionJob` | 现有 | `--execute` 加 `--approval` + 备份门；默认仍 dry-run |
| `LakeJobs` / `JobMeta` | `platform-common/.../batch/` | 注册 `restore-verify`，声明 `RunSemantics.READ_ONLY`；不把 `backup` 注册成作业 |
| `BatchApp` | 现有 | 注册 `restore-verify`；`--no-record` 仍可用于只读校验（但关键校验建议留档） |

命名遵守 [NAMING.md](../NAMING.md)：`RestoreVerifyJob` 是 `Job`，`BackupFreshnessGuard` 是 `Guard`，
`StateDbHealthIndicator` 与现有 `TrinoHealthIndicator` 同角色；不新增 `Manager/Helper/Util/Impl`。

### 4.3 脚本与基础设施

| 文件 | 内容 |
|---|---|
| `../../bin/backup.sh` | 备份编排：预检、暂停门、manifest（冷备份落 `metadata.metadata_id == backup_id`）、`pg_dump`、对象复制、校验、发布 manifest、指标；`--scope metadata` 走 §3.2.5 的高频元数据点路径，只发 `latest-metadata.json` |
| `../../bin/restore.sh` | 恢复编排：校验 manifest 与批次（默认同批次，跨批次要 `--allow-cross-batch --reason`）、恢复 Postgres/warehouse、重置临时状态、启动只读服务、**服务侧**体检（`/actuator/health`、`/api/batch/runs`）。**不跑 Spark 作业**，`restore-verify` 由调用方或 `bin/restore-drill.sh` 另行触发 |
| `bin/restore-drill.sh` | 演练编排：独立环境恢复 + 触发 `restore-verify` + 记录；失败非零退出；`--only restore` / `--only verify` 可分段 |
| `../../bin/storage-lifecycle.sh` | 拒绝 `../../warehouse` 的按天删除；`--dry-run` 默认；危险配置 fail fast |
| `../../bin/stack.sh` / `bin/infra.sh` | `clean` 要求 `--yes`；提示「会删数据卷，备份不是恢复手段」 |
| `infra/backup/` | 备份桶 lifecycle 示例、`pg_dump`/`pg_restore` 版本说明、演练 compose 说明 |
| `../../scheduler` | 备份窗口示例（cron/systemd timer）；备份不要只挂在 Airflow 上 |
| `../drills` | 演练记录；`../../.gitignore` 不忽略（记录要入库），但备份产物不入库 |
| `../../conf/platform.restore.properties.example` | 恢复/演练环境的配置模板（指向恢复后的 warehouse、`lake.batch.enabled=false`、manifest URI）；实际 `conf/platform.restore.properties` 与 `platform.properties` 同规则**不入库**，`../../.gitignore` 要同步加一行 |

`../../bin/backup.sh` 的建议参数：

```bash
bin/backup.sh --dry-run
bin/backup.sh --scope metadata --metadata-id 20261215T020000Z
bin/backup.sh --scope full --target s3a://lake-backup/prod
bin/backup.sh --scope table --table gold_daily_revenue --backup-id ...
```

`--scope metadata` 用 `--metadata-id`（与 manifest 的 `metadata.metadata_id` 同名），
`--backup-id` 只用于冷备份；两者混用直接报参数错误，避免把热点写进冷备份目录。

`../../bin/restore.sh` / `bin/restore-drill.sh` 必须支持 `--dry-run` 与 `--confirm`；
恢复生产是破坏性操作，默认不执行。

**这三个脚本的运行时依赖必须窄**（见 §1.2）：只用 `bash` + `pg_dump`/`pg_restore`/`psql` +
S3 客户端（`aws`/`mc`）+ `sha256sum`；时间戳用 `date -u +%Y%m%dT%H%M%SZ` 或 `python3` 生成。
**不 source `../../bin/dev-batch.sh`、不读 `spark-batch/target/classpath.txt`、不要求 `JAVA_HOME`**：
灾备主机上通常没有这套构建产物，脚本一旦依赖它，「备份能不能跑」就被绑在被保护栈上了。

分工要写死，避免「说到校验就顺手 invoke 一个 Spark 作业」：

- `../../bin/backup.sh`：纯 Postgres + 对象存储，**零 JVM**；
- `../../bin/restore.sh`：恢复 + 服务侧体检，**零 JVM**（服务本身可以是容器，但脚本不启动 Spark）；
- `bin/restore-drill.sh`：唯一需要 JVM 的脚本，因为它要触发 `restore-verify`；
  用 `--only restore` / `--only verify` 分段，缺 JDK 时只让 verify 段失败并给出明确提示。

### 4.4 配置

```properties
# 快照/孤儿文件保留（Spark 侧）；孤儿文件必须 >= 窗口 + 24h，见 §3.3.2
platform.maintain.snapshot-retention-days=7
platform.maintain.retain-last=10
platform.maintain.orphan-retention-hours=240

# 备份新鲜度门（Spark 侧）
platform.backup.manifest-uri=s3a://lake-backup/prod/latest.json
platform.backup.max-age-minutes=1440
platform.backup.require-for=maintain,retention
platform.backup.allow-force=false

# 恢复期间关闭批作业（服务侧）
lake.batch.enabled=false
```

`../../conf/platform.restore.properties.example` 里要显式写全恢复环境的指向（warehouse URI、HMS URI、
manifest URI、`lake.batch.enabled=false`）；它是模板，实际文件不入库。

`../../conf/platform.properties.example` 增加注释说明「生产必须配置备份门」；
`conf/platform.fixture.properties` 不打开备份门，避免本地演示被卡住。

### 4.5 文档与监控

- [README.md](../../README.md)：新增「备份、恢复与容灾」一节，指向本文件与 `../BACKUP_RESTORE.md`。
- `../BACKUP_RESTORE.md`：可执行 runbook（命令、顺序、回滚、排错），本文只讲设计。
- `docs/BACKUP_SLA.md`：签字版 RPO/RTO（PR A 产出；仓库只放模板）。
- [docs/STORAGE.md](../STORAGE.md)：补「快照保留 / 备份保留 / 业务保留」三者的区别，更新 lifecycle 约束。
- [docs/OBSERVABILITY.md](../OBSERVABILITY.md)：备份/演练指标与告警。
- [bin/README.md](../../bin/README.md)：新增脚本与危险参数。
- [scheduler/README.md](../../scheduler/README.md)：备份窗口、先备份后清理的顺序。
- [PRODUCTION_GAP.md](PRODUCTION_GAP.md)：G03 段落加本文件链接。
- [AGENTS.md](../../AGENTS.md)：文档指针加 G03。

监控建议：

| 指标 | 含义 | 告警 |
|---|---|---|
| `lake_backup_last_success_timestamp_seconds` | 最后一次成功备份的时刻 | 距今超过 RPO |
| `lake_backup_duration_seconds` | 备份耗时 | 超过窗口预算 |
| `lake_backup_bytes` | 备份体积 | 突变（骤降可能是漏备） |
| `lake_restore_drill_last_success_timestamp_seconds` | 最后一次成功演练 | 超过 100 天 |
| `lake_restore_verify_failed_total` | 恢复校验失败次数 | 任何一次都告警 |

备份脚本写 Prometheus 文本文件（node_exporter textfile）或 Pushgateway；不要把备份状态只写在
lake-service 的内存或日志里。

## 5. PR 拆分与顺序

| PR | 内容 | 依赖 | 独立验收 |
|---|---|---|---|
| A | G03.1 RPO/RTO 模板 + 恢复单元矩阵 + manifest schema + runbook 骨架 | — | 每个恢复单元都有目标、备份方式、恢复入口；业务/运维/合规评审通过 |
| B | G03.2 元数据备份/恢复脚本（含 §3.2.5 高频元数据点与 `metadata-<ts>/` 前缀）+ manifest（三段式表名 + `metadata` 批次段 + `metrics` 段）+ 恢复模板（临时态清零，含 `query_events`）+ `StateDbTables.EPHEMERAL` + `RestoreResetSqlTest` + `restore-verify`（元数据级 + 批次门） | A | 空库恢复后服务可启动；`/api/batch/runs` 可查；`lake_audit.query_text` 可按 event_id 查（密钥可用时）；无 JDK 的主机上 `--scope metadata` 能跑通；同批次恢复 `metadata_id == backup_id`；跨批次无授权被拒（退出码 4） |
| C | G03.3 数据复制/保留策略 + 表级恢复 + `maintain` 配置化 | B | 删表/删分区后能恢复；行数/口径与 manifest 一致；`expire_snapshots` 不再用教学值 |
| D | G03.6 破坏性操作守卫 + 审批 + 备份新鲜度门 + `clean` 二次确认 | B；引擎层权限依赖 G04.2 | 无新鲜备份时清理被拒；非授权操作被拒且审计留痕 |
| E | G03.4 HA runbook + 多实例/健康检查 + 演练 compose | B | 停实例/主库/HMS/Trino 后按 RTO 恢复；无重复作业 |
| F | G03.5 演练自动化 + 记录 + CI 元数据演练 + 监控告警 | B/C/D | 季度演练记录含 RTO/RPO/校验结果；失败项有 issue |

顺序建议：**A → B → C → D → E → F**。如果只能做一条，先做 A：它不写代码，却决定「备什么、恢复到什么算成功」。
如果只能做两条，A + B：元数据恢复是 minimum viable DR，没有它，数据文件在也打不开表。

> G03.6 的服务层守卫可以先于 G04.2 落地（备份门、审批、`--yes`）；引擎层授权等 G04.2。
> 不要把「引擎层还没做」当成不做服务层守卫的理由。

### 5.1 最小实现（只有一周时先做这五块）

最小目标只有一条闭环：

> **每日一份冷备份 → 空环境能恢复 → 恢复后能只读校验 → 清理类操作不会在没有备份时误删。**

不做 HA、跨区复制、表级恢复、完整审批流和演练 CI。最小实现是横跨上面几个 PR 的一个切片，
不要求把 A–F 按顺序全做完；建议按下面 5 块交付。

| # | 做什么 | 关键文件 | 验收 |
|---|---|---|---|
| 1 | **定恢复目标和 runbook**：先只覆盖 HMS / 状态库 / warehouse；RPO 24h、RTO 4h；默认同批次恢复；元数据 15–60 min 作为可选项 | `../BACKUP_RESTORE.md`（或 README 一节） | 出事后照着能把整条恢复命令敲完 |
| 2 | **冷备份脚本**：`bin/backup.sh --scope full --dry-run`。暂停写入 → 检查无 RUNNING → manifest → `pg_dump` → `s3 sync`（不带 `--delete`）→ sha256 → 原子发布 | `../../bin/backup.sh`、`conf/platform.restore.properties.example` | 空目录能产出一份完整 `backup_id/`，manifest 可解析 |
| 3 | **恢复脚本**：`bin/restore.sh --confirm`。只支持同批次冷备份；`pg_restore` + 对象回拷 + 重置 SQL + 只读启动 | `../../bin/restore.sh` | 空环境恢复后服务能启动、`/api/batch/runs` 可查 |
| 4 | **恢复校验与状态重置**：`RestoreVerifyJob` 只读比对 snapshot / 行数 / schema hash（口径至少留 `gmv` 一个）；状态重置 SQL + `StateDbTables.EPHEMERAL` + `RestoreResetSqlTest` | `spark-batch/.../job/RestoreVerifyJob.java`、`sql/state/` 模板、`StateDbTables` | 一致退出 0，不一致退出 4；单测覆盖 `RUNNING → ABORTED + recoverable='Y'`、`QUEUED → ABORTED + NULL` |
| 5 | **最小防护**：`retention --execute` / `maintain --cleanup` 要 `--approval` + 新鲜备份门；`stack.sh clean --yes` | `RetentionJob`、`MaintainJob`、`../../bin/stack.sh` | 没备份 / 没审批执行被拒（退出码 4） |

**可以砍掉或后置：**

- **高频元数据点**（`bin/backup.sh --scope metadata`）：成本很低（一条 `pg_dump` cron），建议保留；
  如果不做，元数据 RPO 只能写 24h，不能写 15–60 min。
- **跨批次恢复**：最小版直接禁止，`metadata_id != backup_id` 就退出码 4。
- **manifest 五项口径**：最小版可以只做 `snapshot_id` / 行数 / schema hash / `gmv`；其余指标后置。
  但只验行数只能叫「数据可读」，不能叫「口径一致」。
- **周/月保留、CRR、版本控制、表级恢复、HA、Prometheus 告警、演练自动化/CI**：全部后置。
- **`restore-drill.sh`**：最小版可以不做，手工照 runbook 跑一次，把记录写进 `docs/drills/YYYY-MM-DD.md` 即可。

**一个要先定的实现细节：** 设计稿里 `../../bin/backup.sh` 要求零 JVM，但 manifest 需要读 Iceberg 快照/行数/口径。
最小实现不能一边说脚本独立、一边在脚本里调 Spark 生成 manifest：

- 推荐：manifest 用 `python3` 调 Trino HTTP（或 curl + jq）生成，仍然不依赖 JDK；
- 如果坚持用 `spark-batch` 作业生成 manifest，就必须接受「Spark 不可用时无法做完整备份」，
  和「备份独立于被保护栈」冲突，要在文档里明确降级为只做 raw sync。

**落地顺序（约 5–7 人日）：**

1. 先写状态重置 SQL + `StateDbTables.EPHEMERAL` + 单测（纯本地，最快拿掉恢复时最大的坑）；
2. `bin/backup.sh --scope full` + manifest；
3. `../../bin/restore.sh` + 手工空环境恢复一次；
4. `RestoreVerifyJob`；
5. 最小审批 / 备份门 + 一次演练记录。

做完这 5 块，G03 就有了 minimum viable DR；PR C–F 的其余内容都是增强。
如果仍按上面的 PR 合入，对应关系是：
A（目标）→ B（元数据与恢复脚本）→ C 的最小子集（全量对象冷备）→ D 的最小子集（审批 + 备份门）→ F 的最小子集（一次手工演练记录）。

## 6. 回归与验收命令

```bash
# 0) 门禁
mvn -B -ntp validate
bin/test.sh -pl platform-common
bin/test.sh -pl spark-batch
bin/test.sh -pl lake-service              # JDK 21
bin/test.sh -pl lake-service -Dtest=RestoreResetSqlTest,StateDbDdlTest

# 1) 备份（新增脚本，实际命令）
bin/backup.sh --scope full --dry-run
bin/backup.sh --scope metadata --metadata-id local-$(date -u +%Y%m%dT%H%M%SZ) \
  --target file:///tmp/lake-backup
bin/backup.sh --scope full --target file:///tmp/lake-backup
# 产出 backup_id = UTC YYYYMMDDTHHMMSSZ（与 started_ms 同源），例如 20261215T020000Z

# 2) 恢复到隔离环境（只支持同批次冷备份）
bin/restore.sh --backup <backup_id> --backup-root /tmp/lake-backup \
  --target /tmp/lake-restore --confirm

# 3) 只读校验（恢复后、切流量前）
bin/dev-batch.sh --job restore-verify \
  --manifest /tmp/lake-backup/<backup_id>/manifest.json \
  --conf conf/platform.restore.properties
bin/dev-batch.sh --job show --conf conf/platform.restore.properties
bin/dev-batch.sh --job verify-sql --sql-file sql/adhoc/01_daily_revenue.sql \
  --conf conf/platform.restore.properties
bin/trino-query.sh --sql-file sql/adhoc/01_daily_revenue.sql

# 4) 服务侧只读检查
curl -u operator:operator http://localhost:8088/actuator/health
curl -u operator:operator "http://localhost:8088/api/batch/runs?limit=5"
curl -u auditor:auditor "http://localhost:8088/api/audit/sql/<event_id>?reason=drill"

# 5) 演练（最小实现手工照 runbook 跑；restore-drill.sh 是后置项）
bin/dev-batch.sh --job restore-verify --manifest /tmp/lake-backup/<backup_id>/manifest.json \
  --conf conf/platform.restore.properties

# 6) 防护
bin/dev-batch.sh --job maintain --cleanup --conf conf/platform.fixture.properties
# 预期：没有新鲜备份 / 没有 --approval → 失败，退出码 4
bin/dev-batch.sh --job retention --execute --conf conf/platform.fixture.properties
# 预期：没有 --approval → 失败
bin/stack.sh clean
# 预期：没有 --yes 不执行
```

测试覆盖建议：

| 测试 | 覆盖 |
|---|---|
| `BackupManifestTest` | manifest 解析、缺字段、时间/版本校验；`backup_id` 与 `started_ms` 必须互相对得上（UTC 派生，防「ID 与 epoch 差一年」）；`table` 必须是三段式；`metadata.metadata_id == backup_id`、`metadata.dump` 必须在本目录；缺 `metadata` / `metrics` 段视为不完整 |
| `BackupFreshnessGuardTest` | 无 manifest / 过期 / 不覆盖目标表 / `--force` |
| `RestoreVerifyJobTest` | 同批次直接通过；`metadata.batch != backup_id` 且无 `allow_cross_batch` → 退出码 4；跨批次时 `metadata_location` 缺失 → 退出码 4 并标 `cross_batch: true` / `metrics: skipped`；snapshot/行数/分区数/schema hash 一致与不一致；`metrics` 口径在 `tolerance` 内放行、超差退出码 4 |
| `MaintainJobTest` | `--compact` / `--cleanup` 拆分；非法保留参数 fail fast；`orphan-hours < 窗口+24h` 直接失败 |
| `RetentionJobTest` | `--execute` 无审批失败；`legal_hold` 不删 |
| `StateDbHealthIndicatorTest` | 状态库 DOWN → 健康 DOWN |
| `RestoreResetSqlTest` | 「模板清空的表」与 `StateDbTables.EPHEMERAL` **双向相等**（含 `query_events`）；`EPHEMERAL` 不含 `batch_runs`/`batch_log_lines`/`idempotency`/`query_text` |
| `BatchJobServiceTest`（扩展） | 多实例提交/对账；恢复后 RUNNING→ABORTED 且 `recoverable='Y'` 会被湖表终态覆盖；QUEUED 取消留 `NULL`（与 `FINISH_RUN` 一致）；对账窗口以 `updated_ms` 计（恢复行必须刷 now）；重提命中同一条原地 requeue（不因键存在与否产生新 `run_id`） |
| `RestoreScriptTest`（shell/CI） | `--dry-run`、`--confirm`、`--yes`；危险命令不执行；`--allow-cross-batch` 缺 `--reason` 直接拒绝；无 JDK 也能跑 `--scope metadata` 与 `../../bin/restore.sh` |

## 7. 明确不做

- **不把 Iceberg 快照当备份**；不承诺 `FOR VERSION AS OF` 能救 catalog / 对象存储 / 区域级故障。
- **不在 lake-service 里做通用备份调度器**；备份编排放外部，服务只提供运行态/只读校验入口。
- **不把 `backup` 注册成 `LakeJobs` 作业**；备份必须在 lake-service / Spark 不可用时也能跑。
- **不让备份/恢复脚本依赖 JDK、Maven 或 `spark-batch` 构建产物**；`../../bin/backup.sh` 只依赖
  Postgres 客户端与 S3 客户端，否则灾备主机上会先卡在 `java: command not found`。
- **不做跨 bucket 自动改写 Iceberg 元数据路径**；恢复默认同 URI，换名走独立工具 + 评审。
- **不做「热点元数据 + 旧 warehouse」的默认拼装**；同批次是默认也是唯一可做全量验收的路径，
  跨批次必须显式授权并降级验收，不接受「先恢复再说」。冷备份自带同批次元数据点就是为了让这条默认成立。
- **不在 demo 里做多活/双写**；HA 先做到多实例 + 快速重建，托管 HA 由部署环境提供。
- **不备份明文密钥**；不把 `LAKE_AUDIT_KEY`、S3/HMS 口令打进 dump 或 manifest。
- **不用 `retention` 作业删备份**；备份保留独立策略，业务保留和备份保留分开。
- **不把 `expire_snapshots --retain-last 5` 带进生产默认**；生产由时间窗口 + 最少个数配置驱动。
- **不承诺审计 RPO=0**；审计事件已在共享库 `lake_audit.events`，RPO 随状态库备份周期（建议 15–60 min），本机 `../../logs/audit.log` 只作兜底，恢复后必须验链。
- **不把 `bin/stack.sh clean` / `bin/infra.sh clean` 当恢复手段**；它们删数据卷，不是恢复命令。
- **不在恢复完成前跑 `init` / `all` / `maintain` / `retention --execute`**；这些会掩盖或扩大损坏。

## 8. 待确认

1. **RPO/RTO 数值**：gold 能否接受 24h 丢失？如果不能，是否上小时级备份 / CDC / WAL 归档？bronze 的落地区保留多久，能否作为重放来源？
2. **生产对象存储能力**：是否支持版本控制、跨区复制、对象锁？备份桶是否独立账号/区域？恢复时能否保持同 URI（同名桶/access point）？
3. **Postgres 形态**：HMS 与状态库是否分实例？是否用托管 HA / Patroni / PITR？RPO 能否压到分钟级？
4. **备份窗口**：能否接受每日短暂停写？如果不能，热备份（不停写全量复制）的跨表不一致由谁接受、如何校验？
5. **HMS/Trino/Spark 版本升级策略**：恢复环境是否必须同版本？旧备份能否在新运行时恢复？升级前是否强制备份？
6. **审计 RPO 与长期归档**：`lake_audit.events` 已落共享库，RPO 是否能接受跟随状态库备份周期（15–60 min）？长期归档到对象锁桶与外部锚点 / KMS 签名（G04.7 后半）由哪套基础设施提供？
7. **演练成本与频率**：每季度全量 DR 的隔离环境谁提供？是否接受每月元数据级、每季度全量？
8. **破坏性操作审批流**：接哪个工单系统？`OPS`/`MAINTAINER` 角色如何映射到 G04.2 的引擎 principal？`--force` 的 break-glass 流程谁批准？
9. **PII / 删除权**：备份保留期与数据主体删除权的例外窗口，法务是否确认？备份中的 PII 是否需要单独加密/脱敏？
10. **表级恢复工具**：是否接受 `register_table` 作为标准路径？换 bucket 的 location rewrite 是否值得做独立工具，还是强制同 URI？
