# PRODUCTION_GAP — 从 demo 到生产的差距分析

面向 decide「这个脚手架能不能上生产、还差什么」的人。README 讲「怎么做」，[ARCHITECTURE.md](../ARCHITECTURE.md) 讲「为什么这样设计」，本文只回答一个问题：**demo 已覆盖哪些、还缺哪些、按什么顺序补**。

本文是现状评估，不是实施承诺；每条 gap 都给出「验收信号」，补没补上用信号判断，不靠感觉。

## 1. 评估范围与基线

评估对象：`platform-common` / `spark-batch` / `lake-adhoc` / `lake-service` / `lake-ui` 及 `../../infra`、`scheduler/`、`.github/`。

**demo 的定位**：能本地三条命令跑通、能一键切集群（改 1–3 个配置项）、能把「查 / 跑 / 治理 / 观测」的链路演示完整。它解决的是「湖仓脚手架的正确姿势」，不是「某个具体业务的数据平台」。

因此本文不把「没有业务看板 / 没有某个具体指标」算 gap——那是业务层的事。gap 只指**平台能力**：换一个真实业务、一个真实团队、一份真实数据，会暴露出来的结构性缺口。

## 2. 已覆盖能力（基线，不重复展开）

| 层 | demo 已具备 |
|---|---|
| 存储与表格式 | Iceberg v2、CoW、隐藏分区（`days(event_time)`）、UTC + epoch 毫秒、schema 演进、时间旅行、快照/小文件治理 |
| 批处理 | init / ingest / transform / evolve / quality / maintain / show / verify-sql / retention，作业注册表单一事实源，幂等键 |
| 查询 | Trino JDBC（即席 + 服务）、SQL 只读守卫、语义层双方言渲染、配额（租约 + 滑动窗口 + LISTEN 唤醒） |
| 服务 | WebFlux、SSE 流式查询与作业跟踪、无状态 + Postgres 运行态、子进程 / K8s 两种执行器、429 / 503 语义 |
| 治理 | 资产目录、12 项质量检查、声明式 + 运行级血缘、保留 dry-run 与审计、敏感列分级 |
| 安全 | Basic Auth 五个账号 / 五种角色、脱敏视图 + 列掩码兜底、`external` 网关注入身份模式、LDAP / Ranger 模板、审计事件 + 可选加密原文保险箱 |
| 观测 | **表级**：Micrometer / Prometheus、SLO 告警规则、Grafana 面板、Iceberg 表指标采集。**日级**（哪天到没到、处理到哪层）由 G01.7 的 `readiness-scan` + `/api/pipeline` 提供 |
| 工程 | CI（单测 + 集成 + E2E）、CodeQL、Dependabot / dependency-review、冒烟脚本、调度器接入示例、并发写测试 |

**结论**：作为一个「脚手架 + 教学样例」，覆盖度很高。真正的差距不在功能数量，而在真实数据、真实规模、真实组织流程三件事上。

## 3. Gap 清单

优先级含义：

- **P0 — 上生产前必须补**：不补则数据不可信、出事不可恢复、合规过不了。
- **P1 — 规模/团队上来后会痛**：表数、人数、查询量上来后成为主要摩擦点。
- **P2 — 特定场景才需要**：有实时需求 / 多租户 / 强合规时才做。

**估时口径**：下表「估时」是熟悉本仓库的单个工程师的粗估（人日），用于排期量级判断，不是承诺；跨团队协调、采购、合规审批不计入。子任务按「可独立验收」拆分，方便分批做。

---

### 3.1 P0

#### G01 — 真实数据接入与摄取（最高优先级）

> 实施方案（已落地）见 [G01_DESIGN.md](G01_DESIGN.md)：落地区边界、schema 契约、回填隔离、重复量观测与 PR 拆分。
> 本文只保留「缺什么、验收信号是什么」，怎么落以设计稿为准；源表登记见 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md)。
> 到达与分层进度的可见性（G01.7）设计见 [PIPELINE_CALENDAR_DESIGN.md](../PIPELINE_CALENDAR_DESIGN.md)（已定稿，P0/P1 已落地）。

**现状（代码锚点，本文写作时的旧实现）**：旧版 `spark-batch/.../job/IngestJob.java` 自己生成 `data/raw/orders/dt=YYYY-MM-DD/` 的 Parquet（`overwrite` 写整目录），再只读本次生成的目录追加进 bronze。旧注释明确写了两层语义：「raw 目录是覆盖，bronze 是 INSERT INTO 纯追加；ODS 自身只追加、不保证幂等」，去重交给 DWD 的 MERGE；故意注入 3% 重复 + 10% 迟到，固定窗口 `--days 7`。**当前已改造**为只读外部落地目录，造数迁到显式 `FixtureSourceJob`（见 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md)）。

**不做会怎样**：造数绕过了接入的全部难点。上线后第一波数据事故几乎都出在这里，而且会一路污染到 gold，等报表被发现时已经很难回溯。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G01.1 | 接入模式与去重键登记 | 逐源表决定 CDC（Debezium / Flink CDC）还是带 checkpoint 的批量拉取；登记主键/业务键、事件时间字段、update/delete 如何映射 Iceberg | 每个源表有一行登记：`(源表, 主键, 事件时间字段, delete 策略, 一致性语义)`，评审通过 | — | 2–3 |
| G01.2 | 落地区与外部解耦 | `IngestJob` 不再自己造数：只读外部落地目录 / 消息，不写 raw；分清「外部落地」与「湖内 raw」边界 | 删掉造数逻辑后作业仍可跑；外部目录缺失时明确失败，绝不生成空数据假装成功 | G01.1 | 3–5 |
| G01.3 | schema 契约与兼容检查 | 上游字段增删改走注册/校验；沿用 `Migrations.addBronzeRunId` 那种 ADD COLUMNS 兼容模式，但把兼容判断前置到入湖前 | 加列自动兼容入湖；删列/改类型被拒绝并告警，不产生半截写入 | G01.1 | 3–5 |
| G01.4 | 水位线与迟到阈值 | 用 watermark / 「数据已齐」判定替代固定的 `--days 7`；迟到超阈值的记录单独告警 | 能回答「某逻辑日什么时候算齐」（查询入口见 G01.7）；人为迟到的记录落正确分区或明确进异常区 | G01.2 | 3–5 |
| G01.5 | 重复投递与恢复语义 | 明确 bronze 是否允许重复（demo 允许，靠 MERGE 收敛）；定义连接器故障后的追平与重放路径 | 同一批数据重投两次，silver 结果一致；bronze 重复量可观测 | G01.2 | 3–5 |
| G01.6 | 回填（backfill）独立路径 | 单独参数/作业处理历史回填，与日常增量的 `run_id` 语义隔离，复用 `Idempotency-Key` 思路 | 回填某历史天后不改动当日口径；重复执行回填不叠数据 | G02.4 | 2–3 |
| G01.7 | 到达与分层进度的可见性 | 「哪些业务日到了、到了多少、处理到哪一层」必须可查：`ops.data_readiness` 加 `check_kind` / `bytes` / `arrived_ms`，由 `readiness-scan` 作业物化落地区库存；`POST /api/pipeline/calendar` 按业务日聚合 LANDING/ODS/DWD/ADS 四层 + 运行/质量/对账。服务侧仍只读 Trino，不引入直连落地目录的第二条链路 | 删掉落地区某一天，该天在 LANDING 与下游三层显示「无数据」而不是全绿；同一夹具重投两次，行数翻倍但格子颜色不变（标 `batches=2`）；没跑扫描时显示「未扫描」而不是「无数据」；不补这项则「上游没到」与「作业没跑」只能靠翻日志区分 | G01.2, G01.4 | 4–6 |

**可直接复用的 demo 能力**：隐藏分区（`days(event_time)`）让迟到数据自动归位、BRONZE 的 `run_id` 溯源、DWD 的 MERGE 去重逻辑。**不要重造这三件事。**

**按真实数据依赖拆分（当前状态，详见 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md)）**：

| 子任务 | 数据依赖 | 当前可执行结论 |
|---|---|---|
| G01.1 / G01.3 / G01.6 | 不需要真实数据 | 登记表、schema 守卫（缺列/改类型拒绝 + 新列自动 `ADD COLUMNS`）、回填幂等键与「同 key 不跨逻辑日」校验均已落地；真实字段值待上游评审 |
| G01.2 | 实现不需要，验收需要 | `IngestJob` 已改为只读外部目录，缺目录/无文件/schema 不兼容都明确失败；用显式契约夹具验收接口 |
| G01.4 / G01.5 | 需要真实到达规律 / 真实重投场景 | 机制可先做，阈值与真实验收挂起；不把 `--days` 临时窗口冒充水位线。G01.5 的 bronze 重复量已进 `ops.dq_results`（WARN 观测，阈值占位） |
| G01.7 | 不需要真实数据（夹具目录即可） | 库存扫描、接口、页面都可先做；唯一等业务的是「应到未到」的期限，配 `platform.pipeline.arrival-deadline-hour=-1` 时先不判到期（只显示到达与处理状态） |

> 没有上游数据时，允许用**显式契约夹具**（`fixture` 模式 + `allow-fixture=true`）验收接入边界；
> 不允许把生成逻辑藏进 `IngestJob` 假装上游。夹具是测试替身，生产配置固定 `external + allow-fixture=false`。

---

#### G02 — 编排、依赖与失败恢复

> 实施方案（设计稿）见 [G02_DESIGN.md](G02_DESIGN.md)：职责边界、数据模型、退出码契约与 PR 拆分。
> 本文只保留「缺什么、验收信号是什么」，怎么落以设计稿为准。

**现状（代码锚点）**：`JobDispatcher` 按提交顺序认领，名额检查（`batch_counters` 条件加一）与认领（`FOR UPDATE SKIP LOCKED`）在同一事务内原子完成，不抢全局行锁；`../../scheduler/README.md` 的 Airflow `lakehouse_daily`（01:00，`ingest → transform`）、`lakehouse_maintain`（周日 04:00 单独跑），`bin/scheduled-batch.sh` 用 `lake-<job>-<逻辑日期>` 做幂等键，失败靠退出码（0/1/2）。服务侧 `RunningRunRegistry` + 60s 对账负责僵死作业收敛。

**不做会怎样**：这是「定时盲跑」——上游没数据也照跑，产出一个「成功但缺数据」的结果，比失败更危险。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G02.1 | DAG 化依赖 | 把示例中的固定顺序升级为真正的 DAG（Airflow / Dagster / Prefect），依赖显式声明在调度器里而非作业代码里 | transform 在 ingest 成功**且数据就绪**后才启动；调整依赖只改 DAG 定义 | G01.4 | 3–5 |
| G02.2 | 数据就绪信号 | 定义并发布就绪信号：上游分区到齐 / CDC 追平 / 质量检查通过 | 人为制造上游缺失，下游不产数据、发出告警；恢复后信号自动转正 | G01.4, G07.4 | 3–5 |
| G02.3 | 失败分级与阻断 | 分可重试（瞬时）、需人工（数据异常）、阻断下游（质量 ERROR）；把 demo 里 quality ERROR → FAILED 接到调度器的下游阻断 | 注入脏数据后下游 DAG 节点不运行；瞬时故障自动重试且有次数上限 | G02.1, G07.4 | 2–4 |
| G02.4 | 回填与日常隔离 | 用逻辑日期 + 运行序号把一次运行归到「哪天、第几次」；次数上限由作业的运行语义决定（`RunSemantics`），不由日期决定 | 只读/审计作业同日触发两次得到两条运行记录；写业务作业同日两次仍返回同一条；回填与日常互不覆盖运行记录 | — | 2–3 |
| G02.5 | 僵死/失联对账 | 复用并压测 `RunningRunRegistry` + 对账逻辑（实例失联 → 尝试从 `ops.batch_runs` 终态恢复，否则落「实例失联」） | 杀掉执行实例后，RUNNING 作业在 1 个对账周期内收敛为终态 | — | 2–3 |

**可直接复用**：幂等键契约、退出码语义、并发名额的数据库行锁、无状态运行态。**不要重造调度器与作业的通信协议**——继续让调度器调 `/api/batch/{job}`。

---

#### G03 — 备份、恢复与容灾

> 实施方案（设计稿）见 [G03_DESIGN.md](G03_DESIGN.md)：恢复单元、RPO/RTO、元数据/数据备份与恢复流程、HA、演练与误删防护。
> 最小实现（§5.1）已落地五块：恢复目标与 runbook 见 [BACKUP_RESTORE.md](../BACKUP_RESTORE.md)、冷备份 `../../bin/backup.sh`、
> 恢复 `bin/restore.sh`、只读校验 `restore-verify` + 状态重置 SQL、`maintain --cleanup` / `retention --execute` / `stack.sh clean` 的审批与新鲜备份门。
> 本文只保留「缺什么、验收信号是什么」，怎么落以设计稿为准。

**现状（代码锚点）**：Iceberg 快照 + 时间旅行（`../../sql/adhoc/04_time_travel.sql`）、`MaintainJob` 的 `expire_snapshots`；状态库 DDL 在 `lake-service/src/main/resources/sql/state/`。最小闭环已有 `bin/backup.sh` / `bin/restore.sh` / `RestoreVerifyJob` / `sql/state/60_restore_reset.sql`（RPO 24h、RTO 4h、同批次冷备份）；跨区复制、组件 HA 与季度演练制度化尚未覆盖。

**不做会怎样**：**快照不是备份**——同一个 catalog / 对象存储出问题，快照一起没。RPO/RTO 没定义，出事时才知道恢复不了。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G03.1 | 定义 RPO/RTO | 按表分层定目标（gold 最严、bronze 可宽松），写成书面 SLA 并与业务确认 | 有一页纸 RPO/RTO 表，业务方签字 | — | 1–2 |
| G03.2 | 元数据备份 | 备份 HMS 元数据库 + Postgres 状态库（`lake_batch` / `lake_audit`），定期验证可恢复 | 从备份在空库上重建并启动服务，运行记录与审计只读可查 | G03.1 | 3–5 |
| G03.3 | 数据保留与跨区复制 | 定义 Iceberg 快照/数据文件的保留策略，与 `expire_snapshots` 演示行为对齐；关键表跨区复制 | 误删表/误清快照后，能从备份恢复并校验行数与口径 | G03.1 | 5–8 |
| G03.4 | 关键组件 HA | HMS、Trino coordinator、Postgres 至少做到 HA 或快速重建路径 | 单点故障演练：停一个实例，服务在约定时间内恢复可用 | G03.2 | 5–8 |
| G03.5 | 恢复演练制度化 | 每季度一次从备份恢复到隔离环境，跑一致性校验并留记录 | 有带日期、耗时、校验结果的演练记录 | G03.2, G03.3 | 1–2/次 |
| G03.6 | 误删防护 | 明确谁能 `expire_snapshots` / `DROP TABLE` / 改表属性，加二次确认与审计 | 非授权账号执行破坏性操作被引擎拒绝且审计留痕 | G04.2 | 2–3 |

**可直接复用**：`ops.batch_runs` 的跨引擎长期归档、`--no-record` 开关、`lake-service` 状态库 DDL 的版本化迁移。**注意**：demo 的 `expire_snapshots --retain-last 5` 是为教学设的，生产必须改成满足 RPO 的策略。

---

#### G04 — 权限、安全与合规的细化

> 实施方案（设计稿）见 [G04_DESIGN.md](G04_DESIGN.md)：信任边界与 principal 矩阵、IdP/网关契约、引擎身份下推（`sessionUser` / token exchange）、
> 行级过滤、明文后门拆分、密钥轮转、PII 发现、DSAR、集中审计 `lake_audit.events` 与防篡改。
> 本文只保留「缺什么、验收信号是什么」，怎么落以设计稿为准。

**现状（代码锚点）**：[SECURITY.md](../SECURITY.md) 写得最清楚——`local` 模式 Basic 静态账号（另有 `admin` 的 `OPS` 角色管 actuator 写操作）；`external` 模式信任网关注入的 `X-Auth-Shared-Secret` / `X-Forwarded-User` / `X-Forwarded-Roles`，fail closed；Trino LDAP + `rules.json` 表级授权 + 列掩码（`MaskingCatalog` 单一事实源）；脱敏视图 `*_masked` / `*_restricted`；审计事件 + 可选 AES-256 原文保险箱。审计最小闭环已落地：事件写共享 Postgres `lake_audit.events`（事实源，`AuditEventWriter` 异步批量 / 高价值事件同步等待上限 200ms）、`GET /api/audit` 按 keyset 分页查库（`limit<=500`、UTC 日范围上限 90 天、审计库不可用时降级本实例最近 200 条并返回 `source=buffer`/`degraded=true`）；应用账号 `lake_audit_app` 只有 `INSERT` / `SELECT`，全字段 SHA-256 哈希链 + `bin/audit-verify.sh` 可校验，`audit-retention` 按保留期清理并对齐 `audit.purged` 证据；本机 `../../logs/audit.log` 与内存缓冲只作兜底。**仍缺**：外部锚点 / WORM / KMS 签名与 `AuditAnchorJob`（超级用户仍可重算整条链，不能对外宣称防篡改），以及密钥托管与轮转（G04.4）。文档明确提示：**演示 AUDITOR 明文采样需给 `lake_service` 基础表 SELECT，这会让 `/api/query` 也能读到明文，生产默认不开**。

**不做会怎样**：静态口令 / 视图掩码是兜底，拦不住有权限的人直连基础表；缺行级权限和合规闭环，审计签字过不了。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G04.1 | 认证切 IdP / OIDC | 生产启用 `external` 模式，认证交给网关 / IdP，服务只做授权；网关必须剥离客户端自带身份头 | 无密钥 / 无身份头一律 401；客户端伪造的 `X-Forwarded-*` 被剥离 | — | 3–5 |
| G04.2 | 引擎层授权 + 行级权限 | Trino LDAP / Ranger 做到行级 + 列级 + 数据域；基础表不授权给分析角色 | 按 `merchant_id` / 用户域的行级过滤测试通过；analyst 直连基础表被拒 | G04.1 | 5–8 |
| G04.3 | 消除明文后门 | 拆账号 / 拆路径，避免「为演示 AUDITOR 明文给 `lake_service` 基础表 SELECT」导致 `/api/query` 可绕读明文 | 渗透测试：`/api/query` 用服务账号读不到明文；明文采样走独立授权路径 | G04.2 | 2–4 |
| G04.4 | 密钥管理 | shared-secret / S3 密钥进 Vault 或 KMS，定期轮转，不进配置文件与镜像 | 配置里无明文密钥；轮转一次不需要改代码或重启集群 | G04.1 | 3–5 |
| G04.5 | PII 自动发现与分级 | 当前 `MaskingCatalog` 是人工登记；补自动扫描打标，新表含疑似 PII 列默认掩码 | 新建一张含疑似 PII 列的表，自动打标并默认走掩码视图，无需手改 Java | G06 | 5–8 |
| G04.6 | 数据主体权利流程 | 访问权 / 删除权的自动化路径：Iceberg 行级 delete + 审计留痕 + 结果可导出 | 一次删除权请求从受理到执行到留证走完全流程 | G04.2 | 5–8 |
| G04.7 | 审计防篡改 | 库内防篡改已具备（`lake_audit_app` 仅 `INSERT` / `SELECT` + 全字段哈希链 + 链校验 + 保留期清理对齐）；剩余补外部锚点 / WORM / 对象锁 / KMS 签名与 `AuditAnchorJob`，保留期符合合规 | 超级用户也不能静默改历史或重算整条链；审计记录无法被应用账号修改；抽查能还原「谁在何时做了什么」 | G04.4 | 3–5 |
| G04.8 | 集中审计库与长期可查 | 最小实现已落地（`lake_audit.events` + `AuditEventStore` / `AuditEventWriter` / `AuditQueryService` + keyset 分页 + 降级缓冲，本机文件不再作为唯一留存）；剩余补长期归档到对象锁桶与跨实例/合规查询运维 | 重启或扩容实例后旧事件仍可按 `event_id` / 时间范围查到；单次查询不再受 200 条上限；某实例磁盘/日志不可用时审计仍可查；`table.sample` / `actuator.write` 等新事件同样入库 | G04.1 | 4–6 |

**最小实现已落地（G04_DESIGN §5.1 三块，2026-12-16）**：
- **G04.8 审计落库 + 分页**：`lake_audit.events`（迁移模板 `51_*` / `52_*`，含 `chain_id / seq / prev_hash / hash`）+
  `AuditEventStore` / `AuditEventWriter` / `AuditQueryService` + `GET /api/audit` keyset 分页
  （`limit` 上限 500、`nextCursor`、`from`/`to` UTC 日标签 + 90 天范围上限 + 降级到内存缓冲）；
  本机 `../../logs/audit.log` 仍保留。每次查询记 `audit.read`。
- **G04.1 认证头契约**：网关剥离清单 + `../../infra/gateway` 示例；角色允许列表（未知角色丢弃 + 审计）；
  `lake.security.trusted-proxies` + `ClientIdentity` 真实客户端地址解析；`AuthAttemptGuard` 扩到账号 + IP 两个维度
  并接入 `external`；`bin/security-smoke.sh`。
- **G04.7 只追加 + 最小链校验**：应用账号 `lake_audit_app` 授权脚本（`../../infra/postgres/audit_roles.sql`，只 `INSERT`/`SELECT`）；
  全字段 canonical 哈希链（不用 `SELECT ... FOR UPDATE`）；`AuditChainService` + `GET /api/audit/verify` + `bin/audit-verify.sh`（断链退出码 4）。
- **审计保留期清理（§3.7.5 唯一合法删除路径）**：`--job audit-retention`（spark-batch，独立维护账号
  `lake_audit_maintenance` 只 `SELECT/INSERT/DELETE`，无 `UPDATE`）；默认 dry-run，`--execute --approval` 才真删，
  `legal_hold=true` 永不删，每批先写 `audit.purged`（记被删区间的 `last_seq`/`last_hash`）再删；
  校验时靠证据对齐删前缀后的首条，证据缺失/被改仍报断链。
- **仍未做**（见 G04_DESIGN §5.1「移出最小集」）：引擎按人求值（G04.2 依赖 POC）、拆采样 principal（G04.3）、
  外部锚点 / WORM / KMS 签名（G04.7 后半）、密钥托管与轮转（G04.4）、PII 发现与 DSAR。
  **没有外部锚点时不能对外宣称防篡改**：拥有超级用户的人可以重算整条链。

**已从 gap 移除的边界**：脱敏视图原先只在启动时建一次，失败要等重启或手动 `../../bin/init-views.sh`；现在 `LakeViewDdl` 在后台线程异步建视图，失败按 `lake.views.*` 退避补建，Trino / 基础表晚就绪可自愈（见 [SECURITY.md](SECURITY.md) §4）。这条不再是生产 gap；G04 清单里剩余的是密钥托管与轮转（G04.4）、PII 发现（G04.5）、DSAR（G04.6）与审计外部锚点 / WORM / KMS 签名（G04.7 后半）。

**可直接复用**：`external` 模式的 fail-closed 设计、`SqlGuard` 只读白名单、脱敏视图 + 列掩码双层兜底、审计 SQL 指纹 + legal_hold。**这些方向都是对的，缺的是从「演示」收紧到「默认拒绝」。**

---

### 3.2 P1

#### G05 — 真正的元数据 / 数据目录

**现状**：`GovernanceCatalog`（platform-common Java 常量）登记 owner / 域 / 分层 / 敏感级别 / 保留天数 / SLA，`GovernanceCatalogTest` 守卫；`IcebergTableMetrics` 每 60s 采 `$files` / `$snapshots`；`/api/governance/assets` 做三源装配。

**不做会怎样**：表少时轻，表上百后维护 Java 常量成本陡增；它是「资产清单」不是「目录」，回答不了「这字段被谁用」。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G05.1 | 目录选型与 POC | 对比 DataHub / OpenMetadata / Amundsen，选一个跑 POC | 有选型结论（含接入成本、与 Iceberg/Trino 兼容性） | — | 3–5 |
| G05.2 | 自动采集接入 | 把 `information_schema` + Iceberg 指标 + 查询热度自动灌进目录 | 新表接入后无需改 Java 代码即出现在目录 | G05.1 | 5–8 |
| G05.3 | 业务术语表 | 建立术语 → 字段映射，与指标口径关联 | 业务方能在目录里查到 GMV 等业务定义及其字段来源 | G05.1 | 3–5 |
| G05.4 | Java 目录降级 | `GovernanceCatalog` 只保留 gold 层权威口径与单测守卫，不再当全量清单 | 两处口径不冲突；新增表不再强制改 Java 常量 | G05.2 | 2–3 |
| G05.5 | 影响分析接口 | 与 G06 联动，提供「字段 → 下游表/报表/指标」查询 | 能回答「改这个字段影响哪些下游」 | G06.3 | 3–5 |

#### G06 — 列级血缘自动解析与影响分析

**现状**：设计层血缘写在 `sql/transform/*.sql` 头部 `@lineage` 注释，`LineageParser` → `LineageCatalog`；运行层 `LineageWriter` 写 `ops.lineage_runs`（run_id / table / snapshot_id）；`LineageCatalogTest` 防止改 SQL 忘改声明。

**不做会怎样**：声明式靠人肉维护，覆盖不了临时查询和自动生成 SQL；改字段时不知道影响面。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G06.1 | 自动解析列级血缘 | 用 OpenLineage 或 SQL 解析引擎从执行计划抽取列级血缘；现有 `@lineage` 声明保留为校验基线 | 随便执行一条新 SQL，目录里能查到它的列级血缘 | — | 5–8 |
| G06.2 | 运行实例绑定 | 把列级血缘与 `ops.lineage_runs` 的 run_id / snapshot_id 关联 | 某次运行的血缘能定位到具体快照 | G06.1 | 3–5 |
| G06.3 | 影响分析 | 提供字段级反向查询接口 | 一次字段改名能列出完整影响面（下游表 + 报表 + 指标） | G06.1, G05.2 | 3–5 |
| G06.4 | 覆盖临时查询 | 把即席查询也纳入血缘采集（当前只覆盖写数据作业） | `/api/query` 执行的 SQL 也能在目录里看到血缘 | G06.1 | 3–5 |

#### G07 — 数据质量体系化

> 实施方案（设计稿）见 [G07_DESIGN.md](G07_DESIGN.md)：跨层对账/值域/分布检查、趋势接口与 owner 路由、阈值契约化与 PR 拆分（先做 G07.2）。

**现状**：`sql/quality/*.sql` 12 项检查（含 bronze 重复率观测），`QualityChecks` 注册表，`ops.dq_results` 存 observed / threshold / 证据 / run_id / snapshot_id；ERROR → 作业 FAILED，WARN 记录；`--inject-faults` 稳定注入重复单 + 负金额。

**不做会怎样**：这些固定检查发现不了「上游悄悄少了一半」这类问题；没有趋势和告警路由，靠人盯看板。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G07.1 | 数据契约 | 与上游约定 schema + 质量阈值，入湖前校验；沿用 `SqlResourcesTest` 守卫模板登记的思路 | 上游字段/阈值变更需双方确认，破坏性变更被拒 | G01.3 | 3–5 |
| G07.2 | 检查项扩展 | 在现有 12 项基础上补跨源行数/金额对账、引用完整性与更细的分布异常检测（SQL 继续外置到 `sql/quality/`） | 上游数据少一半能被对账检查发现并留证据 | G01.2 | 5–8 |
| G07.3 | 质量趋势 | 基于 `ops.dq_results` 的 snapshot 序列做趋势与看板 | 能看某检查项过去 30 天的 observed 曲线 | — | 3–5 |
| G07.4 | 告警路由 + 阻断 | ERROR 按责任人路由告警并阻断下游（与 G02.3 对接） | 注入脏数据后责任人收到告警、下游 DAG 不运行 | G02.1 | 2–4 |

#### G08 — 成本治理（FinOps）

**现状**：有查询配额（并发 + 频率，429 / LISTEN 唤醒），但没有成本归属；`../../bin/storage-lifecycle.sh` 提供 bucket lifecycle 模板；`maintain` 有 `remove_orphan_files`。

**不做会怎样**：规模上来后算不清谁花了钱，无法治理，也无法给业务做成本归因。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G08.1 | 成本标签 | 按 team / job / 账号打标签，复用 `batch_runs.run_id` 与审计 `actor` | 每条 Spark 作业和 Trino 查询都能归到责任团队 | — | 3–5 |
| G08.2 | 用量采集 | 采集 Spark executor 时长、对象存储用量、Trino query stats，进 Prometheus | Grafana 有按团队/作业的成本视图 | G08.1 | 5–8 |
| G08.3 | showback / chargeback | 出月度报表与异常告警 | 能按团队出月度成本报表，异常能定位到具体查询/作业 | G08.2 | 3–5 |
| G08.4 | 冷热分层 | 复用 `../../bin/storage-lifecycle.sh`，把旧数据迁低频存储；与 retention / RPO 策略对齐 | 冷数据自动归档，热数据查询不受影响，成本下降可量化 | G03.3 | 3–5 |
| G08.5 | 成本型限流 | 把现有并发/频率配额扩展到「单查询成本上限」 | 超成本阈值的查询被拒或降级，返回明确提示 | G08.2 | 3–5 |

#### G09 — 查询性能深化

**现状**：隐藏分区裁剪（`../../sql/adhoc/03_partition_pruning.sql` 有 EXPLAIN 对比）、CoW、`rewrite_data_files` / `rewrite_manifests`、`IcebergTableMetrics` 采文件大小。

**不做会怎样**：表变大后即席查询延迟和成本明显上升，且没有定位手段。

| # | 子任务 | 做什么 | 验收信号（Done 定义） | 依赖 | 估时 |
|---|---|---|---|---|---|
| G09.1 | 统计信息 | 定期 `ANALYZE TABLE` 喂 CBO，可挂到 `maintain` 或独立作业 | 大表 EXPLAIN 显示基于统计的 plan；核心查询 P95 有前后对比 | — | 2–4 |
| G09.2 | 物化视图 / 预聚合 | 高频聚合走 gold 预聚合表或物化视图，语义层口径不变 | 核心报表命中预聚合，延迟下降且口径与语义层一致 | G09.1 | 5–8 |
| G09.3 | 数据聚类 | 对大表做 Z-order / clustering，配合小文件治理 | 按常用过滤维度的扫描量下降 | G09.1 | 3–5 |
| G09.4 | 结果缓存 | 评估查询结果缓存（注意失效与权限边界） | 重复查询命中缓存；权限变更后缓存不会泄露 | G04.2 | 3–5 |
| G09.5 | 慢查询基线 | 建立慢查询日志 + EXPLAIN 分析流程（复用 `03_partition_pruning.sql`） | 核心报表有 P95 基线与目标；一次慢查询能在约定时间内定位根因 | G08.2 | 2–3 |

---

### 3.3 P2（按需触发，拆到可验收粒度）

| 编号 | 主题 / 触发条件 | 子任务（最小可验收） | 验收信号 | 估时 |
|---|---|---|---|---|
| G10 | 流批一体 — 出现近实时需求时 | ① 引入 Flink / Spark Streaming 写实时 ODS；② 批流口径统一走 `SemanticCatalog`；③ 实时链路的 DQ 与血缘纳入 G06/G07 | 实时 ODS 与批处理同一指标口径；延迟满足业务 SLA | 8–15 |
| G11 | 建模深化 — 业务复杂度上升时 | ① 维度建模 + SCD Type 2；② data mart 层；③ canonical metric layer（dbt semantic layer / Cube）与现有 SemanticCatalog 对齐 | 历史口径可追溯（SCD2）；同一指标在批/流/BI 三处一致 | 8–15 |
| G12 | 多租户 — 多业务线共平台时 | ① 租户隔离（湖表 / schema / catalog 级）；② 资源池隔离；③ 成本归属（依赖 G08.1） | A 租户无法读到 B 租户数据；资源与成本可隔离核算 | 8–15 |
| G13 | 数据开发工程化 — 多人协作改口径时 | ① dev/staging/prod 环境隔离；② dbt / data diff；③ 契约测试 + feature branch 临时数据环境 | 改口径可回归验证；PR 能自动给出数据 diff | 5–10 |

---

### 3.4 复用清单（补 gap 时不要重造的东西）

| demo 已有 | 对应 gap | 复用方式 |
|---|---|---|
| 隐藏分区 `days(event_time)` + 按事件时间路由 | G01 | 接入真实数据后继续用它处理迟到，不要改成按落地日期分区 |
| DWD 的 `MERGE` + `row_number()` 去重 | G01.5 | bronze 允许重复的前提下由它收敛；补的是可观测性，不是重写去重 |
| `run_id` 溯源 + `ops.batch_runs` 跨引擎归档 | G01.6, G02.4, G08.1 | 回填、幂等、成本标签都挂在这个键上 |
| `Idempotency-Key` + `lake-<job>-<date>` | G02.4 | 调度器与回填继续用同一套幂等契约 |
| `external` 模式 fail closed + 脱敏视图双层 | G04.1–G04.3 | 方向正确，只需从「演示可绕」收紧到「默认拒绝」 |
| 审计 `event_id` / `actor` / 字段模型 / `sql_fp` / `legal_hold` | G04.7 | 事件结构、共享库 `lake_audit.events`、哈希链与分页已落地；防篡改后半补外部锚点 / WORM / KMS 签名，不要重造表与字段模型 |
| `SqlGuard` 只读白名单 + 429 配额 | G04, G08.5 | 限流与只读的骨架已有，扩展成本维度而非另起一套 |
| `ops.dq_results` 的 observed/threshold/证据模型 | G07.2, G07.3 | 新检查继续沿用「越大越差」约定，Java 侧零比较逻辑 |
| `bronze.source_dt` + 入湖账 `bronze_source_dt_accounting.sql` | G01.5, G01.7 | 按投递日给行数 / 批次数 / 最后 `run_id`，重投不冒充业务量；日历的 ODS 格直接用这一份定义 |
| `ops.data_readiness` 时间序列 + `readiness` 作业 | G02.2, G01.7 | 加 `check_kind` 区分「调度闸门」与「落地库存」，同一张表两种用途；不要为进度另建一张会漂移的表 |
| `@lineage` 声明 + `ops.lineage_runs` | G06.1, G06.2 | 声明式作为自动解析的校验基线，不要删 |
| SQL 全外置 + `SqlResources` 模板登记 + 守卫单测 | G07.2 | 新增检查 SQL 登记后补 `SqlResourcesTest`，别在 Java 里手写 |

## 4. 实施顺序建议

不要一次全上。按「暴露真实问题 → 兜住底线 → 再规模化」的顺序，每阶段有明确出口（gate），没达到不进下一阶段：

1. **第一阶段 — 接真实数据 + 真实 DAG + 到达可见性**（G01.1–G01.7、G02.1–G02.3）
   - 顺序是先做 G01.1 / G01.3 / G01.6，再做 G01.2 的接口与失败语义；G01.4 / G01.5 等真实样本到了再定阈值与验收。
   - 哪怕先只读同步一条源。这一步会暴露造数掩盖的所有问题，是整个列表里信息量最大的一步。
   - **出口 gate**：一条真实源连续跑一周；一次 schema 变更 + 一次迟到数据按既定策略处理并告警；上游缺失时下游不产数，**并且能从那天的格子直接说出缺在哪一层**（G01.7）——靠翻日志才能定位的，不算通过。
2. **第二阶段 — 兜底线**（G03.1–G03.5、G04.1–G04.4、G04.7 后半）
   - 恢复演练、权限模型和审计防篡改。集中审计库（G04.8）与库内哈希链已落地，继续补外部锚点 / WORM / KMS 签名与密钥托管轮转（G04.4、G04.7）。
   - **出口 gate**：书面 RPO/RTO + 一次恢复演练记录；渗透测试中 analyst 读基础表明文被拒；配置里无明文密钥；重启/多实例后旧审计事件仍可查且不受 200 条限制（共享库已满足），并且审计链有外部锚点、超级用户不能静默重算。
3. **第三阶段 — 规模化治理**（G05、G06、G07，含与 G02/G04 的联动项）
   - 表数、指标数上来后再上真目录和自动血缘；过早引入反而比维护 Java 常量更重。
   - **出口 gate**：新表免改 Java 即进目录；字段改名能列出影响面；上游数据腰斩被对账发现并阻断下游。
4. **第四阶段 — 成本与性能**（G08、G09）
   - 规模/延迟成为瓶颈时做。
   - **出口 gate**：按团队出月度成本报表；核心报表有 P95 基线与目标，慢查询定位流程跑通一次。
5. **按需**：G10–G13 由具体需求触发，不作为通用基线；G01.6 / G02.4（回填隔离）可在第一阶段提前做，因为它直接影响日常运行安全。

## 5. 明确不作为 gap

- 具体业务指标 / 看板：demo 用 GMV / 净收入做教学，业务方要什么指标属于业务层，不是平台 gap。
- 前端 UI 的丰富度：控制台是演示与运维入口，不是完整 BI 产品。
  **但边界要划清**：平台自身的可观测性——某天到没到、处理到哪层、哪天该到没到（G01.7）——是平台能力，
  不是业务看板。「不做 BI」推不出「可以不看数据到没到」；恰恰相反，缺了它，所有数据事故的第一现场
  （上游少投、投了没处理）只能靠翻日志复现。
- 把 demo 的造数逻辑换成「更真实的假数据」并伪装成上游：这不解决 G01，别用这种方式自我安慰。
  显式标记、生产配置拒绝的契约夹具只用于验接口与失败语义，不算「接入完成」。
- 单纯追版本升级（Spark / Iceberg / Spring Boot）：demo 的版本矩阵已经过验证，升级是独立维护议题。

## 6. 一句话总结

> demo 证明了「湖仓脚手架可以正确搭」；生产还差的是「接真实数据、能故障恢复、权限合规闭环（含集中审计）、
> 能看见数据到没到 / 处理到哪层（G01.7）、规模化的元数据与成本治理」。按 G01 → G02 → G03/G04 → G05/G06/G07 → G08/G09 推进，G10–G13 按需触发。
