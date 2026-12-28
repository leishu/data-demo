# G04_DESIGN — 权限、安全与合规的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §G04「权限、安全与合规的细化」的配套设计稿，回答「怎么实现、怎么验收」。
> 状态：设计稿（2026-12）。G04.1 / G04.2 / G04.4 / G04.8 属于第二阶段「兜底线」；G04.5 依赖 G06（元数据 / 目录），
> G04.6 依赖 G04.2，G04.7 依赖 G04.4 + G04.8。
> 与 G03 的关系：G03 定义「审计和状态丢了怎么恢复」，G04 定义「审计写在哪、谁能改、保留多久」；
> G04 复用现有 `event_id` / `actor` / `sql_fp` / `legal_hold` 模型，不另起一套运行模型。
> 与 G02 的关系：G02 的 `run_id` / `logical_date` / `failure_class` 是审计事件的关联键；DSAR 的导出与删除用 `run_id` 关联执行批次。
>
> 一句话：**认证交给 IdP，接口授权留在服务，数据权限必须在引擎；审计先集中再防篡改，密钥只放引用，PII 未分类默认拒绝。**

## 1. 结论

G04 的落点不是「再加一个登录页」或「把 `rules.json` 写得更长」，而是先把**信任边界**画清楚，
再为每条边界定义「谁负责、拒绝时是什么行为、怎么证明它真的拒绝了」。

- **认证、接口授权、引擎授权、脱敏、审计是五件事，不能互相替代。**
  `QUERY` / `AUDITOR` 是 lake-service 的接口角色，不是数据权限；用户能调 `/api/query`，不等于他应该看到基础表明文。
  真正的数据权限必须在 Trino（或 Ranger / OPA）里，按真实用户求值，而不是按服务账号求值。
- **身份必须传到引擎。** 当前 `lake-service` 的两个 Trino 池（`trinoDataSource` / `internalTrinoDataSource`）
  都用 `platform.trino.user` 建连（本地默认 `demo`，security profile 下配置为 `lake_service`），Trino 只能看到这个服务账号。只要不解决这一点，
  行级过滤、列掩码、按用户域的授权都只是「对服务账号生效」，对最终用户没有意义。
  G04.2 的核心不是多写几条规则，而是把 `actor` 以可信方式传到 Trino
  （`sessionUser` / 每用户 token 交换；`SET SESSION AUTHORIZATION` 只作 POC，不作主路径，见 §3.2.2–§3.2.3）。
- **默认拒绝，不是默认放行。** 分析角色不授基础表 `SELECT`；未分类的新表默认不可读；
  服务账号只读视图与聚合表；`AUDITOR` 明文采样走独立 principal，不再给通用查询账号开基础表后门。
- **审计先集中，再谈防篡改。** 最小版已落地：审计事件写共享 `lake_audit.events`（事实源），
  `../../logs/audit.log` 与每实例 200 条 `AuditBuffer` 只作兜底与降级读；应用账号 `lake_audit_app` 只有
  `INSERT` / `SELECT`，全字段哈希链与 `bin/audit-verify.sh` 可检出库内改动，保留期清理走 `audit-retention`。
  **尚未做**：外部锚点、WORM / 对象锁与 KMS 签名（G04.7 后半）——拥有超级用户仍可重算整条链，
  因此当前不能对外宣称「防篡改」。
- **密钥只放引用，不落配置、不进镜像、不进日志。** `shared-secret`、S3 / HMS / Trino 凭据、
  `LAKE_AUDIT_KEY` 都由 Vault / KMS / Secret Manager 托管；轮转要有双密钥重叠窗口，
  不能靠「改代码 + 重启全集群」。
- **PII 发现是策略生成问题，不是再抄一份 Java 常量。** `MaskingCatalog` 是人工基线，
  新表 / 新列的发现结果要能自动生成掩码视图或列掩码，并保持「未分类默认拒绝」。
- **DSAR 是跨层删除 + 证据链，不是一条 `DELETE`。** 删除权要覆盖 bronze / silver / gold、
  Iceberg 快照与孤儿文件、查询原文保险箱、备份保留例外；每一步都要有审批、审计和可导出的证据。
- **修掉现有文档矛盾。** [SECURITY.md](../SECURITY.md) §4 与 §5 对 analyst 直连基础表的结论相反，以 §4、
  `../../infra/trino/auth/rules.json` 和本设计为准：**拒绝**。差异清单见 §2.3，漂移守卫见 §6。

### 1.1 五种能力不要混

| 能力 | 回答的问题 | 失败时的正确行为 | 现有锚点 |
|---|---|---|---|
| 认证（IdP / OIDC） | 「你是谁」 | 401，且不透露账号是否存在 | `external` 模式 + `X-Auth-Shared-Secret`；网关 / oauth2-proxy |
| 接口授权 | 「这个角色能调哪个 API」 | 403 + `auth.denied` 审计 | `ApiAuthWebFilter` 的路径 → 角色映射 |
| 引擎授权（含行级） | 「能读哪张表、哪一行、哪一列」 | Trino `Access Denied`；服务侧映射为 `QUERY_SQL_FAILED`（400，带 `sqlState` / `errorCode`） | `rules.json` 表规则 / Ranger / OPA |
| 脱敏与最小化 | 「即使能读，能看见什么值」 | 返回掩码值或哈希，不是报错 | `*_masked` / `*_restricted` 视图 + `columns[].mask` |
| 审计与合规 | 「谁在何时做了什么，能否证明没被改」 | 写失败要显式告警，不能静默降级 | `AuditService` → `lake_audit.events`（G04.8） |

> 典型错误是拿上一层替代下一层：用「登录成功」证明「数据权限对」，用「视图脱敏」证明
> 「基础表不可读」，用「审计日志有记录」证明「日志没被改」。本设计每一节都只回答一层。

### 1.2 职责边界（实现时不要越界）

| 层 | 负责 | 不负责 |
|---|---|---|
| IdP / 网关 / oauth2-proxy | 登录、MFA、组 / 角色声明、剥离客户端自带的身份头、TLS 终止 | lake-service 的角色语义、Trino 表权限 |
| `lake-service` | 接口授权、会话无状态、把 `actor` 传给引擎、配额、审计事件、脱敏视图补建 | 通用数据权限求值、IdP 用户管理、密钥托管 |
| Trino / Ranger / OPA | 表 / 列 / 行级授权、`current_user` 求值、拒绝并留引擎审计 | 业务口径、令牌签发、DSAR 流程编排 |
| Spark / Iceberg | 写入侧最小权限、DSAR 的物理删除与快照过期、PII 扫描作业 | 在线鉴权、用户会话 |
| 业务 / 合规 / 安全 | 数据分级标准、DSAR SLA、保留期、审计签字、渗透测试验收 | 具体命令与配置 |

**「引擎授权」不能由 lake-service 代劳。** 只要用户还能拿自己的凭据直连 Trino（BI 工具、`trino` CLI、
Notebook），服务侧的 `SqlGuard` 就只是「其中一条入口的守卫」。反过来，引擎规则也不能替代服务侧的路径授权：
Trino 不知道 `/api/batch/run` 该不该给 `viewer`。

### 1.3 主体（principal）矩阵

先把「谁」列全，后面的每一项设计都只调整这张表，不新增平行概念。

| 主体 | 谁在用 | 允许 | 禁止 | 现状 |
|---|---|---|---|---|
| 人类用户（`alice`） | 控制台 / BI / CLI，经 IdP | 按角色读视图、聚合表、自己的行 | 直连基础表明文、DDL、跨域行 | 有接口角色；引擎侧尚未按人求值 |
| `lake_query`（拟拆） | `/api/query`、`/api/tables` | 视图 + gold + `GRANT_SELECT` | 基础表 `SELECT`、DDL | 现在是 `lake_service` 单账号 |
| `lake_internal`（拟拆） | 运行历史 / 治理目录轮询 | 只读 `ops.*` / `information_schema` | 用户 SQL、业务表明文 | 现在也是 `lake_service` |
| `lake_auditor`（拟拆） | `AUDITOR` 明文采样、合规核查 | 基础表 `SELECT`（仅采样路径） | `/api/query` 通用查询 | 现在不存在；靠给 `lake_service` 开 SELECT 演示（生产默认不开） |
| `lake_policy`（拟增） | 行过滤 / 掩码表达式的子查询权限检查 | 只读策略表（如 `ops.merchant_scope`） | 登录、用户 SQL、业务表 | 现在不存在；是 Trino 侧 `filter_environment` 求值身份，**不是 lake-service 的 JDBC 账号** |
| `lake_pii_scan`（拟增） | `PiiDiscoveryJob` 扫描列名/值模式/血缘 | 只读扫描所需基础表 + `information_schema` / 目录 | 登录、用户 SQL、写入；不得用于 `/api/query` | 现在不存在；不能复用 `lake_query` 或 `lake_policy` |
| `etl` / 视图 owner | Spark 写入、`LakeViewDdl` 建视图 | 读写湖表、建/替换视图 | 读取审计原文、改审计表 | 已有（`rules.json`） |
| `auditor`（引擎侧） | 合规人员直连 Trino | 基础表明文只读（可选） | 写、DDL、改审计 | 已有（`rules.json`） |
| 批作业 | `spark-batch` / 调度器 | 按作业最小权限写目标表 | 读查询原文、改历史审计 | 与 `etl` 共用，未按作业细分 |

Trino 侧的真实用户还必须有**组/角色声明**：IdP / LDAP / OIDC 的 group claim 映射到 `lake-analyst` / `lake-viewer`
等 Trino 组，`rules.json` 用 group（或 system-level file AC 的 role）匹配而不是把 `analyst` 当用户名；否则
`current_user = alice` 时现有 `user: analyst` 规则不会命中，把用户冒充成 `analyst` 又会丢失按人过滤。
映射与 POC 见 §3.2.2 / §3.2.4。

> 生产上线后，`lake_service` 这个名字应退出历史：一个账号同时服务「用户 SQL」「后台轮询」「审计明文采样」
> 三件互斥的事，本身就是权限模型缺陷。拆分见 §3.3。

## 2. 现状与缺口（代码锚点）

| 子任务 | 已有 | 缺口 |
|---|---|---|
| G04.1 认证切 IdP / OIDC | `ApiAuthWebFilter` 的 `external` 模式：校验 `X-Auth-Shared-Secret`，读 `X-Forwarded-User` / `X-Auth-Request-User` / `X-Forwarded-Roles`（允许列表过滤、未知角色丢弃并审计），密钥或用户缺失即拒绝；`TrustedProxyCatalog` + `ClientIdentity` 按 `lake.security.trusted-proxies` 解析真实客户端地址；`AuthAttemptGuard` 已扩为「账号 + IP」与「IP」两维滑动窗口并接入 `local` 与 `external`（`local` 账号+IP；`external` 认证前无可信账号，错误密钥 / 身份头 / 未知角色按 IP 计数）；`ApiPrincipal(name, roles)` | 网关剥离清单目前是 `infra/gateway` 文档 + nginx 示例，没有可执行的「剥离客户端身份头」校验；`shared-secret` 是静态长口令，`X-Auth-Signature` / `X-Auth-Timestamp` 加固档未实现；限速计数在进程内存、多实例不共享；多跳代理链未实跑 |
| G04.2 引擎授权 + 行级 | Trino LDAP 模板、`rules.json` 表级授权 + `columns[].mask`、`*_masked` / `*_restricted` 视图、`MaskingCatalog` 单一事实源 | 服务到 Trino 是固定服务账号，引擎看不到真实用户；没有行级过滤；`analyst` 仍拿基础表 `GRANT_SELECT`；`gold_daily_revenue` 按人 / 商户无隔离 |
| G04.3 消除明文后门 | `rules.json` 明确 `analyst` / `viewer` 对基础表只有 `GRANT_SELECT`；`../SECURITY.md` §4 写清「生产默认不开」 | `AUDITOR` 采样路径与 `/api/query` 共用 `lake_service`；一旦为演示开基础表 SELECT，`/api/query` 就能读明文；拆分没有代码边界 |
| G04.4 密钥管理 | `LAKE_AUDIT_KEY` 从环境变量注入（不进配置文件）；`query_text` 用 AES-256 且已有 `key_id` + 历史密钥环 | `platform.s3.access-key` / `platform.s3.secret-key` / `shared-secret` 仍是 properties 明文；`shared-secret` 没有轮转；密钥只来自环境变量，没有文件 / 托管服务引用 |
| G04.5 PII 自动发现与分级 | `MaskingCatalog`（`MASKED_COLUMNS` / `ROLE_SCOPED_COLUMNS` / `hasView`）、`Sensitivity`、`GovernanceCatalog` 的 owner / 域 / 敏感级别、`rules.json` 列掩码 | 全靠人工登记；新表 / 新列不会自动打标，也不会自动生成掩码视图；没有「未分类默认拒绝」的判定 |
| G04.6 数据主体权利（DSAR） | `RetentionJob` 按天删、`ops.retention_audit`、审计 `legal_hold`、Iceberg 行级 `DELETE` / `MERGE` 能力 | 没有按 `user_id` 定位的受理 / 导出 / 删除流程；没有跨 bronze / silver / gold 的一致删除；快照与孤儿文件仍留副本 |
| G04.7 审计防篡改 | `lake_audit.events` 已落库；`lake_audit_app` 只有 `INSERT` / `SELECT`（`../../infra/postgres/audit_roles.sql`）；全字段 canonical SHA-256 哈希链（`AuditChainService`）+ `GET /api/audit/verify` + `../../bin/audit-verify.sh`；`audit-retention` 先写 `audit.purged` 再删并保持链对齐 | **仍缺外部锚点 / WORM / KMS 签名与 `AuditAnchorJob`**：库内改动能被 `lake_audit_app` 权限与哈希链发现，但超级用户可重算整条链；本机 `logs/audit.log` 也可被本机账号改写 |
| G04.8 集中审计库 | `AuditService.record` 返回 `event_id`；`AuditEventWriter` 自建有界队列异步批量写 `lake_audit.events`（高价值事件同步等待上限 200ms，失败计数并让 `audit` 健康检查降级）；`GET /api/audit` keyset 分页查库（`limit<=500`、`nextCursor`、UTC 日范围上限 90 天、`actor` / `event` 等过滤、`source=buffer` / `degraded=true` 降级最近 200 条）；查询记 `audit.read` | 最小闭环已落地（2026-12-16）；剩余为长期归档到对象锁桶与外部锚点，归 G04.7 后半 |

### 2.1 现有身份面（读代码能确认的事实）

- `ApiAuthWebFilter` 定义的路径 → 角色映射：`QUERY` 查表 / 跑 SQL；`AUDITOR` 另可读查询原文与明文采样；
  `BATCH` 触发作业；`OPS` 管 actuator 写操作；静态页面与健康检查公开（否则探针和登录页会 401）。
- `external` 模式**只**信任 `X-Auth-Shared-Secret` 通过的请求；身份头别名
  `X-Forwarded-User` / `X-Auth-Request-User` 取第一个非空；`X-Forwarded-Roles` 逗号分隔、去重。
  角色为空 = 没有角色，不是「默认 QUERY」。
- 服务**无会话**：登录成功后前端把凭据放在每个请求上；`AuthController` 的两个登录端点自己解析凭据，
  不经过过滤器的 challenge（否则浏览器会弹原生 Basic 框）。
- `LakeConfiguration` 建两个 Trino 池：用户查询池 `trinoDataSource` 与内部轮询池 `internalTrinoDataSource`，
  都用 `platformConfig.trinoUser()`（默认 `demo`）；两者都 `readOnly(true)`、固定 `timezone=UTC`。
- `ClientIdentity` + `TrustedProxyCatalog`：只有直连方命中 `lake.security.trusted-proxies` 时才解析
  `Forwarded` / `X-Forwarded-For`（取最右侧非可信跳）；默认空列表不信任任何代理，回退 socket 地址并标
  `client_ip_source=socket`。
- `AuditService.record(event, actor, fields)` 生成 UUID 作为 `event_id`，把字段 `sanitize` 后
  写 `AUDIT` logger（`../../logs/audit.log`）与 `AuditBuffer`（降级读），并经 `AuditEventWriter` 入队写
  `lake_audit.events`（事实源）；高价值事件同步等待写入结果（默认 200ms，失败降级但不失败业务请求），
  普通事件异步批量写；SQL 只留 `fingerprint`（SHA-256 前 8 字节）。
- `LakeProperties.Audit` 的现状：`sqlCaptureEnabled=false`、`redact=true`、`key` / `keyId` / `keys`
  来自环境变量；`query_text` 的过期清理由 `AuditTextStore.purge`（`BatchJobService` 调用）处理；
  审计事件的保留期清理由 `spark-batch` 的 `audit-retention` 作业执行（默认 dry-run，`--execute` 必带
  `--approval`，先写 `audit.purged` 再删，`legal_hold=true` 保留，输出供链校验对齐）。

### 2.2 现有可绕路径（威胁模型，按优先级）

| # | 路径 | 后果 | 归属 |
|---|---|---|---|
| T1 | `/api/query` 用 `lake_service` 执行任意只读 SQL | 拿到 `QUERY` 角色 = 拿到服务账号在引擎里的全部权限；为 AUDITOR 演示开基础表 SELECT 后，明文对所有人开放 | G04.2 + G04.3 |
| T2 | 客户端自带 `X-Forwarded-User: admin` / `X-Forwarded-Roles: OPS` | 若网关不剥离，直接自封管理员；`shared-secret` 泄露则全量伪造 | G04.1 + G04.4 |
| T3 | 外部模式下未配可信代理（或直连绕过网关）时，客户端地址退化为 socket / 网关 IP | 审计 / 访问日志的 `client_ip` 归因失真；错误 `shared-secret` 已按 IP 接入 `AuthAttemptGuard` 限速，但计数只在单实例进程内存、多实例不共享，且 `external` 认证前没有可信账号维度（仅 IP 桶）；查询配额本身已按 `actor` 分桶，不受影响 | G04.1（可信代理链路） |
| T4 | 超级用户直改 `lake_audit.events` 并重算整条哈希链，或本机账号改写 `../../logs/audit.log` | 缺少外部锚点 / WORM / KMS 签名时，库内篡改可被链校验检出但可被超级用户整体重算；本机文件只是兜底 | G04.7 后半 |
| T5 | 行级无隔离 | `merchant_id` 明文（analyst 档）意味着 A 商户能看到 B 商户明细 | G04.2 |
| T6 | 授权靠命名正则（`analyst` 命中 `.*_masked`） | 只要新建一张 `*_masked` 表就被当成「已脱敏」放行；未分类的新列没有掩码 | G04.5 |
| T7 | `retention` 按天删，但快照 / 孤儿文件 / 备份仍留 PII | 「已删除」只对当前快照成立，DSAR 无法举证 | G04.6 + G03.3 |
| T8 | properties 里的 S3 / shared-secret 明文进镜像、进备份、进 `ps` | 凭据泄露面扩大；轮转要改配置并重启 | G04.4 |

### 2.3 文档矛盾与需要一起改的口径

1. **`../SECURITY.md` §4 vs §5**：§4 说 analyst 直连基础表被拒（与 `rules.json` 的 `GRANT_SELECT` 一致），
   §5 的验证命令却标「放行」。以 §4 为准；§5 改「拒绝」，并补 `analyst` 走 `*_masked` 的对照。
2. **`../SECURITY.md` §4 的「AUDITOR 需要给 `lake_service` 基础表 SELECT」**：这是 demo 取舍，
   不能写进生产配置。G04.3 之后改为独立 principal；文档要同步成「默认拒绝 + 独立采样账号」。
3. **`../../AGENTS.md` / `PRODUCTION_GAP.md` 里的 `external` 模式容易被读成「认证已解决」**：准确说法是
   「有 fail-closed 的网关信任模型」，还缺 G04.1 的头剥离校验与 G04.4 的密钥轮转。
4. **`GET /api/audit` 的语义**：G04.8 已落地，默认分页查共享 `lake_audit.events`（keyset 游标、`limit<=500`、
   UTC 日范围上限 90 天、按 `actor` / `event` 等过滤）；仅当审计库不可用时降级为读本实例 `AuditBuffer`
   最近 200 条并返回 `source=buffer` / `degraded=true`，前端显示降级标识。接口文档与前端口径已同步；
   剩余边界是外部锚点 / WORM / KMS 签名（见 G04.7）。

## 3. 逐项设计

### 3.1 G04.1 认证切 IdP / OIDC

#### 3.1.1 目标与不变量

目标不是「实现一个登录框」，而是让 lake-service **只做授权、不签发身份**，并且**无法被绕过网关直接调用**。

四条不变量：

1. 身份只来自 IdP（经网关），服务不自己校验口令、不存会话、不签发 token。
2. 没有可信网关凭据的请求一律 401，**不区分**「用户不存在」和「密钥错误」。
3. 角色由网关按 IdP 组映射后下发，服务侧再做一次**允许列表**校验；不认识的组不产生角色。
4. 客户端自带的 `X-Forwarded-*` / `X-Auth-Request-*` 在网关入口必须被**先删除再重写**，
   不能「有就覆盖、没有就透传」。

#### 3.1.2 网关 → 服务头契约

| 头 | 方向 | 语义 | 服务侧处理 |
|---|---|---|---|
| `X-Auth-Shared-Secret` | 网关 → 服务 | 网关身份证明（从密钥管理取，轮转见 §3.4） | 常量时间比较；失败 401 + `auth.denied` |
| `X-Forwarded-User` | 网关 → 服务 | 规范用户名（IdP `sub` 或 `preferred_username`） | 非空、长度上限、字符集白名单；同时作为审计 `actor` |
| `X-Auth-Request-User` | 网关 → 服务 | oauth2-proxy 的别名 | 仅当 `X-Forwarded-User` 为空时使用；两者都空 = 未认证 |
| `X-Forwarded-Roles` | 网关 → 服务 | 逗号分隔的 lake 角色（`QUERY` / `ANALYST` / `AUDITOR` / `BATCH` / `OPS`） | 去空白、去重、只保留允许列表内的值；空 = 无角色 |
| `Forwarded` / `X-Forwarded-For` | 代理链 | 客户端真实地址 | 仅当直连方在 `trusted-proxies` 内才解析（§3.1.5） |
| `X-Request-Id` | 网关 → 服务 | 全链路 traceId | 已有 `RequestIdFilter`；缺失时服务自己生成 |
| `X-Auth-Signature` | 网关 → 服务（加固档，见 §3.1.4） | `HMAC-SHA256(user, roles, timestamp, method, path)` | 常量时间比较；失败 401 + `auth.denied` |
| `X-Auth-Timestamp` | 网关 → 服务（加固档，见 §3.1.4） | ISO-8601 UTC 或 epoch 秒 | ±60s 窗口校验；越窗/重放 401 |

**角色映射的唯一事实源在网关**（IdP group → lake role），服务侧只保留允许列表与「哪些路径要哪些角色」。
把映射写进服务会得到两份会漂移的权限表；写在网关则换 IdP 不用改代码。
同一份 IdP group 还要映射成 Trino 组（例如 `lake-analyst` / `lake-viewer`），由 Trino 的 LDAP/OIDC
`group` 声明或 OPA/Ranger 输入使用；服务下发的 `X-Forwarded-Roles` 只是接口角色，不能替代 Trino 组。

#### 3.1.3 网关必须做的三件事（写进部署验收，不靠口头约定）

1. **剥离**：对入站请求删除 `X-Forwarded-User` / `X-Auth-Request-User` / `X-Forwarded-Roles` /
   `X-Auth-Shared-Secret` / `X-Auth-Signature` / `X-Auth-Timestamp` / `Forwarded` / `X-Forwarded-For`，再写入自己计算的值。
2. **认证**：未登录请求在网关就 302 / 401，不把匿名请求转发给服务；服务侧的 401 是**第二道**兜底。
3. **授权声明**：按 IdP 组算出角色集合；`OPS` / `BATCH` 不给普通组，单独命名组 + 审计告警。

服务侧再加一条**语义校验**：`X-Forwarded-Roles` 里出现允许列表之外的值 → 丢弃该值并记
`auth.denied`（`reason=unknown-role`），不要 500，也不要静默当管理员。

#### 3.1.4 防伪造：共享密钥不够时加签

静态 `shared-secret` 能挡住「直接访问服务」，但挡不住「密钥泄露后伪造任意用户」。按环境分两档：

| 档位 | 机制 | 适用 | 成本 |
|---|---|---|---|
| 基线 | 长随机 `shared-secret`（≥32 字节）+ 仅内网监听 + mTLS | demo / 单集群 | 低 |
| 加固 | 网关对 `user, roles, timestamp, method, path` 做 HMAC-SHA256，头 `X-Auth-Signature` + `X-Auth-Timestamp`，服务校验 ±60s 与重放缓存（多实例用共享缓存/Postgres 唯一键表，不能用进程内缓存） | 多租户 / 合规 | 中 |
| 目标 | 服务直接做 OIDC resource server：JWT + JWKS + `aud` / `iss` / `exp` 校验，网关只透传 | 无网关或网关不做认证时 | 中 |

**不选「服务自己解析 IdP cookie」**：cookie 域、CSRF、登出、MFA 都会变成服务要维护的登录系统。

签名头 `X-Auth-Signature` / `X-Auth-Timestamp` 已纳入 §3.1.2 头契约与 §3.1.3 剥离清单；
`lake.security.external.signature-required=false` 时仍可只用基线，但生产合规环境应打开。

#### 3.1.5 可信代理、真实客户端与限流归属

现状（§5.1.1 已落地）：`ClientIdentity` + `TrustedProxyCatalog` 只在直连方命中
`lake.security.trusted-proxies` 时解析 `Forwarded` / `X-Forwarded-For`，取**最右侧非可信跳**；
未配置可信代理或直连方不在白名单时回退 socket 地址并标 `client_ip_source=socket`。
`QueryQuotaService` 的配额按 `actor` 分桶（`ApiAuthWebFilter` 注释：查询配额按账号分桶），
不受客户端 IP 归属影响。
`AuthAttemptGuard` 已扩为按「账号 + IP」与「IP」两维滑动窗口（任一超限即 429），`local` 与 `external`
都接入：`local` 凭据失败按账号 + IP；`external` 认证前没有可信账号，错误 `shared-secret` /
缺失或非法身份头 / 未知角色只按 IP 计数（不建账号桶，避免一个 IP 失败锁死其他 IP）。
计数在进程内存中，重启即清空、多实例不共享。

设计口径（已按上项落地，剩余边界见 §5.1.1）：

- 配置 `lake.security.trusted-proxies`（CIDR 列表，默认空 = 不信任任何代理）。
- `ClientIdentity` 只在「直连方 ∈ trusted-proxies」时解析 `Forwarded` / `X-Forwarded-For`，
  取**最右侧非可信跳**作为客户端地址；解析失败回退 socket 地址，并在审计里标 `client_ip_source=socket`。
- 配额键保持 `actor`（现状），不改成 IP；未认证请求（401 / 429 计数）才用 IP。
- `AuthAttemptGuard`：
  - `local`：按「账号 + IP」，并保留 IP 维度；
  - `external`：按 IP 限制错误 `shared-secret` 的尝试（否则网关密钥可被在线爆破），
    身份头 / 角色异常同样按 IP 计数。
  只按账号会让攻击者用随机用户名绕过，只按 IP 会让 NAT 后的正常用户互相锁死；两者取「任一超限即拒绝」。
- 审计字段同时记 `actor`、`client_ip`、`client_ip_source`、`gateway`（网关实例标识）。

#### 3.1.6 fail-closed 矩阵（验收按这张表逐行打勾）

| 请求状态 | 期望 | 审计 `reason` |
|---|---|---|
| 无 `X-Auth-Shared-Secret` | 401 | `missing-shared-secret` |
| 密钥错误 / 已轮转但未更新网关 | 401 | `bad-shared-secret` |
| 密钥正确、无用户头 | 401 | `missing-identity` |
| 用户头合法、角色为空 | 403（需要角色的路径） | `insufficient-role` |
| 角色含未知值、仅剩 `QUERY` | 按 `QUERY` 放行 + 告警 | `unknown-role` |
| 签名时间戳超窗 / 重放 | 401 | `stale-signature` / `replay` |
| 直连服务端口、伪装身份头 | 401 | `missing-shared-secret` |
| 网关未剥离客户端头，客户端自封 `OPS` | 网关部署验收失败（服务侧看到合法 secret + OPS，无法分辨来源；不能伪造服务侧 `spoofed-role` 审计） | —（由网关配置测试/渗透测试拦截） |

#### 3.1.7 验收

- 无密钥 / 无身份头 / 密钥错误 / 直连服务四种请求全部 401，且 `auth.denied` 事件可按 `reason` 聚合。
- 客户端伪造 `X-Forwarded-User: admin` + 合法密钥时，**最终 actor 是网关认证的用户**，不是 `admin`。
- 外部模式下两条不同用户的请求，配额计数互不影响（用两个假用户各打满一次验证）。
- `../SECURITY.md` 的 external 验证命令与实际行为一致（含 401/403 的区分）。

### 3.2 G04.2 引擎层授权 + 行级权限

#### 3.2.1 判定标准

G04.2 做完的标志不是「`rules.json` 里有 filter 字段」，而是下面四条同时成立：

1. Trino 的访问控制按**真实用户**求值（`current_user` = 登录人，不是 `lake_service`）。
2. 分析组用户（例如 `alice`）直连 `bronze_orders` / `silver_orders` 被引擎拒绝，走 `*_masked` 才成功。
3. 两个不同用户执行同一条 `SELECT`，返回的行集合按各自的数据域不同（行级过滤）。
4. 服务的审计事件同时记录 `actor`（接口身份）与 `engine_user`（引擎看到的身份），两者不一致时可告警。

> **前置门禁**：第 1、3 条依赖 §3.2.2 的 POC 结论。POC 没有通过前，§3.2.3 的 `ImpersonationExecutor`
> 细节和 §3.2.4 的行过滤规则都只是候选实现，不得作为 PR C 的验收依据。

#### 3.2.2 身份下推方案对比

| 方案 | 做法 | 优点 | 风险 / 前置 | 建议 |
|---|---|---|---|---|
| A. 每用户 token 交换 | 网关 / IdP 用 RFC 8693 换一个降权 token，服务拿它连 Trino（JWT / OAuth2 认证） | 引擎真正按人认证；无需「服务冒充」；可带用户组声明 | 需要 IdP 支持 token exchange；Trino 开 JWT / OAuth2；连接不能复用（每用户 token 不同） | **目标态**（G04.1 + G04.2 完成后） |
| B. `sessionUser` 冒充 | 服务用 `lake_query` 认证，**按请求创建连接**时设 `user=lake_query` + `sessionUser=<actor>`（连接级属性，不能借出后修改）。JDBC 476 把 `sessionUser` 落到协议头 `X-Trino-Original-User`，服务端走 impersonation 链路 | 改造小；若 impersonation 成立，访问控制按 target user 求值；审计能看到 impersonator 与 target | 需要 `impersonation` 规则（默认**不允许**冒充，且该规则在 system-level file AC 里）；连接不能从共享 Hikari 池借出（见 §3.2.3）；**POC 必须验证** `X-Trino-Original-User` 是否真的改变 `current_user`，以及是否保留被冒充用户的 Trino 组/角色声明 | **候选，待 POC 验证后定** |
| C. `SET SESSION AUTHORIZATION` | 每条用户 SQL 前执行 `SET SESSION AUTHORIZATION <actor>`，结束后 reset | 不依赖 JDBC 属性；可逐语句切换 | 池化连接状态泄漏风险最高；reset 失败必须销毁连接；异常路径容易漏 | 仅 POC / 只读排查，不作生产主路径 |

**选择（按 POC 门禁）**：B 只是近期候选，**不是已定方案**；A（每用户 token 交换）与 OPA/Ranger 是兜底路径。
顺序必须是：**先做 POC，再定稿本节与 §3.2.4 / §3.2.5**。

**开工前置 POC（未完成不得开始 PR C 的实现）**：

1. 两个 LDAP/OIDC 用户（`alice` / `bob`）→ 两个 group claim → 映射到 `lake-analyst` / `lake-viewer`；
2. 同一 `SELECT count(*) FROM iceberg.lake.silver_orders_masked`，两人返回行数必须按各自数据域不同；
3. 用 `user=lake_query` + `sessionUser=alice` 建连，验证 `SELECT current_user` 返回 `alice`，
   且 `Identity.getGroups()` / enabled roles 是 `alice` 的组而不是 `lake_query` 的组；
4. 同一连接路径下验证基础表 `SELECT` 拒绝、`columns[].mask` 与 `filter` 按谁求值、`SECURITY DEFINER` 视图是否旁路过滤（§3.2.5）；
5. 验证 `filter_environment.user = lake_policy` 对策略表的子查询权限（需要 `SELECT` 还是 `SELECT + GRANT_SELECT`）。

把 POC 的实际用户名 / 组名 / 返回行数 / Trino 版本写进本文件与 §8。若第 3 步不成立（`current_user` 不变，
或组声明丢失），**停止在 B 上堆规则**，直接转方案 A 或 OPA/Ranger；不得用静态用户名规则绕过。
**B 的实现不使用 `SET SESSION AUTHORIZATION`**（那是方案 C，只作 POC）；B 在连接创建时设置
Trino JDBC 的 `sessionUser` 属性，连接用完即关（§3.2.3）。

无论 A 还是 B，**内部轮询池必须保持服务账号**：运行历史、治理目录、健康检查不是「代表某个用户」，
把它们也冒充成用户会让审计噪音掩盖真实查询，也会让后台任务受用户权限影响。

#### 3.2.3 连接与会话隔离（B 方案的硬约束）

`HikariDataSource` 的连接属性是池级、不可按借出修改；`SET SESSION AUTHORIZATION` 又会把身份留在池化连接上。
因此 B 方案**不能复用 `trinoDataSource` 池**，也不把 `SET SESSION AUTHORIZATION` 当生产主路径：

- 用户查询路径由 `ImpersonationExecutor` 按请求创建**短生命周期** Trino JDBC 连接：
  `user=lake_query`（服务账号认证，凭据从 §3.4 取）、`sessionUser=<actor>`、`source=lake-service-impersonated`、`timezone=UTC`；
  执行完或抛异常都在 `finally` 关闭连接，不跨请求复用、不还池。
- 内部轮询池保持 `lake_internal`（`internalTrinoDataSource`），与用户查询完全分开；
  不用用户身份跑后台轮询。
- 并发由查询配额（`lake.query.max-concurrent-queries`）和独立的并发信号量限制
  （`lake.query.impersonation-max-connections`，默认 4）；按并发上限建连接，不按用户数建池/常驻连接。
- actor 来自网关身份头，必须先通过字符集白名单校验（`^[A-Za-z0-9._-]{1,64}$`），非法直接 400/401；
  actor 只作为连接属性传入，不拼进 SQL 字面量。
- 验证分两层，单测不假装能覆盖真实 Trino：
  - **单测 `ImpersonationExecutorTest`**（`bin/test.sh -pl lake-service` 可跑）：连接属性构造正确
    （`user` / `sessionUser` / `source` / `timezone`）、actor 白名单、异常路径必关连接（`finally` /
    try-with-resources）、并发信号量上限、审计同时写 `actor` 与 `engine_user`（用 mock 连接）。
    它不连接真实 Trino，无法证明 `current_user` 或行隔离。
  - **Trino 集成测试 / POC `TrinoIdentityPocTest`**（需真实 Trino security profile，不被默认
    `bin/test.sh -pl lake-service` 覆盖）：两个用户并发/交替查询，各自 `SELECT current_user` 得到自己；
    一个用户抛异常后下一个请求的 `current_user` 不是上一个用户；组/行过滤/视图按真实用户求值。
    通过 `bin/security-smoke.sh --trino` 或独立集成 profile 执行。
- 如果 POC 证明 `sessionUser` 无法保留 Trino 的组/角色声明（§3.2.4），停止在这条路径上硬拼规则，
  按 §3.2.2 切到方案 A（每用户 token 交换）或 OPA/Ranger；不能退回到静态用户名规则。
- 用户 SQL 仍然先过 `SqlGuard`（只读白名单）；冒充**不降低**服务侧守卫，两层都要过。

#### 3.2.4 `rules.json` 的目标形态

现状（见 `../../infra/trino/auth/rules.json`）：`analyst` / `viewer` 是按 demo 用户名写的规则，对基础表是
`GRANT_SELECT`（查视图所需，语义见下文），没有 `SELECT`；`gold_daily_revenue` 直接给 `analyst`；`lake_service`
对基础表也是 `GRANT_SELECT`。这只能算 demo 基线，不能作为生产模型：**PR C** 把 `lake_service` 拆成
`lake_query` / `lake_internal` / `lake_auditor`（连接与池见 §3.2.3、§3.3），下文的 `lake_query`
即现在的 `lake_service`，改名与拆分必须同一次提交完成，不能只改名不拆权限。

**先确认当前 AC 层级（仓库现状，别再写错）**：`../../infra/docker-compose.security.yml` 把
`infra/trino/auth/access-control.properties` 挂到 `/etc/trino/access-control.properties`，这是 **system-level**
的 `FileBasedSystemAccessControl`，不是 catalog 级。它支持 `user` / `group` / `role` 匹配、`filter`、
`columns[].mask` / `mask_environment` 以及顶层的 `impersonation` 规则。

- catalog 级 `FileBasedAccessControl` 是另一套：构造函数里有
  `checkArgument(!rules.hasRoleRules(), "File connector access control does not support role rules")`，
  写 `role` 会直接起不来，而且没有 `impersonation` 段。**本设计继续使用 system-level file AC**；
  将来若要降为 catalog 级，必须先删 `role` 并另找 impersonation 的落点。
- `role` 匹配走 `Identity.getEnabledRoles()`，依赖角色 provider / 默认角色或 `SET ROLE`；
  `group` 来自 IdP/LDAP 组声明。**目标规则优先用 `group`**，`role` 仅在确认 enabled roles 稳定后作为补充。
- `group` 规则成立的前提是 Trino 真拿到组声明：`../../infra/trino/auth/password-authenticator.properties` 与
  LDAP/OIDC 模板必须配置 group provider（IdP claim 或 LDAP group），否则 `alice` 的组集合为空、规则不命中。

**真实用户与角色必须分开**：`alice` / `bob` 是 `current_user`（登录人），`ANALYST` / `VIEWER` 是接口角色与 Trino 组。
IdP / LDAP / OIDC 必须把组声明传给 Trino（例如 `lake-analyst` / `lake-viewer`），`rules.json` 用 system-level
file AC 的 `group`（或受控的 `role`）字段匹配，**不要用 `"user": "analyst"` 这种把角色当用户名的写法**。
`ops.merchant_scope.trino_user = current_user` 才能按 alice/bob 区分；如果 B 方案的 `sessionUser` 不保留
被冒充用户的组声明，按 §3.2.2/§3.2.3 切到方案 A 或 OPA/Ranger，不能把 `current_user` 改成角色名来绕过。

这已经是「默认拒绝」的雏形，G04.2 在此基础上改四件事：

1. **加 impersonation 规则**（否则 B 方案会被 Trino 拒绝——没有 impersonation / principal 规则时默认不允许）：

```json
"impersonation": [
  { "original_user": "lake_query", "new_user": ".*" },
  { "original_user": ".*", "new_user": ".*", "allow": false }
]
```

2. **`lake_query` 只保留视图 / gold 权限**：基础表仅保留 `GRANT_SELECT`（查视图所需），**绝不加 `SELECT`**；
   `lake_auditor`（仅采样）单独给基础表 `SELECT`，并与 `/api/query` 的 principal 物理隔离（§3.3）。
3. **行级过滤**：`filter` 是布尔表达式（file AC 支持 `current_user`，官方示例 `"filter": "user = current_user"`），
   带子查询时用 `filter_environment.user` 指定做权限检查的 principal。**`filter` / `filter_environment` 是 table rule
   字段，`mask_environment` 不是**（见本节第 4 条）。

   **落点优先选视图，不选基础表**：如果给 `analyst` 的基础表规则加 `SELECT + filter`，
   就违背了第 2 条「analyst 不能直连基础表」（同一个 `SELECT` 权限既开过滤读又开直连）。
   基线做法是把过滤加在用户真正被授权查询的 `*_masked` / `*_restricted` 视图上：

```json
{
  "group": "lake-analyst",
  "catalog": "iceberg",
  "schema": "lake",
  "table": "silver_orders_masked",
  "privileges": ["SELECT"],
  "filter": "merchant_id IN (SELECT merchant_id FROM ops.merchant_scope WHERE trino_user = current_user)",
  "filter_environment": { "user": "lake_policy" }
}
```

   - 目标规则按 `group`（必要时补充 `role`）匹配：`lake-analyst` 是 IdP 组映射出来的 Trino 组；
     上面 `user: analyst` / `viewer` 的 demo 规则是迁移前现状，`AccessRulesTest` 要断言目标规则已经切到组，
     并按 **system-level** schema 校验（出现 `role` 时必须是 system-level；catalog 级出现 `role` 直接判失败）。
   - `filter` 是**静态规则文件里的表达式**，不是「每次查询调用策略服务」。策略数据放在
     `ops.merchant_scope` 时，改授权要写表；改表达式要改 `rules.json`。两者都比「发版」轻，但仍不是动态策略。
     跨 schema 子查询要求 `ops` 与 `lake` 在同一个 catalog（当前 `iceberg`）。
   - **子查询的边界**（必须写进实现备注与测试）：
     - 无缓存契约：Trino 不会为 `filter` 子查询缓存结果，`ops.merchant_scope` 每次引用都会被重新规划 / 求值，
       策略表必须小并带 `(trino_user)` 索引；规模上来后迁 OPA/Ranger。
     - 递归过滤会报错：`filter` 子查询直接或间接引用被过滤表本身时，Trino 报
       `INVALID_ROW_FILTER: Row filter for '...' is recursive`，规则设计要避免自引用。
     - 带 `filter` 的表会禁用 `UPDATE` / `MERGE` / `ALTER TABLE EXECUTE`；若将来对带过滤表做维护，需要 owner 路径。
   - 子查询的权限由 `filter_environment.user` 的 principal 检查。用**专用的 `lake_policy`**
     （不能被人登录、也不用于用户查询；它不是 lake-service 的 JDBC 账号，只出现在 Trino 规则/环境中），
     不要用 `lake_query` 或 `etl`：
     给 `lake_query` 授权策略表，等于让 `/api/query` 的用户能直接 `SELECT` 出完整商户映射；
     给 `etl` 授权则把批作业账号卷进在线策略求值。
     **注意**：子查询的权限检查走 `checkCanCreateViewWithSelectFromColumns` 语义，Trino 要求规则同时含
     `SELECT` 与 `GRANT_SELECT`；只给 `lake_policy` 授 `SELECT` 可能不足以让子查询通过。
     本节写成 `ops.merchant_scope` 需 `SELECT + GRANT_SELECT`（`GRANT_SELECT` 语义见下文），并以 POC 确认。
   - **`viewer` 的 `*_restricted` 视图里 `merchant_id` 已哈希**：过滤条件要和视图输出的列语义一致
     （比较哈希后的商户 ID，或改用别的可过滤列）。这是「先掩码、再过滤」的顺序问题，
     POC 必须验证 filter 与 mask 的求值顺序；不一致时宁可不给 viewer 行级能力，也不要给一个看似生效的假过滤。
   - 若 POC 证明 definer 视图会绕过过滤（§3.2.5），再评估「基础表规则 + `current_user`」或 OPA；
     不在此处预先假设哪种一定成立。
   - **规则顺序即语义**：file AC 取第一条匹配规则。带 `filter` 的具体视图规则必须排在
     `.*_masked` 这类宽正则之前，否则宽规则先命中、过滤永远不会生效。`AccessRulesTest` 要断言这个顺序。

4. **`mask_environment` 是列约束字段，不是 table rule 字段**：它在 `columns[]` 的每个列条目里，
   与 `mask` 同级（Trino 476 的 `ColumnConstraint`：`name / allowed / mask / maskEnvironment`）。
   放在 table rule 顶层会被严格反序列化拒绝，通常直接导致 coordinator 启动失败：

```json
{
  "group": "lake-analyst",
  "catalog": "iceberg",
  "schema": "lake",
  "table": "silver_orders_masked",
  "privileges": ["SELECT"],
  "columns": [
    {
      "name": "amount",
      "mask": "cast(0 as decimal(12,2))",
      "mask_environment": { "user": "lake_policy" }
    }
  ]
}
```

   `mask_environment` 的作用与 `filter_environment` 同理：掩码表达式引用别的表 / 函数时用固定 principal
   做权限检查，不让「能读被掩码表的人」顺带获得策略表的读权限；该 principal 同样需要策略表的
   `SELECT + GRANT_SELECT`（POC 确认）。

**`GRANT_SELECT` 的语义与不可删除性**（当前 `rules.json` 已给 `analyst` / `viewer` / `lake_service` 基础表 `GRANT_SELECT`）：

- `GRANT_SELECT` 等价于 `SELECT WITH GRANT OPTION`，不是「只读权限的弱化版」。Trino 的
  `SELECT FROM view` 在 definer 视图下会走 view owner 的 `checkCanSelectFromColumns`，映射到
  `checkCanCreateViewWithSelectFromColumns`，要求调用者 / owner 同时具备 `SELECT` 与 `GRANT_SELECT`。
- 因此基础表上的 `GRANT_SELECT` **是为了查视图的机制要求，不是历史包袱**；迁移到 OPA/Ranger 时必须保留等价能力。
  `AccessRulesTest` 要断言：`lake_query` / `analyst` / `viewer` 对基础表只有 `GRANT_SELECT`、没有 `SELECT`；
  `GRANT_SELECT` 存在且不能被「清理多余权限」删掉。
- 同样，`lake_policy` 的 `ops.merchant_scope` 规则按 `SELECT + GRANT_SELECT` 写，POC 验证只有 `SELECT` 时子查询是否被拒。

**生产建议**：`merchant_scope` 这类策略数据 + 动态条件（按域、按项目、按时间）用 **OPA 或 Ranger**，
不要把授权数据放进同一套可查询的湖表。file AC 适合「基线 + 演示 + 小规模静态策略」；
策略数量上百、需要审批流和实时生效时，file AC 会变成一份没人敢改的 JSON。
迁移到 OPA/Ranger 时，`GRANT_SELECT` 与 `mask_environment` / `filter_environment` 的等价语义要显式映射，不能丢。

#### 3.2.5 视图、`SECURITY DEFINER` 与行级过滤的交互

Trino 的视图默认 `SECURITY DEFINER`：视图按 owner 的权限读基础表，`current_user` 仍返回**调用者**。
这带来两个必须验证的点：

- **过滤落在视图上时**：`filter` 匹配的是视图本身（§3.2.4 的基线），definer / invoker 不改变「视图输出被过滤」
  这件事；但 `filter` 表达式里的 `current_user` 必须是**调用者**，不能因为 definer 而变成 owner。
  POC 用两个不同域的用户查同一个 `*_masked` 视图，确认返回行集合按人不同。
- **过滤落在基础表上时**（备选）：如果 definer 视图以 owner 身份读基础表、基础表 `filter` 按 owner 求值，
  那么 `*_masked` 就会成为行级隔离的旁路。POC 必须直接验证这一条。
- **如果确认被旁路**：把敏感视图改成 `SECURITY INVOKER`，让基础表的 `filter` / `columns[].mask`
  在调用者身份下求值；代价是调用者需要基础表 `GRANT_SELECT`（`SELECT FROM view` 需要
  `select + grant_select`），授权模型要一起调整。
- **列掩码在 definer 视图下按 owner 求值**：analyst 直连被拒绝时无所谓；一旦给 analyst 基础表任何
  `SELECT`，必须确认 `columns[].mask` 不会因为 owner 是 `etl` 而失效。

**验收以行为为准，不以视图 SQL 里的 `WHERE` 为准**：视图里写死 `WHERE merchant_id = ...` 只能做静态过滤，
无法表达「当前用户能看哪些商户」。

**门禁**：本节所有「POC 必须验证」项都属于 §3.2.2 的开工前置 POC；在拿到双用户实测结论前，
PR C 不得把行过滤写进验收，也不得对外宣称「行级隔离已实现」。若 POC 证明 definer 视图会绕过过滤，
走 `SECURITY INVOKER` + 调整基础表 `GRANT_SELECT`，或直接转 OPA/Ranger；不允许用「看起来有 filter 字段」交差。

#### 3.2.6 验收（分三层，命令不要互相冒充）

**第 1 层：单测（`bin/test.sh -pl lake-service` 能跑）**

```bash
bin/test.sh -pl lake-service -Dtest=ImpersonationExecutorTest
# 覆盖：连接属性（user/sessionUser/source/timezone）、actor 白名单、
#       异常路径 finally 关连接、并发信号量、审计 actor 与 engine_user 字段（mock 连接）
```

**第 2 层：Trino 集成 / POC（需真实 Trino security profile，默认 `bin/test.sh -pl lake-service` 不覆盖）**

```bash
# 前置：security profile 中 alice / bob 的 IdP 组分别映射到 lake-analyst / lake-viewer；
#       Trino 476 + LDAP/OIDC group provider 已配置；system-level file AC 生效。
# 统一由集成脚本执行（或用 bin/security-smoke.sh --trino）：
bin/security-smoke.sh --trino
# 1) 真实用户到达引擎
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT current_user'                               # alice，不是 lake_query / lake_service
# 2) 基础表拒绝（alice 属于 lake-analyst 组）
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT * FROM iceberg.lake.silver_orders LIMIT 1'  # Access Denied
# 3) 视图放行且按人过滤
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT count(*) FROM iceberg.lake.silver_orders_masked'
trino --server https://trino.example.com --user bob --password \
  --execute 'SELECT count(*) FROM iceberg.lake.silver_orders_masked'  # 行数不同，current_user 分别为 alice / bob
# 4) sessionUser 路径验证 current_user / 组声明
#    由 TrinoIdentityPocTest 或集成脚本用 user=lake_query + sessionUser=alice 建连检查
```

**第 3 层：经服务的端到端（external 模式 + 网关身份头，不是本地 Basic）**

```bash
# 本地 `curl -u analyst:analyst` 只验证 local 模式，不代表 impersonation；
# 走 external 时由网关注入可信身份头：
curl -X POST http://localhost:8088/api/query \
  -H 'X-Auth-Shared-Secret: <secret>' \
  -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY,ANALYST' \
  -H 'Content-Type: application/json' -d '{"sql":"SELECT current_user"}'
# 预期：local 模式（demo）返回 local 账号；external + POC 通过后返回 alice，审计 engine_user=alice
```

补充测试：

| 测试 | 覆盖 | 归属层 |
|---|---|---|
| `ImpersonationExecutorTest`（单测） | 按请求连接属性正确；非法 actor 被拒；并发 / 异常路径关闭连接；审计 `actor` 与 `engine_user` 字段 | `bin/test.sh -pl lake-service` |
| `AccessRulesTest`（JSON 解析 + schema 断言） | 规则仍是 **system-level** 形态；目标规则按 `group` 匹配（不再用 `user: analyst`）；出现 `role` 时校验 AC 层级（catalog 级出现 `role` 判失败）；`mask_environment` 只出现在 `columns[]`；`lake_query` / `analyst` / `viewer` 对基础表只有 `GRANT_SELECT` 无 `SELECT`，且 `GRANT_SELECT` 不可删；`lake_policy` 有 `SELECT + GRANT_SELECT`；impersonation 规则存在；带 filter 的具体视图规则排在 `.*_masked` 之前；默认拒绝规则在最后 | `bin/test.sh -pl lake-service` |
| `RowFilterTest`（集成，真实 Trino） | 同 SQL 的 alice / bob 行集合不同；策略表不对分析用户开放；递归 filter 报错符合预期 | Trino 集成 / POC |
| `TrinoIdentityPocTest` / POC 记录 | `sessionUser`（`X-Trino-Original-User`）是否改变 `current_user`、是否保留 Trino 组/角色、`SECURITY DEFINER` 视图是否旁路、行过滤与列掩码按谁求值、`filter_environment` 权限是否要 `GRANT_SELECT` | Trino 集成 / POC（**开工前置**） |
| `SecurityDocDriftTest`（可用简单文本断言 / CI 脚本） | `../SECURITY.md` §5 的 analyst 基础表命令必须标「拒绝」，防止再漂移 | `bin/test.sh -pl lake-service` |

### 3.3 G04.3 消除明文后门

#### 3.3.1 问题定义

`../SECURITY.md` §4 写得很清楚：演示 `AUDITOR` 明文采样时，需要给 `lake_service` 基础表 `SELECT`，
**这也意味着 `/api/query` 能用该账号读到明文**。这是「为了方便演示，把数据权限降级成接口权限」的典型后门：

- 后门不是一条隐藏路由，而是**一个过宽的 principal**；
- 一旦为了采样打开，所有 `QUERY` 用户都获得同一份明文能力；
- 审计只能记录「有人查了」，无法阻止「不该查的人查了」。

#### 3.3.2 拆分 principal（按用途，不按接口）

| principal | 用途 | 引擎权限 | 服务侧可达路径 | 禁止 |
|---|---|---|---|---|
| `lake_query` | `/api/query`、`/api/tables`、普通采样 | 视图 + `gold_daily_revenue` + 基础表 `GRANT_SELECT`（`SELECT WITH GRANT OPTION`，查视图的机制要求，不能删；见 §3.2.4） | 用户查询路径（`ImpersonationExecutor` 按请求建连） | 基础表 `SELECT`、DDL、审计原文 |
| `lake_internal` | 运行历史 / 治理 / 健康检查轮询 | 只读 `ops.*`、`information_schema`、必要视图 | 内部池 | 用户 SQL、业务表明文 |
| `lake_auditor` | `AUDITOR` 明文采样、合规核查 | 基础表 `SELECT`（只读） | **仅** `GET /api/tables/{table}/sample`，且 `accessOf(principal) == AUDITOR`（角色推导，客户端不能指定） | `/api/query`、导出、批量扫描 |
| `lake_policy` | 行过滤 / 掩码子查询的权限检查（`filter_environment` / `mask_environment`） | 策略表 `SELECT + GRANT_SELECT`（子查询走 `checkCanCreateViewWithSelectFromColumns`；仅 `SELECT` 是否够用由 POC 确认，先按两项写） | 无（不是人类可登录账号） | 登录、用户 SQL、业务表 |
| `lake_pii_scan` | `PiiDiscoveryJob` 列名/值模式/血缘扫描 | 只读扫描所需基础表/目录 | 仅 `PiiDiscoveryJob` | 登录、`/api/query`、写入 |
| `etl` | Spark 写入、视图 owner | 读写湖表、`OWNERSHIP` | 批作业 / `LakeViewDdl` | 读审计原文、改审计表 |
| `auditor`（引擎侧） | 合规人员直连 Trino | 基础表明文只读 | Trino CLI / BI | 写、DDL、改审计 |
| `admin` | break-glass | 全量 | 人工 + 双人审批 | 日常查询 |

关键约束：**`lake_auditor` 的连接不能被 `/api/query` 借到**。实现上不是「在 SQL 里判断一下」，
而是两条独立的 `DataSource` + 两条独立的 service 方法 + 路径级守卫：

- `QueryService` 的用户查询只走 `lake_query` principal（`ImpersonationExecutor` 按请求建连）；
- `TableSampleService`（或现有 `QueryService.sampleWithQuota` 的 auditor 分支）单独注入 `lake_auditor` 池；
- `QueryController` 的 `/api/query` 不暴露任何「选 principal」参数；
- `AUDITOR` 采样事件必须带 `access=AUDITOR`、`principal=lake_auditor`、`reason`（可选）、`rows`。

#### 3.3.3 采样路径的额外约束

- **只允许单表 `LIMIT` 采样**，不接受用户提供 SQL；表名仍走 `QueryService` 的标识符白名单（`IDENTIFIER` 正则）。
- **不新增 `access` 请求参数**：档位继续由 `QueryController.accessOf(principal)` 按角色推导，
  客户端不能要求「用 AUDITOR 档查我本来没权限的表」。
- 单次行数上限（现有 `max-rows`）+ 每用户频率（现有配额）；`AUDITOR` 不豁免配额，只换 principal。
- 采样结果**不缓存、不落日志、不回写**；响应头 `Cache-Control: no-store`。
- 每次采样写一条 `table.sample` 审计（现状已有），新增 `principal` 与 `access` 字段；
  连续大量采样触发告警（可能是批量拖库）。
- 生产默认**关闭** `AUDITOR` 明文采样：新增 `lake.security.auditor-sample-enabled=false`（默认 false）与
  `lake.security.auditor-sample-ttl-seconds=3600`；安全负责人带审批号临时开启，超时自动关闭，不写死长期开关。

#### 3.3.4 验收

- 渗透测试：`/api/query` 用 `lake_query` 执行 `SELECT user_id FROM silver_orders` → 引擎拒绝；
  同一用户走 `AUDITOR` 采样 → 成功且审计可查。
- `rules.json` 中 `lake_query` 不含基础表 `SELECT`；`lake_auditor` 只被采样服务使用。
- 非 `AUDITOR` 角色的请求永远到不了 `lake_auditor` 池（`accessOf` 只按角色推导，无客户端参数）；
  无角色时按最严档（`RESTRICTED`）。
- 关闭配置后，`AUDITOR` 采样返回明确的 403 / `AUDITOR_SAMPLE_DISABLED`（新错误码，登记 `ErrorCode` 并重新生成 `../ERROR_CODES.md`），不是 500。

### 3.4 G04.4 密钥管理

#### 3.4.1 现状与目标

现在需要保护的密钥至少四类：

| 密钥 | 现状 | 风险 |
|---|---|---|
| `X-Auth-Shared-Secret` | `lake.security.*` / 环境变量，静态长口令 | 泄露即可伪造任意用户；轮转要同时改网关与服务 |
| S3 / MinIO 凭据 | `platform.s3.access-key` / `platform.s3.secret-key`，properties 明文 | 进 Git（若误提交）、进镜像、进 `ps`、进备份 |
| Trino 连接凭据 | 服务账号口令 / token | 与 S3 同类；轮转影响所有实例 |
| 审计原文密钥 `LAKE_AUDIT_KEY` | 从环境变量注入，`LakeProperties.Audit.key`；已有 `keyId` + `keys` 密钥环 | 密钥来源仍是环境变量；`key_registry` 元数据与轮换 runbook 缺失；丢失即永久不可读 |

目标：**配置里只有引用，密钥只在运行时内存里；轮转不要求改代码，也不要求同时重启全栈。**

#### 3.4.2 引用模型

配置值统一成 `env://` / `file://` 引用，由 `SecretStore`（接口；实现如 `EnvSecretStore` / `FileSecretStore`）
在启动 / 刷新时解析。命名落在 [NAMING.md](../NAMING.md) §1 已有的 `Store` 角色（读取密钥这类持久化 / 外部存储访问），
**不新造 `Source` 后缀**，也不需要单独的命名提案；实现类按 `Jdbc*Store` 范本用 `Env*Store` / `File*Store`。

**不把 Vault 客户端塞进每个 JVM**：Vault Agent Injector / External Secrets Operator 已经把密钥
同步成 tmpfs 文件（或 K8s Secret），应用只读文件即可。理由：Spark 批作业也要用 S3 凭据，
把 Vault SDK 放进 `platform-common` 会让批处理依赖网络密钥服务；「取密钥」是部署层能力，不是业务代码职责。

```properties
# local：环境变量，便于 demo；生产不用这种方式长期运行（会进容器 inspect / /proc）
lake.secret.provider=env
lake.security.shared-secret=env://LAKE_SECURITY_SHARED_SECRET

# prod：Vault Agent / ESO 把密钥挂成只读文件；应用只读，不直连 Vault
lake.secret.provider=file
lake.secret.dir=/var/run/secrets/lake
lake.secret.refresh-seconds=5

lake.security.shared-secret=file:///var/run/secrets/lake/gateway_shared_secret
lake.security.shared-secret-previous=file:///var/run/secrets/lake/gateway_shared_secret_old
platform.s3.access-key=file:///var/run/secrets/lake/s3_access_key
platform.s3.secret-key=file:///var/run/secrets/lake/s3_secret_key
lake.audit.key=file:///var/run/secrets/lake/audit_aes_key
```

规则：

- `SecretStore` 必须接入两条读取链：`PlatformConfig` 读取 `platform.s3.*` / `lake.audit.*` 等值时解析引用；
  `lake-service` 的 Spring 绑定层在 `@ConfigurationProperties` 绑定后、构造 Bean 前对 `LakeProperties` 做解析
  （否则 `file:///...` 会被当成普通字符串）。两者共用同一个 `SecretStore`，刷新只更新内存中的已解析值，
  不回写 `Properties` 文件。引用方案自身携带 scheme；`lake.secret.provider` 只作默认/校验，冲突时启动失败。
- 引用只在启动 / 刷新时解析，解析结果不写回 `Properties`、不打日志、不进 `/api/config`；
  路径本身可以出现在日志与配置里，值不行。
- 解析失败**启动即失败**（fail fast），不要「先用空值跑起来」——空密钥会让 `external` 模式变成全拒绝，
  或让审计保险箱静默失效。轮转期间文件短暂缺失则沿用上一份并报 degraded，见 §3.4.3。
- `/api/config` 不回显密钥。现状是 curated 子集：`platformConfig.describe()` 只给 S3 access key 的前 2 位
  （`ab****`），secret key 不下发；G04.4 收紧为**完全不显示**（连前 2 位也不给），
  并补单测守住「`/api/config` 的响应里不出现任何 `*secret*` / `*password*` / `*token*` 的值」。
- 本地 `../../conf/platform.properties` 可以继续用环境变量，但要在 `.gitignore` 与启动日志里明确「非生产」；
  生产镜像的构建上下文要排除 `conf/`。
- 密钥文件必须是 `0400`、挂载在 tmpfs（K8s `emptyDir.medium=Memory` 或 projected secret），
  不落节点磁盘；备份 / 诊断包不得包含 `/var/run/secrets/`。

#### 3.4.3 轮转：双密钥重叠，不搞全栈同时切换

| 密钥 | 轮转方式 | 重叠窗口 | 失败回退 |
|---|---|---|---|
| `shared-secret` | 服务接受 `current` + `previous` 两个值；网关只用 `current` | 一个部署周期（≥ 2 倍刷新间隔） | 网关回退到 `previous` 仍能通 |
| S3 凭据 | 对象存储侧建第二组 access key，服务灰度切换 | 直到旧 key 无调用 | 旧 key 暂不删 |
| Trino 服务账号 | Trino 侧同时存在新旧账号，连接池滚动重建 | 一个滚动窗口 | 保留旧账号到确认无连接 |
| 审计 AES 密钥 | 已有 `key_id` + 密钥环；补来源（`file://`）与 `key_registry` 元数据 | 直到所有旧密文过期 | 旧 key 保留在密钥库，不删 |

`shared-secret` 的实现要点：现在过滤器在启动时读单个值，改成**可刷新的密钥集**
（`current` + `previous` + 过期时间），每次请求常量时间比较。`SecretStore` 按
`lake.secret.refresh-seconds`（默认 5s）检查文件 mtime / TTL；sidecar 用原子 rename 替换文件，
应用不会读到半截内容。刷新失败沿用上一份并在健康检查里报 degraded；**启动时读不到则 fail fast**。
这样 G04.4 的验收「轮转一次不需要改代码或重启集群」才成立。

S3 / Trino 凭据的轮转不能只靠热刷新：连接池与 Spark 会话在建立时就缓存了凭据，
所以这两类走「新旧并存 + 滚动重建 / 下一批作业生效」，不承诺「零重启」；承诺的是**不改代码、不全局停机**。

#### 3.4.4 审计密钥现状：`query_text` 的密钥环已经有了

`AuditTextStore` 已经支持 `keyId` + 历史密钥环（`LakeProperties.Audit.keyId`、`keys`，
由 `LAKE_AUDIT_KEYS_V1 / V2 ...` 注入），密文带 `key_id`，轮换时旧密钥留在环里即可解历史。
**这一块不需要重做**；G04.4 要补的是：

- 密钥**来源**：`key` / `keys` 从环境变量改为 §3.4.2 的 `file://` 引用（值与路径都不进配置文件）；
- 每个 `key_id` 的**元数据**（创建时间、状态 `current` / `retiring` / `retired`、到期时间）记录在
  `lake_audit.key_registry` 或外部密钥库，而不是靠人记住「v3 是哪年换的」；
- 轮换 runbook：先加新 key（双密钥）→ 切换 `keyId` → 观察解密失败为 0 → 旧 key 标 `retiring` →
  至少一个 `query_text` 保留期后再删；
- G04.7 的链签名用**独立的非对称密钥**（KMS），不与 `query_text` 的对称密钥复用：
  对称密钥泄露即可伪造链，非对称密钥的公钥只用于校验，私钥不出 KMS。
- `legal_hold` 的原文不得因轮转被覆盖或删除；重加密只能换密文，不能改 `event_id` / `created_ms` / `legal_hold`。

#### 3.4.5 验收

- `../../conf`、镜像、`/api/config`、启动日志、审计日志里搜索不到任何明文密钥（CI 加一个 grep 门禁）。
- 删掉挂载的密钥文件后重启 → 启动失败并给出明确错误，不是带着空值跑。
- 轮转 `shared-secret`：新旧值各发一次请求都能通，旧值过期后 401；全程不重启服务。
- 轮转审计密钥：旧 `key_id` 的密文仍可解，新写入用新 `key_id`；`legal_hold` 记录不受影响。

### 3.5 G04.5 PII 自动发现与分级

#### 3.5.1 现状

`MaskingCatalog` 是人工基线：`MASKED_COLUMNS = [user_id, order_id, amount]`、
`ROLE_SCOPED_COLUMNS = [merchant_id]`，视图 SQL 与 `rules.json` 都按它维护；
`GovernanceCatalog` 登记 owner / 域 / 敏感级别；`Sensitivity` 给分级枚举。
问题不是「登记得不对」，而是**新表 / 新列不会被登记**，且授权依赖命名正则
（`.*_masked`），没有任何机制保证「未分类」不会被当成「已脱敏」。

#### 3.5.2 发现规则（三路证据，不靠单一正则）

| 证据 | 例子 | 作用 |
|---|---|---|
| 列名模式 | `.*email.*`、`.*phone.*`、`.*mobile.*`、`.*id_card.*`、`.*address.*`、`user_id`、`ip` | 高召回，低成本；可配置、可本地化 |
| 值模式 | 邮箱正则、手机号、身份证校验位、银行卡 Luhn、IPv4/IPv6、经纬度 | 降低列名误导（如 `remark` 里全是手机号） |
| 元数据 / 血缘 | Iceberg 列注释、上游 `@lineage`、同名字段在别的表已被确认 | 跨表传播；避免每张表重新猜 |

扫描输入：`information_schema.columns` + 每列 `LIMIT N` 采样（默认 100，采样值只算指纹 / 命中率，不落原文）。
扫描本身是只读作业，走 `PiiDiscoveryJob`（`Job` 后缀），使用专用只读 principal `lake_pii_scan`
（只读扫描所需基础表/目录，不能登录、不能用于用户 SQL）；不与 `lake_query` / `lake_policy` 共用账号。
若作业走 Trino/JDBC 使用 `platform.trino.pii-scan-user`；若走 Spark 直接读 Iceberg，则必须使用独立的只读 Spark 账号/S3 凭据，
不能复用写入账号 `etl`。扫描值只在作业内存中计算指纹和命中率，禁止写入日志、异常栈或 `ops.pii_findings`；扫描结果本身也需要审计。

#### 3.5.3 结果模型：`ops.pii_findings`

与 `ops.dq_results` 同构（observed / evidence / run_id），便于复用现有治理页面与保留策略：

| 列 | 含义 |
|---|---|
| `finding_id` | 稳定 ID（table + column + pii_type + detector 的哈希） |
| `catalog` / `schema_name` / `table_name` / `column_name` | 定位；表名用三段式拆分 |
| `pii_type` | `EMAIL` / `PHONE` / `ID_CARD` / `BANK_CARD` / `ADDRESS` / `IP` / `SUBJECT_ID` / `OTHER` |
| `confidence` | 0–1；列名 + 值模式同时命中才给高置信 |
| `detector` | `NAME_PATTERN` / `VALUE_PATTERN` / `LINEAGE` / `MANUAL` |
| `sample_fingerprint` | 命中样本的 SHA-256 前 8 字节，用于复现，不存原文 |
| `status` | `PROPOSED` / `CONFIRMED` / `REJECTED` / `STALE` |
| `first_seen_ms` / `last_seen_ms` / `run_id` | 时间与作业关联；全 UTC epoch 毫秒（见 [TIME_SEMANTICS.md](../TIME_SEMANTICS.md)） |

唯一键 `(catalog, schema_name, table_name, column_name, pii_type, detector)`：
重复扫描只更新 `last_seen_ms` / `confidence`，不产生重复行；列被删后标 `STALE`，不物理删（保留审计）。

#### 3.5.4 从发现到策略：默认拒绝 + 人工确认

```
PiiDiscoveryJob → ops.pii_findings(PROPOSED)
   → 数据 owner triage（CONFIRMED / REJECTED）
   → 生成候选：列掩码片段 + 脱敏视图 DDL（dry-run 输出，不自动上线）
   → 人工 / PR 审核 → MaskingCatalog 登记 → 视图重建 → 复扫验证
```

分级映射（写进 triage 表单，不另造枚举）：`ID_CARD` / `BANK_CARD` / `SUBJECT_ID` 确认后至少
`Sensitivity.RESTRICTED`；`EMAIL` / `PHONE` / `ADDRESS` / `IP` 至少 `SENSITIVE`；并同步更新
`GovernanceCatalog` 的登记（G06 之后由目录自动接管）。

三条硬规则：

1. **未分类 ≠ 可读**。`lake` schema 里没有 `CONFIRMED` 分类、也不在 `MaskingCatalog` 的表，
   默认不生成 `*_masked` / `*_restricted` 视图；`rules.json` 的兜底规则是空权限（当前已有）。
2. **`_masked` 后缀本身不是授权依据**。现在 `analyst` 的规则是 `table: ".*_masked"`，
   任何人在 `lake` 里建一张 `evil_masked` 就能被授权。G04.5 要加守卫：
   `PiiCoverageTest` 断言「每个 `*_masked` / `*_restricted` 视图都在 `MaskingCatalog` 登记」，
   生产改用 OPA / Ranger 的显式资源清单，不靠命名正则。
3. **不自动改生产视图**。自动生成只产出候选 SQL 与 diff；上线走 PR + 重建视图，
   避免「扫描器误判 → 半夜自动把正常列掩掉」这类事故。

#### 3.5.5 与视图 / 列掩码的关系

发现结果有两条落地路径，按「新表」与「存量表」区分：

- **存量表**：补 `rules.json` 的 `columns[].mask`（引擎侧立即生效）+ 更新 `*_masked` 视图（展示侧一致）。
  两者必须同源（`MaskingCatalog`），否则会出现「视图掩了、直连没掩」。
- **新表**：先不建视图、不授权；`PiiDiscoveryJob` 跑出 `PROPOSED` 后由 owner 确认，
  再生成视图与规则。**默认拒绝期间，新表对 `analyst` / `viewer` 是不可见的**（符合预期）。

#### 3.5.6 验收

- 新建 `lake.test_pii (user_email string, mobile string, note string)`，跑 `PiiDiscoveryJob`：
  `ops.pii_findings` 出现两条高置信 `EMAIL` / `PHONE`，`note` 只有在值命中时才出现。
- 未 triage 前，`analyst` 查该表被拒绝（没有视图、没有基础表 SELECT）。
- triage 为 `CONFIRMED` 后，生成的候选视图 DDL 经 PR 合入，`analyst` 查询只看到掩码值。
- 列改名 / 加列后复扫：旧 finding 标 `STALE`，新 finding 出现；`PiiCoverageTest` 能拦住「有视图没登记」。
- 不新增 Java 侧硬编码：掩码表达式、视图 DDL、`rules.json` 继续外置在 `sql/view/` 与
  `../../infra/trino/auth/rules.json`；`MaskingCatalog` 仍可作为人工覆盖层。但**不能宣称「不发版」**：
  现有架构下加一张表的掩码视图仍要改仓库资源、走 PR、重新执行 `LakeViewDdl` 补建。

### 3.6 G04.6 数据主体权利流程（DSAR）

#### 3.6.1 范围与口径

| 权利 | 要做什么 | 不做什么 |
|---|---|---|
| 访问权（access） | 定位某 `user_id` 在各层的全部记录，导出结构化数据 + 来源（`snapshot_id` / `run_id`） | 导出别人的数据；导出未脱敏的第三方 PII |
| 删除权（erasure） | 删除 bronze / silver / gold 中该主体的记录，并处理快照、孤儿文件、查询原文 | 删除聚合到无法识别个人的统计（需先做再识别风险评估） |
| 更正权 | 本设计不做自动更正；走上游更正 + 重跑（G01/G02） | 在湖里手工改一行 |
| 限制处理 | 用 `legal_hold` + 下游停用实现，不新增独立机制 | 把「限制」当成「删除」 |

主体键：当前模型里是 `bronze_orders.user_id` / `silver_orders.user_id`（基础表存原值，视图才哈希）。
`gold_daily_revenue` 没有 `user_id`，只有日期 / 商户 / 品类聚合；它通常不属于「个人数据」，
但要评估小分组再识别风险（例如某商户某天只有一条订单）。这一点写进 DSAR 的评审清单，不靠默认假设。

#### 3.6.2 状态机（每一步都可审计、可中断、可重试）

```
RECEIVED → VERIFIED → LOCATED → APPROVED → EXECUTING → EXECUTED → VERIFIED → CLOSED
     │         │          │          │           │
     └──── REJECTED（身份不符 / 超出范围 / 法律留置）   └──► PARTIAL（部分表被 legal_hold 阻止）
```

- `VERIFIED`：身份核验由受理方完成，服务只记录「谁在何时用什么方式核验」，不存证件影像。
- `APPROVED`：删除权必须双人审批（申请人 + 数据保护官 / 安全负责人）；访问权可单人审批。
- `EXECUTING`：作业失败可重试，幂等键是 `request_id`；不允许同一主体并发两个删除请求。
- `PARTIAL`：任何目标表被 `legal_hold` / 保留策略阻止时进入此态，输出「哪些表已删、哪些没删、为什么」。

#### 3.6.3 数据模型：工单在状态库，执行证据在 `ops`

DSAR 有两类数据，写入方不同，不能塞进一张表：

- **工单状态**由 `lake-service` 写（受理 / 审批 / 状态迁移），放**状态库** `lake_batch.dsar_requests`：
  服务对 Trino 是只读的，不能把工单写进湖里。
- **执行证据**由 `DsarEraseJob` / 导出作业写，放湖侧 `ops.dsar_actions`：与 `dq_results` 同层，
  可按 `run_id` 追溯，也随 warehouse 一起备份。

| `lake_batch.dsar_requests` 列 | 含义 |
|---|---|
| `request_id` | 服务端生成，幂等键 |
| `request_type` | `ACCESS` / `ERASURE` / `RECTIFICATION` / `RESTRICTION` |
| `subject_fp` | `HMAC-SHA256(subject_key)`，用于审计关联，避免直接暴露 `user_id`；密钥来自 `lake.dsar.subject-hmac-key`（§3.4 `SecretStore`） |
| `subject_enc` | 加密后的主体键（AES-GCM，`lake.dsar.subject-enc-key` + `lake.dsar.subject-enc-key-id`，与审计原文密钥**分开**，独立轮换），执行时解密；不参与查询展示 |
| `status` | 状态机当前态 |
| `received_ms` / `verified_ms` / `approved_ms` / `executed_ms` / `closed_ms` | UTC epoch 毫秒 |
| `requester` / `approver` | 受理人与审批人（接口身份） |
| `reason` / `reject_reason` | 请求理由 / 拒绝理由 |
| `sla_due_ms` | 受理 + 30 天（可按法规配置） |
| `backup_exception` | 备份保留例外的说明与到期时间 |
| `evidence_uri` | 导出包 / 证据包的地址（对象存储，短期签名） |

| `ops.dsar_actions` 列 | 含义 |
|---|---|
| `action_id` | 单步动作 ID |
| `request_id` | 逻辑外键到工单（状态库与湖库不同存储，不能真 FK） |
| `layer` / `table_name` | `bronze` / `silver` / `gold` + 表名 |
| `operation` | `EXPORT` / `DELETE_ROWS` / `EXPIRE_SNAPSHOTS` / `REMOVE_ORPHANS` / `REDACT_TEXT` |
| `snapshot_id` | 执行前后的 Iceberg snapshot（删除前 / 删除后） |
| `rows_affected` | 影响行数 |
| `status` / `message` | `OK` / `SKIPPED_LEGAL_HOLD` / `FAILED` |
| `executed_ms` / `run_id` | 时间与作业运行关联（复用 G02 的 `run_id`） |

`request_id` 同时写进审计事件（`dsar.*`）、状态库工单与 `ops.dsar_actions`，保证「工单 → 作业 → 审计」三处可对账。
工单表登记 `StateDbTables`（`DSAR_REQUESTS`），**不进** `EPHEMERAL`——恢复后工单要保留，未完成的删除要继续执行。

#### 3.6.4 定位：先只读，再决定删什么

`DsarService` 提供只读定位（不直接删）：

1. bronze：按 `user_id` + `event_time` 范围统计行数、分区、最早 / 最晚事件时间。
2. silver：按 `user_id` 统计（silver 已去重，行数可能少于 bronze）。
3. gold：不按 `user_id` 定位；输出「该主体订单落在哪些 `dt` / `merchant_id`」，
   供再识别风险评估，不自动删聚合。
4. 查询原文：只按 `event_id` / 时间范围辅助定位；`query_text` 是加密保险箱，**不能按主体全文检索**
   （见 §3.6.6）。需要按主体定位时以湖表和 `ops.dsar_actions` 为准，不要把 `LIKE` 检索写进流程。

定位结果写入 `ops.dsar_actions`（`operation=LOCATE`），供审批人确认范围。**不要**在服务里直接跑
`DELETE`：删除必须由 `spark-batch` 的 `DsarEraseJob` 执行，服务只发起与查询状态。

#### 3.6.5 删除：行删 + 历史清理 + 证据

Iceberg v2 支持行级 `DELETE`，但 CoW 表会重写数据文件；更关键的是**旧快照仍包含被删的行**。
「删除权」如果只做 `DELETE FROM`，时间旅行和孤儿文件仍能读出来，等于没删干净。

`DsarEraseJob`（`Job` 后缀，Spark 侧）分三步，每步可单独审批 / 重试：

```sql
-- 1) 当前快照行删（幂等：按 subject 再删一次不会多删）
--    ${escaped_subject_id} 由 DsarEraseJob 从 subject_enc 解密后按标识符/字面量白名单校验并转义，
--    禁止把用户输入直接拼进 SQL。bronze 不默认截断 event_time；按定位结果覆盖全部受影响分区。
DELETE FROM ${catalog}.${database}.silver_orders WHERE user_id = '${escaped_subject_id}';
DELETE FROM ${catalog}.${database}.bronze_orders WHERE user_id = '${escaped_subject_id}';

-- 2) 过期含该主体的历史快照（只在 --erase-history 且审批通过时执行）
--    语法与 MaintainJob 一致：CALL catalog.system.expire_snapshots(...)
CALL ${catalog}.system.expire_snapshots(
  table => '${database}.silver_orders',
  older_than => TIMESTAMP '${now_utc}',
  retain_last => 1);

-- 3) 清理孤儿文件（必须在快照过期之后；保存点是「保留期 > 最慢读者」）
CALL ${catalog}.system.remove_orphan_files(
  table => '${database}.silver_orders',
  older_than => TIMESTAMP '${orphan_cutoff_utc}');
```

约束：

- `--erase-history` 是**破坏性开关**，必须 `--approval <ticket>`（双人审批）；默认只做第 1 步，
  并在证据里明确「历史快照仍可能恢复」，不能对外宣称已彻底删除。
- **DSAR 不走「先备份再删」的备份门**：在删除前新做备份，等于把主体数据又复制一份、延长保留期。
  正确做法是记录已有备份的保留期与到期时间（`backup_exception`），到期前恢复时重放删除（§3.6.5 末段）。
  备份门（G03.6）继续适用于 `maintain --cleanup` / `retention --execute` 这类非 DSAR 操作。
- 过期快照会破坏该表的整体时间旅行窗口；只对受影响表执行，不碰无关表，不跑全局 `maintain`。
- 删除前记录 `snapshot_id_before`，删除后记录 `snapshot_id_after`；`rows_affected` 与定位结果对账。
- 删除本身写审计 `dsar.erased`（含 `request_id` / `table` / `rows` / `snapshot_id`），并进哈希链（G04.7）。

**备份例外**：备份是不可变的，不能为了单个 DSAR 重写。策略是：

1. 备份保留期内，明确记录 `backup_exception`（法律依据 + 到期时间）；
2. 恢复时**重放未完成的 DSAR**：不能把 `lake_batch.dsar_requests` / `ops.dsar_actions` 作为唯一台账
   （备份点可能早于请求，恢复后两者都会被回滚）。需要在不可随备份回滚的地方保留 DSAR 台账
   （如 WORM 证据桶或独立管理库，只追加 `request_id` / `subject_fp` / `subject_enc` / `status` /
   `approved_ms` / `backup_exception` 到期时间）；`restore-verify` 仍是 G03 的 `READ_ONLY` 作业，
   只做只读校验，**不执行删除**。校验通过后由运维显式运行 `DsarEraseJob`（`WRITE_BUSINESS`），
   重放 `status IN (APPROVED, EXECUTING, EXECUTED, PARTIAL)` 且 `backup_exception` 未到期的请求；
   顺序遵循 G03 白名单：先只读校验，再允许该受控写作业，最后切流量；
3. 备份到期后自然淘汰；不承诺「备份里也没有」，但承诺「恢复后不会再对外提供」。

#### 3.6.6 查询原文保险箱的处理边界

`lake_audit.query_text` 存的是 SQL 原文（可配置脱敏），可能包含 `user_id` 字面量。它不能像湖表一样按主体删：

- 密文不可检索；按主体选择性重加密需要先解密全表，成本与风险都高。
- 默认 `lake.audit.redact=true` 只按启发式规则掩码部分字符串字面量：实际 `SqlRedactor` 会保留日期、
  短数字和短字母数字 token，`WHERE user_id = 'u_12345'` / `'12345'` 这类谓词可能原样保留，
  **不能把它当「主体标识不落原文」的主防线**。
- 如果合规要求「原文里也不能留」，只能：① 关闭 `sqlCaptureEnabled`；② 缩短 `retentionDays`；
  ③ 在写入前对主体列做结构化识别并强制掩码，或额外存 `subject_fp`（对已知主体键做 HMAC，
  需在 SQL 解析阶段识别字面量，成本高）；DSAR 不依赖密文全文检索。
- `legal_hold` 的记录不得因 DSAR 被删；在 `ops.dsar_actions` 里标 `SKIPPED_LEGAL_HOLD` 并升级审批。

结论写进文档与 DSAR 回复模板：**查询原文保险箱不是主体数据的权威来源（system of record），默认脱敏 + 短期保留；
删除权主要作用于湖表，不承诺密文全文擦除。**

#### 3.6.7 导出与证据包

访问权导出：

- 按表输出 NDJSON（每行一条记录），附 `manifest.json`：表清单、行数、`snapshot_id`、`run_id`、
  导出时间、字段说明、`sha256`。
- 交付用对象存储的短期签名 URL（默认 24h 过期），不通过 `/api/query` 直接返回大结果集。
- 导出包本身含 PII，必须加密（KMS / age），密钥单独交付；访问导出包要再记一条 `dsar.exported`。

证据包（删除权）：

- 受理 / 核验 / 审批 / 执行 / 校验的时间线；
- `ops.dsar_actions` 的完整记录；
- 删除前后的 snapshot、行数、受影响表清单；
- 备份例外说明与到期时间；
- 审计事件 ID 列表（可回到 `lake_audit.events` 查原始事件）。

#### 3.6.8 接口与命名

| 类型 | 位置 | 职责 |
|---|---|---|
| `DsarService` | `lake-service/.../governance/service/` | 受理、状态机、审批、调用作业、生成证据包 |
| `DsarStore` | `lake-service/.../governance/store/` | 读写 `lake_batch.dsar_requests`（工单）；只读 `ops.dsar_actions`（证据） |
| `DsarEraseJob` | `spark-batch/.../job/` | 行删、快照过期、孤儿清理；`RunSemantics.WRITE_BUSINESS` + 幂等键；登记 `LakeJobs` 与 `BatchApp.JOBS`，不进 `--job all` |
| `DsarExportService` | `lake-service/.../governance/service/` | 只读定位 + 导出包生成（不删除） |
| `bin/dsar.sh` | `../../bin` | 运维入口：`request` / `approve` / `export` / `erase` / `verify`，默认 dry-run |

命名按 [NAMING.md](../NAMING.md)：`DsarService` 是用例编排，`DsarStore` 是持久化，`DsarEraseJob` 是批作业；
不引入 `Manager` / `Helper`。DSAR 的 HTTP 入口放 `GovernanceController` 现有前缀下，
请求体 `DsarRequest`、响应 `DsarView`，`@RequestBody` 参数名 `request`。

#### 3.6.9 验收

- 夹具里造一个 `user_id` 跨 bronze / silver 各若干行；走完 `RECEIVED → CLOSED`，每步都有审计事件。
- 访问权：导出包行数与定位一致；`manifest.json` 的 `sha256` 可校验；URL 过期后不可下载。
- 删除权（默认）：当前快照查不到该主体；证据里明确「历史快照未清理」。
- 删除权（`--erase-history`）：过期后时间旅行也查不到；`rows_affected` 与定位一致；
  无关表快照未被误删。
- `legal_hold` 命中时状态为 `PARTIAL`，对应表 `SKIPPED_LEGAL_HOLD`，不静默成功。
- 恢复演练：从备份恢复后，未完成的 DSAR 被重放，服务对外可见的数据里没有该主体。

### 3.7 G04.7 审计防篡改

#### 3.7.1 威胁模型：先承认「防不住谁」

| 攻击者 | 能做什么 | 本设计能否防住 |
|---|---|---|
| 普通应用账号（被拿下的 `lake-service`） | 追加假事件、删自己写的事件 | 防删改：DB 只给 `INSERT` / `SELECT`；追加的假事件靠哈希链 + 锚点**发现**，不能阻止 |
| 有 `UPDATE` / `DELETE` 权限的运维账号 | 改历史、删历史 | 靠链校验 + 外部锚点发现；权限收敛后日常账号没有这个能力 |
| 有超级用户 / DBA | 改表、改链、改锚点表 | 单靠数据库防不住；必须把锚点写到**另一个信任域**（WORM 桶 / 外部 SIEM） |
| 拿到对象存储管理权 | 删锚点、删备份 | 靠合规模式的对象锁（WORM）+ 独立账号；仍被删时要能报警，不是「绝对不可删」 |
| 改应用代码 | 写入假事件、跳过审计 | 代码评审 + 签名镜像 + 审计覆盖测试；链能发现「中间少了一段」 |

**结论**：防篡改的目标是「**改了一定看得出来**」，不是「谁都改不了」。没有外部锚点的哈希链，
攻击者可以把整条链重算一遍；必须有应用账号之外的信任根。

#### 3.7.2 存储层：append-only 是权限问题，不是代码问题

生产（Postgres）建独立角色：

```sql
-- 迁移 / 建表用 owner 角色；应用角色只能追加和读
CREATE ROLE lake_audit_app LOGIN PASSWORD ...;
GRANT USAGE ON SCHEMA lake_audit TO lake_audit_app;
GRANT INSERT, SELECT ON lake_audit.events TO lake_audit_app;
REVOKE UPDATE, DELETE, TRUNCATE ON lake_audit.events FROM lake_audit_app;
-- 表 owner 与迁移账号分离；应用账号不能再 CREATE / ALTER / DROP
REVOKE CREATE ON SCHEMA lake_audit FROM lake_audit_app;
```

- 现有 `stateDataSource` / `stateJdbc` 使用单账号 `hive` 同时写 `lake_batch` 与 `lake_audit`；G04.8 起拆出审计专用小连接池 `auditJdbc`（角色 `lake_audit_app`），其余批作业状态仍走 `stateJdbc`。迁移 / 建表由独立迁移账号执行，`AuditEventStore` 启动只校验表存在（`SELECT` 探测），**不执行 `CREATE TABLE`**（现有 `AuditTextStore` 的启动 DDL 也要迁走，否则 `REVOKE CREATE` 会直接失败）。
- 账号授权：`lake_audit_app` 在 `lake_audit.events` 上只有 `INSERT, SELECT`；`lake_audit.query_text` 为兼容现有 hold 接口保留 `INSERT, SELECT, UPDATE`，清理账号才有 `DELETE`；`lake_audit.anchors` 只给维护账号 `INSERT/SELECT`。应用账号不执行任何 DDL。
- `lake_audit_app`、维护账号与迁移账号各自的连接配置从 §3.4 的 `SecretStore` 取；本地 Postgres（`application.yml` 实际是 Postgres，不是 H2）默认 `state.user=hive` 是超级用户，**不能用来验证 UPDATE/DELETE 拒绝**；必须另起配了 `lake_audit_app` 角色的 Postgres profile / CI 实例（见 §6 第 5 步）。
- **H2 只是单测替身，没有等价授权**：本地未配置 DB 角色授权时只能靠代码与测试保证「没有 UPDATE / DELETE 语句」，
  不能声称「本地也防篡改」。文档与验收要明确区分本地 / 生产。
- `query_text` 的 `legal_hold` 是「不能删」的业务标记，不等于 DB 层不可删；两者都要有。`lake_audit.events.legal_hold` 由独立维护账号/工单设置，应用账号无 `UPDATE`。

#### 3.7.3 哈希链：字段与算法

在 `lake_audit.events` 上加四列（G04.8 建表时一次到位，避免二次迁移）：

| 列 | 含义 |
|---|---|
| `chain_id` | 链标识；多实例时每实例一条链（`instance_id`），避免全局串行化 |
| `seq` | 链内单调递增序号，从 1 开始；`(chain_id, seq)` 唯一 |
| `prev_hash` | 前一条的 `hash`；`seq=1` 用固定 genesis（如 64 个 `0`） |
| `hash` | `SHA-256(canonical)`，canonical 见下 |

canonical 序列化（字段顺序固定、null 统一成空串、时间用 epoch 毫秒）：

```
event_id \n chain_id \n seq \n at_ms \n event \n actor \n roles \n client_ip \n request_id \n outcome \n sql_fp \n fields_json \n instance_id \n legal_hold \n prev_hash
```

所有会被查询/审计引用的列都纳入 canonical（含 `chain_id` / `seq` / `roles` / `client_ip` / `request_id` / `instance_id` / `legal_hold`）；
只哈希其中一部分时，改 IP、改角色或改序号不会被链校验发现。

规则：

- `fields_json` 必须是**规范化后的 JSON**（key 排序、无多余空白），否则同一事件在不同序列化下哈希不同。
  `event_id` 既在 canonical 里单独出现，也在 `fields_json` 里（现有 `AuditService` 会把它放进 fields）；
  校验时按同一行原样重算，两者不一致本身就是篡改信号。
- 写入时**不要用 `SELECT ... FOR UPDATE`**（PostgreSQL 的 `FOR UPDATE` 需要 `UPDATE` 权限，与 append-only 回收冲突）。
  取链头用普通 `SELECT` + `(chain_id, seq)` 唯一约束 + 单事务重试（或 `INSERT ... ON CONFLICT` 幂等），
  单实例单线程消费保证同链顺序；多写者同链必须靠唯一约束重试，不能「先算后插」导致分叉。
- 链只追加；发现分叉 / 缺口时告警，不自动「修复」（自动修复会掩盖攻击）。
- 多实例各写各的链，跨链顺序不保证；查询按 `at_ms`，校验按 `chain_id`。

#### 3.7.4 外部锚点：把信任根放到另一个域

每小时（可配置）执行 `AuditAnchorJob`（位于 `spark-batch`，通过独立维护账号连接 `platform.audit-db.*` 读取事件/写锚点；调度见 §4.3）：

1. 取每条链的 `max(seq)` 与对应 `hash`；
2. 对「全部链头」做 Merkle root（或简单排序后拼接再 SHA-256）；
3. 用 KMS 非对称密钥签名（私钥不出 KMS）；
4. 写 `lake_audit.anchors`（`anchor_id` / `window_start_ms` / `window_end_ms` / `root_hash` / `signature` / `chains_json`）；
5. 把 `{root_hash, signature, chains}` 写到**开了对象锁（compliance mode）的桶**，并推一份到外部 SIEM / 日志平台；
6. 锚点本身也写一条审计事件（`audit.anchored`），并进入下一条链。

校验时：重算窗口内每条链的 hash，比较链头与锚点；锚点签名用公钥验。攻击者要同时改 DB、
重算链、再改 WORM 桶里的历史锚点，才算成功——这已经把「改一条日志」的成本抬到「攻破两个系统」。

#### 3.7.5 保留、法律留置与销毁

- **保留期**：默认 ≥ 180 天（按合规要求配置），热数据在 Postgres；到期后归档到对象锁桶，不直接删。
- **法律留置**：`legal_hold=true` 的行不参与任何清理；清理 SQL 必须显式 `AND legal_hold = false`。
- **销毁**：到期清理也要留证据——先写 `audit.purged`（范围、条数、审批人、依据），再删；
  清理本身由独立维护账号执行，应用账号没有 `DELETE` 权限（§3.7.2）。
- **`legal_hold` 设置**：`lake_audit.events.legal_hold` 由合规用独立账号/工单设置，应用账号无 `UPDATE`；
  现有 `POST /api/audit/sql/{eventId}/hold` 只操作 `lake_audit.query_text`。
- **不能删锚点**：锚点桶用独立账号 + 对象锁；应用 / DBA 都没有删除权。
- **删了前缀仍可校验**：保留期清理后，链从「最早保留的 `seq`」开始校验；`audit.purged` 必须记录
  被删区间的最后一条 `(seq, hash)`，校验时把第一条保留事件的 `prev_hash` 与它对齐，再与锚点比对。
  否则「按保留期删旧数据」会被误判成「有人删了证据」。

#### 3.7.6 校验与告警

- `AuditChainService.verify(chainId, fromSeq, toSeq)`：逐条重算，返回第一个断点（`seq` / 期望 hash / 实际 hash）。
- `bin/audit-verify.sh --from <date> --to <date>`：日常抽检与演练用；日期是 UTC 日标签
  （按 [TIME_SEMANTICS.md](../TIME_SEMANTICS.md) 解析成 `[from 00:00Z, to+1 00:00Z)`），断链退出码 4（与 G03 的阻断语义一致）。
- 每日定时校验最近 24h + 随机抽一个历史窗口；任何断链 / 锚点缺失 / 签名失败都告警。
- 恢复演练（G03）要加一步：恢复后先校验审计链，再对外提供服务；断链时不允许「先服务再说」。

#### 3.7.7 验收

- 用应用账号执行 `UPDATE lake_audit.events ...` / `DELETE ...` → 权限拒绝（Postgres profile）。
- 用超级用户手工改一行（含 `roles` / `client_ip` / `seq` 等 canonical 字段）→ `../../bin/audit-verify.sh` 在对应 `seq` 报断链；锚点校验失败。
- 删掉一条中间事件 → 后续 `prev_hash` 对不上，校验定位到缺口。
- 锚点桶里的对象无法被应用账号删除（对象锁 / 权限验证）。
- 抽查「谁在何时做了什么」：从 `event_id` 能还原 actor、动作、对象、结果、SQL 指纹与请求 traceId。

### 3.8 G04.8 集中审计库与长期可查

#### 3.8.1 目标与非目标

目标（对应 gap 的 Done 定义）：

1. 事件写共享 `lake_audit.events`，重启 / 扩容后仍可按 `event_id` / 时间范围查到；
2. `GET /api/audit` 分页查库，不再受 200 条上限；
3. 某实例磁盘 / 本机日志不可用时，审计仍可查；
4. `table.sample` / `actuator.write` / `dsar.*` / `auth.denied` 等事件同样入库。

非目标：不在本期做全文检索、不做跨区域多活、不把审计库当业务分析库、不保证「事件写入零丢失」
（写入失败要显式降级 + 告警，见 §3.8.3）。

#### 3.8.2 表结构（`../../lake-service/src/main/resources/sql/state/51_audit_events.sql`）

与 `lake_audit.query_text` 同库、同 schema；对外仍复用现有 `AuditEvent` 的 JSON 形状（`at/event/actor/fields`），
新增列由 §3.8.3 的写入上下文与字段提升提供，不强制前端改时间线：

```sql
CREATE TABLE IF NOT EXISTS lake_audit.events (
  event_id     VARCHAR(36)  NOT NULL,
  chain_id     VARCHAR(64)  NOT NULL,
  seq          BIGINT       NOT NULL,
  at_ms        BIGINT       NOT NULL,
  event        VARCHAR(96)  NOT NULL,
  actor        VARCHAR(200) NOT NULL,
  roles        VARCHAR(200),
  client_ip    VARCHAR(64),
  request_id   VARCHAR(64),
  outcome      VARCHAR(24),
  sql_fp       VARCHAR(32),
  fields_json  TEXT,
  instance_id  VARCHAR(64),
  prev_hash    VARCHAR(64),
  hash         VARCHAR(64),
  legal_hold   BOOLEAN      NOT NULL DEFAULT FALSE,
  PRIMARY KEY (event_id),
  CONSTRAINT uk_audit_events_chain_seq UNIQUE (chain_id, seq)
);
```

`legal_hold` 与 `lake_audit.query_text` 的语义一致：为真时任何清理 / 销毁都不许碰；
它必须由独立账号设置（应用账号没有 `UPDATE` 权限），否则「应用自己给自己解封」就没有意义。

索引（单独一个 `52_audit_events_indexes.sql`，与现有 `22_query_indexes.sql` 同风格）：

```sql
CREATE INDEX IF NOT EXISTS idx_audit_events_at ON lake_audit.events(at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_actor_at ON lake_audit.events(actor, at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_event_at ON lake_audit.events(event, at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_sql_fp ON lake_audit.events(sql_fp);
CREATE INDEX IF NOT EXISTS idx_audit_events_request ON lake_audit.events(request_id);
CREATE INDEX IF NOT EXISTS idx_audit_events_hold ON lake_audit.events(legal_hold, at_ms);
```

说明：

- `fields_json` 用 `TEXT` 而不是 Postgres `JSONB`：状态库 DDL 要同时跑 H2 与 Postgres（`StateDbDdl`），
  用标准类型；查询过滤只对**提升为列**的字段做（`actor` / `event` / `outcome` / `sql_fp` / `request_id`），
  其余字段不建索引。
- `event_id` 保持 UUID 字符串（现有 `AuditService.record` 已生成），不改成自增，避免暴露事件总量与顺序。
- `roles` 存逗号分隔（与接口 `X-Forwarded-Roles` 一致），不建关联表；审计查询不按角色做复杂 join。
- 新表登记到 `StateDbTables`（`AUDIT_EVENTS = "lake_audit.events"`）与 `StateDbDdl`；
  **不要**加进 `EPHEMERAL`——审计不是临时态，恢复后必须保留（与 `query_text` 同规则）。
- `hash` / `prev_hash` 在 G04.8 建表时就加，G04.7 只填值，不二次改表。
- **建表与链逻辑的时序**：G04.8（PR A）阶段就写入 `chain_id=instance_id`、`seq`（单实例单线程递增，`(chain_id, seq)` 唯一约束兜底），
  只是 `prev_hash` / `hash` 先置空；G04.7（PR F）上线时从当前链头起算并在验收里明确“F 之前的历史事件无链哈希”。
  不接受 `NOT NULL` 列在 A 阶段无值可写，也不把 `seq` 推迟到 F。
- `ACL`/DB 账号见 §3.7.2：应用连接只 `INSERT/SELECT`；迁移与清理账号分开。

#### 3.8.3 写入路径

```
业务代码 → AuditService.record(event, actor, fields[, context])
              ├── 规范化 fields（现有 sanitize + event_id）
              ├── 提取 context/promoted 字段（roles / client_ip / request_id / outcome / sql_fp / instance_id）
              ├── 写本机 AUDIT logger（降级为兜底，不删）
              └── AuditEventWriter.append(record)  ← 有界队列（默认 10_000）
                        └── AuditEventStore.insert(row)（JDBC，单条 insert）
```

- `AuditEvent` 对外的 `at/event/actor/fields` 形状不变；新列不能在 `record(event, actor, fields)` 里凭空出现：
  由 `RequestIdFilter` / `ApiAuthWebFilter` / `ClientIdentity` 注入 `AuditContext`（`observability/model/`，
  含 `roles` / `client_ip` / `request_id` / `instance_id`），`outcome` / `sql_fp` 由调用方参数或从 fields 提升；
  读出时把新列并入 `fields`。`outcome` 统一小写 `success / error / denied`（现有审计事件里的大小写要归一）。

- `AuditEventWriter`（`Writer` 后缀）用**单线程消费**保证同实例内顺序；批量 `insert` 可配置
  （`batch-size=50`、`flush-ms=200`），但 `seq` / `hash` 仍按单条计算。
- **高价值事件同步写**：`auth.denied`、`auth.failed`、`table.sample`、`audit.read`、`audit.text_access`、`audit.text_hold`、`actuator.write`、`semantic.export`、`query.export`、`export.approval.decided` / `export.approval.consumed` / `export.approval.denied`、`dsar.*`（以代码 `AuditEventWriter.HIGH_VALUE_EVENTS` 为准）
  在请求线程里等待写入（超时 200ms）；失败则写本机日志 + 指标并令健康检查降级，但请求仍成功，**不假装已入库**；
  如果合规要求这些事件不可丢，需把对应动作改为 fail-closed（写失败则请求失败），不能同时要求“不静默降级”和“请求必须成功”。
  普通事件走队列，队列满时丢弃并计数（丢弃本身也要记一条 `audit.dropped` 到本机日志）。
- 数据库不可用：请求不失败（审计不应成为业务单点），但 `/actuator/health` 的 `audit` 组件为 DOWN，
  指标 `lake_audit_write_failed_total` 增长；恢复后从本机日志**不做自动回灌**（避免重复 / 伪造），
  由运维按 `event_id` 人工补录并标记 `source=replay`。
- `AuditBuffer` 保留为「最近事件缓存」供 UI 首屏 / 降级读，**不再是事实源**；
  查询优先走库，库不可用时返回缓存并标 `source=buffer`。
- `instance_id`：启动时生成（hostname + pid + 短随机），用于 `chain_id` 与审计排障。

#### 3.8.4 查询 API：分页、过滤、降级

```
GET /api/audit?limit=100&cursor=<opaque>&actor=alice&event=table.sample
             &outcome=denied&eventId=<uuid>&from=2026-12-01&to=2026-12-16
```

- 新增 `AuditQueryRequest`（Controller 内 record 或 `observability/model/`，GET 用 `@ModelAttribute` 绑定，
  或改 POST + `@RequestBody`；`from` / `to` 用 `LocalDate`），同时新增 `AuditPageView` 作为响应信封。
  `../CODING_STANDARDS.md` 的 ArchUnit `controllerRequestMethodsHaveFewBusinessParams` 要求业务参数 > 2 必须收拢到 `*Request`。
- `limit` 默认 100、上限 500；`cursor` 是 `at_ms:event_id` 的 base64，客户端不解释。
- `eventId` 是精确匹配（主键），用于「拿到一个 ID 反查事件」；与 `from` / `to` 可组合，但不参与游标语义。
- keyset 分页，避免 `OFFSET` 越翻越慢：

```sql
SELECT ... FROM lake_audit.events
WHERE (at_ms < ? OR (at_ms = ? AND event_id < ?))
ORDER BY at_ms DESC, event_id DESC
LIMIT ?;
```

- `from` / `to` 用 `LocalDate`（按 [TIME_SEMANTICS.md](../TIME_SEMANTICS.md) 的 UTC 日标签），
  单页时间范围上限 90 天；超出返回 `AUDIT_RANGE_TOO_WIDE`，提示分段查。
- 响应改成分页信封（破坏性变更，同步改 `lake-ui`）：

```json
{
  "items": [ { "at": "...", "event": "...", "actor": "...", "fields": { "...": "..." } } ],
  "nextCursor": "MTc2...",
  "source": "db",
  "degraded": false
}
```

- `GET /api/audit/sql/{eventId}` 语义不变；`POST /api/audit/sql/{eventId}/hold` 只操作 `lake_audit.query_text`，
  语义也不变（应用账号对该表保留 `UPDATE`）；`lake_audit.events.legal_hold` 不通过服务 API 修改。
  查原文前仍要 `AUDITOR`，读取行为本身写 `audit.read`。
- **查审计也要被审计**：每次 `GET /api/audit` 记 `audit.read`（`actor` / 过滤条件指纹 / 返回条数），
  防止「有人批量导审计」。这条事件同样入库、同样进链。
- 角色：`QUERY` 可看列表（现状如此），`AUDITOR` 可看列表 + 原文；如果要按「审计员只能看、不能查业务」
  收紧，在 `ApiAuthWebFilter` 的路径映射里把 `/api/audit/**` 限定为 `AUDITOR`，并同步前端。

#### 3.8.5 多实例、顺序与去重

- 每个实例一条链（`chain_id=instance_id`），写入串行、无跨实例锁；查询按 `at_ms` 排序，
  同一毫秒内按 `event_id` 兜底，结果稳定。
- 事件 ID 由服务生成 UUID，跨实例不冲突；`INSERT` 主键冲突视为重复（重试幂等），不覆盖。
- 多实例下 `AuditBuffer` 各看各的，这是**预期**；一旦库可用，`GET /api/audit` 不再依赖本实例缓冲。
- 时钟：`at_ms` 用 `Instant.now()`（UTC epoch 毫秒），不做本地时区换算；实例间偏差应在 NTP 范围内，
  链顺序按 `seq` 而非 `at_ms`。

#### 3.8.6 保留、清理与法律留置

- **保留期分键**：审计事件保留期用 `platform.audit.event-retention-days`（默认 180，见 §5.1.1 实现说明：
  清理作业在 spark-batch，和 services 共用 `PlatformConfig`，因此落成共享配置键 `platform.audit.event-retention-days` /
  `LAKE_AUDIT_EVENT_RETENTION_DAYS`，`--retention-days` 可单次覆盖；`lake-service` 的 `application.yml` 不再重复定义无消费方的键）。
  `query_text` 用 `lake.audit.query-text-retention-days`（默认 30）。**不要复用现有 `lake.audit.retention-days`**：
  它当前被 `AuditTextStore` 用作 `query_text` 保留期，直接改值会静默改变原文保留期；旧键在迁移期作为
  `query-text-retention-days` 的别名读取并打 deprecation 日志。
- 清理作业 `AuditRetentionJob`（**spark-batch**，不是服务侧；通过独立维护账号 `platform.audit-db.*` 执行，
  注册到 `LakeJobs` 与 `BatchApp.JOBS`，不进 `--job all`，`RunSemantics.WRITE_BUSINESS`；调度见 §4.3/§4.5）：
  分批删主键子查询选出的行，H2 单测与 Postgres 写法一致：

```sql
DELETE FROM lake_audit.events
WHERE event_id IN (
  SELECT event_id FROM lake_audit.events
  WHERE at_ms < ? AND legal_hold = FALSE
  ORDER BY at_ms
  LIMIT ?
);
```

  每批写 `audit.purged`；`legal_hold=true` 永不删。清理账号与写入账号分开（§3.7.2）。
  **已落地**（2026-12-16）：`spark-batch/.../job/AuditRetentionJob`，选择批次用
  `SELECT event_id, chain_id, seq, hash ... WHERE at_ms < ? AND legal_hold = FALSE AND event <> 'audit.purged'
  AND NOT EXISTS (同链 legal_hold=TRUE 的行) ORDER BY at_ms, event_id LIMIT ?`，
  删的时候用 `DELETE ... WHERE event_id IN (?,...) AND legal_hold = FALSE AND event <> 'audit.purged'`
  （主键列表，H2 单测与 Postgres 同写法）；每批证据写入与删除在同一事务里，失败回滚；
  `legal_hold=true` 所在链整链暂缓清理（避免链中缺 `seq`/断 `prev_hash`），`audit.purged` 证据行永不参与后续保留期清理；
  哈希 canonical / SHA-256 与 JSON 序列化共用 `platform-common` 的 `AuditChainHash`（两侧不漂移）。
  `audit.purged` 写入每次运行自己的链 `retention-<runId>`（seq 1..n 串联，同样可验），
  `fields_json` 带 `chain_id`（被删链）、`last_seq`、`last_hash`、`rows`、`to_ms`、`retention_days`、`approval`、`run_id`；
  `AuditChainService.verify` 对首条 `seq>1` 的事件先查库里的 `seq-1` 行，查不到再按证据里
  `last_seq == seq-1` 的 `last_hash` 对齐（证据被改或缺失仍报 `prev-hash-mismatch`）。
  维护账号 `lake_audit_maintenance` 的授权：`SELECT, INSERT, DELETE`（`REVOKE UPDATE, TRUNCATE`）；
  配置键 `platform.audit-db.{url,user,password}`（环境变量 `LAKE_AUDIT__DB_URL` / `LAKE_AUDIT__DB_USER` / `LAKE_AUDIT__DB_PASSWORD`），
  密码必填（缺了 `IllegalStateException`）。运维命令：
  `bin/dev-batch.sh --job audit-retention [--retention-days 180]`（dry-run 只统计）/
  `--execute --approval <ticket> [--batch-size 1000]`。归档到对象锁桶本期未做。
- 删除是**唯一**允许的变更操作，必须由独立账号执行（§3.7.2）；应用账号没有 `DELETE`。
- `legal_hold` 由合规用独立账号 / 工单设置；`lake_audit.events.legal_hold` 本期不通过服务 API 修改（应用账号对 `events` 无 `UPDATE`）；`query_text` 的 hold 接口保持现状。
- 归档：到期前导出到对象锁桶（NDJSON + 每日 root hash），保证「热库删了还能查」；
  查询接口对归档数据不透明，需另开离线查询流程（本期不做）。

#### 3.8.7 迁移、兼容与回滚

- 新增 `51_audit_events.sql` / `52_audit_events_indexes.sql`；`StateDbTables` / `StateDbDdl` 登记，
  `StateDbDdlTest` 守卫「模板里的表名与常量一致」。
- **历史事件默认不回填**：本机 `../../logs/audit.log` 只做可选的一次性导入（按行解析、标 `source=import`、
  `chain_id=import-<date>`），导入不是必须项；导入后仍以库为准。回填脚本放 `bin/audit-import.sh`，
  默认 dry-run，必须显式 `--execute`。
- 双写期：先「文件 + 库」双写，观察一周指标；确认库稳定后再把 `GET /api/audit` 切到库，
  文件保留为兜底。回滚只需把 `lake.audit.store=file`，不删表、不改事件模型。
- 保留 `AuditEvent` 的 JSON 形状（`at` / `event` / `actor` / `fields`），前端只多一个分页信封，
  不重写时间线组件。

#### 3.8.8 验收

- 重启服务后，`GET /api/audit?limit=500` 仍能查到重启前的事件；两个实例写入的事件都能查到。
- 单次查询超过 200 条：`limit=500` 返回 500 条 + `nextCursor`；继续翻页无重复、无遗漏。
- 过滤：按 `actor` / `event` / `outcome` / 时间范围组合查询，结果与数据库直查一致。
- 停掉数据库：`GET /api/audit` 返回 `source=buffer` + `degraded=true`，业务接口不 500；
  恢复后新事件继续入库。
- 新增事件类型 `table.sample` / `actuator.write` / `dsar.erased` 能在库中按 `event` 过滤到。
- `AuditRetentionJob` 不删 `legal_hold=true`；每次清理留 `audit.purged` 且可校验。

测试建议：

| 测试 | 覆盖 |
|---|---|
| `AuditEventStoreTest` | 插入 / 主键冲突幂等 / keyset 分页 / 时间范围 / `actor` + `event` 过滤 / `nextCursor` 无重复 |
| `AuditEventWriterTest` | 队列满丢弃计数、批量 flush、高价值事件同步写、DB 异常降级 |
| `AuditControllerTest` | `limit` 上限、`from > to`、超 90 天范围、`source` / `degraded`、`audit.read` 落库 |
| `AuditQueryServiceTest` | 分页游标、`limit` 上限、时间范围、`audit.read`、库不可用降级缓冲与游标翻页 |
| `StateDbDdlTest`（扩展） | `lake_audit.events` 在模板与 `StateDbTables` 中一致；不在 `EPHEMERAL` |
| `AuditChainTest` | 链连续性、`prev_hash`、并发同链串行、锚点校验（G04.7） |

## 4. 变更清单汇总

### 4.1 SQL / ops 表

**状态库（`../../lake-service/src/main/resources/sql/state`，由 `StateDbDdl` 装载）**

| 文件 | 内容 |
|---|---|
| `51_audit_events.sql` | `lake_audit.events`（§3.8.2），含 `chain_id` / `seq` / `hash` 列 |
| `52_audit_events_indexes.sql` | `at_ms` / `actor+at_ms` / `event+at_ms` / `sql_fp` / `request_id` 索引 |
| `54_audit_anchors.sql` | `lake_audit.anchors`（锚点哈希 + 签名 + 覆盖窗口） |
| `55_dsar_requests.sql` | `lake_batch.dsar_requests`（工单状态机；服务写，**不进** `EPHEMERAL`） |

新表全部登记 `StateDbTables`（`AUDIT_EVENTS` / `AUDIT_ANCHORS` / `DSAR_REQUESTS`），`StateDbDdlTest` 对齐；
`EPHEMERAL` 只增临时态表，**审计表绝不进 `EPHEMERAL`**（恢复后必须保留）。
数据库账号：`lake-service` 的审计存取走 `auditJdbc`（`lake_audit_app`，仅 `INSERT/SELECT` events），
DDL 由迁移账号执行；`AuditTextStore` / `AuditEventStore` 启动不再跑 `CREATE TABLE`（见 §3.7.2）。

**湖侧（`../../platform-common/src/main/resources/sql/ddl`，由 `LakeTables` 装载）**

| 文件 | 内容 |
|---|---|
| `90_ops_pii_findings.sql` | `ops.pii_findings`（§3.5.3） |
| `95_ops_dsar.sql` | `ops.dsar_actions`（执行证据；`request_id` 关联状态库工单，§3.6.3） |
| `96_ops_merchant_scope.sql` | 行级策略基线：`ops.merchant_scope(merchant_id, trino_user, granted_by, valid_from_ms, valid_to_ms)`；只授权给 `filter_environment` 的 principal |

登记到 `SqlResources` 并补 `SqlResourcesTest`；表名进 `LakeTables` 的 ops 清单。
生产若改用 OPA / Ranger，`96` 只作为迁移期的策略数据，不长期保留在湖里。

`../../infra/trino/auth/rules.json` 的改动不是「新增表」，而是授权模型（见 §3.2.4）：
保持 **system-level** file AC 形态；加 `impersonation`、规则从 demo 用户名迁到 `group`（`role` 仅作补充）、
`lake_query` 对基础表只保留 `GRANT_SELECT`（不加 `SELECT`，语义见 §3.2.4）、
给明细表加 `filter`（table rule）与 `columns[].mask_environment`、用显式资源清单替代 `.*_masked` 这类命名正则
（或迁到 OPA / Ranger）；`lake_policy` 给 `ops.merchant_scope` 等策略表 `SELECT + GRANT_SELECT`（POC 确认），
`lake_pii_scan` 只给扫描所需只读权限。

### 4.2 Java

| 类型 | 位置 | 角色 / 职责 |
|---|---|---|
| `AuditEventStore` | `server/observability/store/` | `Store`：`lake_audit.events` 的插入与 keyset 查询；走 `auditJdbc`（`lake_audit_app`） |
| `AuditEventWriter` | `server/observability/store/` | `Writer`：有界队列、批量 flush、单实例串行、降级计数 |
| `AuditQueryService` | `server/observability/service/` | `Service`：解析过滤 / 游标 / 时间范围，校验上限 |
| `AuditPageView` | `server/observability/model/` | `View`：`items` / `nextCursor` / `source` / `degraded` |
| `AuditQueryRequest` | `server/observability/model/`（或 Controller 内 record） | `*Request`：GET query 绑定或 POST body；含 `limit/cursor/actor/event/outcome/eventId/from/to`，日期用 `LocalDate` |
| `AuditContext` | `server/observability/model/` | 写入上下文：`roles` / `client_ip` / `request_id` / `instance_id`，由过滤器和 `ClientIdentity` 注入 |
| `AuditChainService` | `server/observability/service/` | `Service`：链校验、断点定位、锚点比对 |
| `AuditAnchorJob` | `spark-batch/.../job/` | `Job`：读取事件链头 → Merkle root → KMS 签名 → 写锚点 + WORM；用独立维护账号 `platform.audit-db.*`（不是服务应用账号） |
| `AuditRetentionJob` | `spark-batch/.../job/` | `Job`：分批清理过期且非 `legal_hold` 的事件；`RunSemantics.WRITE_BUSINESS`；用清理账号；登记 `LakeJobs` / `BatchApp.JOBS` |
| `AuditEvent` | 现有 | 对外形状不变（`at` / `event` / `actor` / `fields`）；新列由 `AuditContext` / 提升字段写入，读出时并入 `fields`，前端无需改时间线 |
| `AuditService` | 现有 | 改成「规范化 + 上下文列提取 + 本机日志 + Writer」；`record` 仍返回 `event_id`，新列通过可选上下文或重载传入 |
| `AuditBuffer` | 现有 | 降级为最近事件缓存；不再作为 `GET /api/audit` 的唯一来源 |
| `AuditController` | 现有 | 分页查询 + 过滤 + `audit.read` 事件；列表用 `AuditQueryRequest` + `AuditPageView`；原文接口不变，hold 只操作 `query_text` |
| `ApiAuthWebFilter` | 现有 | 加角色允许列表、未知角色丢弃、`X-Auth-Signature` / `X-Auth-Timestamp` 校验（含共享重放缓存）、可刷新密钥集 |
| `ClientIdentity` | 现有 | 信任代理列表 + `Forwarded` 解析；解析失败回退 socket 并标注来源 |
| `LakeConfiguration` | 现有 | Hikari 池只留 `internalTrinoDataSource`（`lake_internal`）与 `lake_auditor` 池；用户查询连接由 `ImpersonationExecutor` 按请求创建；新增 `auditJdbc`（审计应用角色）与 Spark 维护连接配置；密钥解析、`/api/config` 脱敏 |
| `ImpersonationExecutor` | `server/query/service/` | `Executor`：按请求创建 `lake_query` + `sessionUser=<actor>` 短连接，执行完/异常即关闭；不再用 Hikari 池借出后 reset |
| `QueryService` | 现有 | 用户查询走 `ImpersonationExecutor`（`lake_query` principal）；内部轮询仍走 `lake_internal` |
| `MaskingCatalog` | 现有 | 增加「已分类 / 未分类」查询与 `PiiCoverageTest` 的判定入口；仍作为人工覆盖层 |
| `PiiDiscoveryJob` | `spark-batch/.../job/` | `Job`：列名 + 值模式 + 血缘扫描，写 `ops.pii_findings`；只读，principal `lake_pii_scan`，登记 `LakeJobs` / `BatchApp.JOBS` |
| `DsarService` / `DsarStore` | `server/governance/{service,store}/` | 受理、状态机、审批、证据包；`DsarStore` 为接口、实现 `JdbcDsarStore`；工单读写 `lake_batch.dsar_requests`，`ops.dsar_actions` 只读；不直接删数据 |
| `DsarExportService` | `server/governance/service/` | 只读定位 + NDJSON / manifest 导出 |
| `DsarEraseJob` | `spark-batch/.../job/` | 行删 + 可选快照过期 + 孤儿清理；`RunSemantics.WRITE_BUSINESS`；写 `ops.dsar_actions`；登记 `LakeJobs` / `BatchApp.JOBS` |
| `SecretStore` | `platform-common/.../config/` | `Store`：`env://` / `file://` 引用解析与刷新；接口 + `EnvSecretStore` / `FileSecretStore` 实现；服务与批作业共用；接入 `PlatformConfig` 与 Spring 配置绑定 |
| `PlatformConfig` | 现有 | 新增 `trinoInternalUser()` / `trinoAuditorUser()` / `trinoPiiScanUser()`（默认回退到 `trinoUser()`）与 `auditDb` 连接配置；`lake_policy` 只写 `rules.json`，不设服务 Getter；`platform.s3.*` / `lake.audit.*` 走 `SecretStore` 解析（会波及 `spark-batch` 的依赖与 `../../bin/dev-batch.sh` 的 `-Dplatform.s3.*` 覆盖路径，见 §4.4） |
| `StateDbTables` / `StateDbDdl` | 现有 | 新表常量与模板装载；启动不再执行 DDL，迁移账号执行 |
| `LakeProperties` | 现有 | `Security`（trusted proxies / signature / secrets / auditor sample switch）、`Audit`（store / queue / anchor / event+query_text 两个保留期）、`Dsar`（含 subject HMAC/加密密钥引用）配置 |

命名遵守 [NAMING.md](../NAMING.md)：持久化一律 `Store`，写回一律 `Writer`，批作业一律 `Job`；
`ImpersonationExecutor` 是执行器，不叫 `Handler` / `Manager`。`SecretStore` 按 `Store` 角色命名
（不再使用没有角色后缀的 `SecretSource`，也不需要单独的命名提案 PR）。

### 4.3 脚本与基础设施

| 文件 | 内容 |
|---|---|
| `../../infra/trino/auth/rules.json` | system-level file AC 授权模型：`impersonation`、`group` 规则（`role` 仅作补充）、基础表默认拒绝、行过滤（table rule `filter`）、列掩码（`columns[].mask_environment`）、显式视图清单、`lake_policy` / `lake_pii_scan` 最小权限；保持挂在 `/etc/trino/access-control.properties`（catalog 级不支持 `role` / `impersonation`） |
| `../../infra/trino/auth/access-control.properties` | 继续用 `file` 做基线；生产切 `opa` / `ranger` 的说明与开关 |
| `../../infra/trino/auth/password-authenticator.properties` | LDAP / OIDC 模板；生产 ldaps + 可信 CA |
| `infra/opa/`（新增） | 策略骨架：输入 `current_user` / groups / resource / columns，输出 allow + filter + mask；带单测样例 |
| `../../infra/gateway`（新增） | oauth2-proxy / Envoy 示例：剥离身份头、组 → lake 角色/Trino 组映射、`X-Auth-Shared-Secret` / `X-Auth-Signature` / `X-Auth-Timestamp` 注入 |
| `../../scheduler/README.md` / crontab / Airflow | 增加每小时 `audit-anchor` 与按保留窗口的 `audit-retention` 调度（只跑一处，不与服务侧重复） |
| `infra/vault/README.md`（新增） | Vault Agent / ESO 挂载路径、K8s SA 认证、轮转步骤；不存真实密钥 |
| `../../infra/docker-compose.security.yml` | 加 gateway / OPA / Vault（dev 模式）服务，端口与依赖写清 |
| `../../bin/audit-verify.sh` | 调 `AuditChainService`（或直接 curl 管理端点）校验窗口；断链退出码 4 |
| `bin/audit-import.sh` | 从 `../../logs/audit.log` 一次性导入；默认 dry-run，`--execute` 才写 |
| `bin/dsar.sh` | `request` / `approve` / `export` / `erase` / `verify`；默认 dry-run，删除要 `--approval` |
| `../../bin/security-smoke.sh` | 无密钥 / 伪造头 / 分析组用户查基础表被拒 / 审计分页的自动化冒烟；可直接进 CI |
| `../../.github/workflows/ci.yml` | 加明文密钥 grep、`security-smoke.sh`、审计 / 授权相关单测 |

`bin/dsar.sh` 与 `../../bin/backup.sh` 一样是编排入口，不内联 SQL；DSAR 的实际删除必须走
`DsarEraseJob`（可审计、可重试），脚本只负责传参与记录。

### 4.4 配置

```properties
# 认证（服务侧）
lake.security.mode=external
lake.security.trusted-proxies=10.0.0.0/8,172.16.0.0/12
lake.security.shared-secret=file:///var/run/secrets/lake/gateway_shared_secret
lake.security.shared-secret-previous=file:///var/run/secrets/lake/gateway_shared_secret_old
lake.security.external.signature-required=true
lake.security.external.signature-window-seconds=60
lake.security.roles-allowed=QUERY,ANALYST,AUDITOR,BATCH,OPS
lake.security.auditor-sample-enabled=false
lake.security.auditor-sample-ttl-seconds=3600

# 对象存储凭据（与 §3.4.2 一致；PlatformConfig 与 spark-batch 共用同一 SecretStore 解析）
platform.s3.access-key=file:///var/run/secrets/lake/s3_access_key
platform.s3.secret-key=file:///var/run/secrets/lake/s3_secret_key

# 引擎身份与 principal
platform.trino.user=lake_query                 # 现有 PlatformConfig.trinoUser() 复用
platform.trino.internal-user=lake_internal     # 新增 getter：后台轮询
platform.trino.auditor-user=lake_auditor       # 新增 getter：仅采样路径
# lake_policy 是 Trino filter_environment 求值身份，只写 rules.json，不是服务 JDBC 账号
platform.trino.pii-scan-user=lake_pii_scan     # 新增 getter：PiiDiscoveryJob 若走 Trino/JDBC 的扫描 principal
lake.query.impersonation-enabled=true          # 用户查询按请求建连接
lake.query.impersonation-max-connections=4     # 独立并发上限，不按用户建池

# 审计存储
lake.audit.store=db                 # db | file
platform.audit.event-retention-days=180  # 审计事件（spark-batch 清理作业也读这同一个共享键）；--retention-days 可覆盖
lake.audit.query-text-retention-days=30  # query_text；旧 retention-days 作兼容别名
lake.audit.queue-capacity=10000
lake.audit.batch-size=50
lake.audit.flush-ms=200
lake.audit.write-timeout-ms=200
lake.audit.page-max-days=90
lake.audit.anchor-uri=s3a://lake-audit-anchor/prod

# DSAR
lake.dsar.sla-days=30
lake.dsar.export-ttl-hours=24
lake.dsar.erase-history-enabled=false
lake.dsar.subject-hmac-key=file:///var/run/secrets/lake/dsar_subject_hmac
lake.dsar.subject-enc-key=file:///var/run/secrets/lake/dsar_subject_aes
lake.dsar.subject-enc-key-id=v1

# Spark 审计维护作业（audit-anchor / audit-retention）独立状态库账号
platform.audit-db.url=jdbc:postgresql://localhost:5432/metastore
platform.audit-db.user=lake_audit_maintenance
platform.audit-db.password=file:///var/run/secrets/lake/audit_db_password

# 密钥
lake.secret.provider=file
lake.secret.dir=/var/run/secrets/lake
lake.secret.refresh-seconds=5
```

`../../conf/platform.properties.example` 增加注释：生产禁止明文密钥、`external` 必须配可信代理，并补
`platform.s3.*` 的 `file://` 示例；`conf/platform.fixture.properties` 保持 `local` + `file` 审计，避免本地演示依赖
Vault / 外部密钥服务（本地状态库仍是本地 Postgres，`state.user=hive` 为超级用户；未配置 DB 角色授权时不宣称 append-only）。

`PlatformConfig` 改造的连带影响要一起处理：它是批作业与服务共用配置，`platform.s3.*` 改 `file://` 后，
`../../spark-batch/pom.xml` 需要依赖 `platform-common` 里的 `SecretStore`（确认无新增外部依赖），
`bin/dev-batch.sh` 传入的 `-Dplatform.s3.access-key=...` / `-Dplatform.s3.secret-key=...` 要么改成引用或环境变量，
要么在启动参数解析处统一走 `SecretStore`，否则本地/CI 批作业会拿到字面量 `file://...` 而失败。

### 4.5 文档与监控

- [SECURITY.md](../SECURITY.md)：修 §5 的矛盾；把「AUDITOR 需要给 `lake_service` SELECT」改成独立 principal；
  补可信代理、角色映射、行级过滤、密钥轮转。
- [OBSERVABILITY.md](../OBSERVABILITY.md)：审计改为「DB 为主、文件兜底」；补分页 / 过滤 / 链校验 / 锚点。
- [PRODUCTION_GAP.md](PRODUCTION_GAP.md)：G04 段落已有本文件链接（确认保留并与本文同步）。
- [AGENTS.md](../../AGENTS.md)：G04 文档指针已存在（确认保留）；§4.1 命名规则补 `Store` / `Job` 的新范本与新增 `AuditContext` / `AuditQueryRequest`。
- [ERROR_CODES.md](../ERROR_CODES.md)：在 `ErrorCode` 登记 `AUDIT_RANGE_TOO_WIDE`、`AUDITOR_SAMPLE_DISABLED` 等新错误码，用 `ERROR_CODES_GENERATE=true bin/test.sh -pl lake-service -Dtest=ErrorCodeDocsTest` 重新生成文档（CI 会比对，不要手改）。
- `../../scheduler/README.md` / `scheduler/airflow`：补每小时 `audit-anchor` 与 `audit-retention` 调度；新作业注册到 `LakeJobs` / `BatchApp.JOBS`，不进 `--job all`。
- [BACKUP_RESTORE.md](../BACKUP_RESTORE.md)：恢复后「先验审计链、再提供服务」与 DSAR 重放步骤。
- [TIME_SEMANTICS.md](../TIME_SEMANTICS.md)：不新增时区规则；DSAR / 审计查询一律用 UTC 日标签。
- [bin/README.md](../../bin/README.md)：新脚本与危险参数（`--execute` / `--erase-history` / `--approval`）。
- [lake-ui](../../lake-ui)：审计页面改分页信封 + 过滤条件；AUDITOR 采样按钮的可见性按角色收紧。

监控建议：

| 指标 | 含义 | 告警 |
|---|---|---|
| `lake_auth_denied_total{reason}` | 认证 / 角色拒绝 | `bad-shared-secret` 突增；网关剥离头配置验收失败（服务侧没有 `spoofed-role` 原因） |
| `lake_audit_write_failed_total` | 审计写入失败 | 任何持续增长 |
| `lake_audit_queue_depth` | 写队列积压 | 接近容量 |
| `lake_audit_chain_break_total` | 链校验断点 | 任何一次 |
| `lake_audit_anchor_age_seconds` | 最近锚点距今 | 超过 2 倍锚点周期 |
| `lake_pii_unclassified_tables` | 未分类且可被非 owner 读的表 | > 0 |
| `lake_dsar_open_requests` / `lake_dsar_sla_breach_total` | 未结请求 / 超 SLA | 超 SLA 立即告警 |
| `lake_secret_rotation_age_seconds` | 密钥距上次轮转 | 超过策略上限 |

## 5. PR 拆分与顺序

| PR | 内容 | 依赖 | 独立验收 |
|---|---|---|---|
| P | **G04.2 开工前置 POC（先做，结论回填 §3.2 / §8）**：双 LDAP/OIDC 用户 → 双 group → 同一 `*_masked` 视图行数不同；`user=lake_query` + `sessionUser=alice` 下 `current_user` 与组声明；`SECURITY DEFINER` 视图、filter/mask 求值顺序、`filter_environment` 的 `SELECT+GRANT_SELECT`；产出 `TrinoIdentityPocTest` + POC 记录 | —（可在 Trino security profile 独立做，不依赖服务改造） | 结论明确：B 方案成立，或转 A / OPA / Ranger |
| A | **G04.8 集中审计库**：`lake_audit.events` + 索引 + `AuditEventStore` / `AuditEventWriter` / `AuditQueryService` / `AuditQueryRequest` / `AuditContext` / `AuditPageView` + `GET /api/audit` 分页 + 上下文列（roles/client_ip/request_id/outcome/sql_fp）+ `chain_id/seq` 生成 + 降级 + `StateDbTables` / `StateDbDdl` + `auditJdbc` + 测试 | —（可与 B 并行开发，验收在 B 之后） | 重启 / 双实例后旧事件仍可查；`limit=500` 可用；库挂时降级不 500；新列有值 |
| B | **G04.1 认证加固**：可信代理、`Forwarded` 解析、角色允许列表、签名 / 时间戳与共享重放缓存（可选）、配额按 actor、`security-smoke.sh`、`../SECURITY.md` §5 修正 | — | 伪造头无效；无密钥 401；两个用户配额互不影响 |
| C | **G04.2 引擎身份与默认拒绝**（POC 通过后才开工）：IdP 组 → lake 角色/Trino 组映射；按 POC 结论落地 `ImpersonationExecutor`（B）或 token exchange（A）；`lake_internal` 池；`impersonation` + `group` 规则（system-level AC）；`analyst` 去基础表 `SELECT`；行过滤 / 列掩码；`ImpersonationExecutorTest` + Trino 集成 `TrinoIdentityPocTest` | P（必须）、B（真实 actor 可信） | `current_user` = 登录人；组规则生效；analyst 基础表被拒；两用户行集合不同（Trino 集成验证，不由单测冒充） |
| D | **G04.3 去明文后门**：`lake_auditor` 独立 principal + 采样路径独立池 + `AUDITOR_SAMPLE_DISABLED` 生产开关与自动过期 + 审计字段 `principal` / `access` | B（不依赖 C，可在 POC 期间并行） | `/api/query` 读不到明文；采样成功且留痕；非 AUDITOR 请求 403；关闭开关 403 |
| E | **G04.4 密钥管理**：`SecretStore`（`env://` / `file://`，接入 `PlatformConfig` 与 Spring 配置绑定）、`/api/config` 不显示密钥、`shared-secret` 双密钥轮转、`key_registry` 元数据、启动 fail fast、CI 明文 grep | B（shared-secret 刷新） | 配置无明文；轮转不重启；删密钥启动失败 |
| F | **G04.7 审计防篡改**：`lake_audit_app` 与维护/清理账号授权、全字段哈希链、`AuditAnchorJob` / `AuditRetentionJob`（`platform.audit-db`，登记 `LakeJobs` / `BatchApp`）、WORM 锚点、`AuditChainService` + `../../bin/audit-verify.sh` | A + E（签名密钥） | 应用账号不能 UPDATE/DELETE；改任意 canonical 字段能被检出；锚点不可被应用删除 |
| G | **G04.5 PII 发现**：`PiiDiscoveryJob` + `lake_pii_scan` principal + `ops.pii_findings` + triage + 候选视图 / 掩码生成（dry-run）+ `PiiCoverageTest` | G06（目录 / 血缘） | 新表自动打标；未分类默认拒绝；不新增 Java 硬编码（视图/规则走 PR，不是「不发版」） |
| H | **G04.6 DSAR**：`DsarService` / `DsarStore` / `DsarEraseJob`（`WRITE_BUSINESS`）/ 导出 + `ops.dsar_*` + 不可回滚 DSAR 台账 + `bin/dsar.sh` + 恢复校验后重放 | C（行级定位）+ G03（备份门 / 恢复） | 访问权导出可校验；删除权走完并留证；`legal_hold` 不误删；恢复后旧主体不可见 |

顺序建议：**P（POC）∥ A → B → C → E → F**，D 可在 B 之后并行，G / H 在 C 之后并行。
A 先做，是因为它不依赖 IdP、也不改授权，却直接消掉「审计只有 200 条」这个合规硬伤；
B 之后 A 的 `actor` 才真正可信，所以 A 的**验收**放在 B 后面，不阻塞开发。
**P 是 C 的硬门禁**：POC 结论未回填前，C 只能做不依赖冒充的部分（`lake_internal` 拆池、规则收紧前的准备）。

> 不要把 G04.2 做成「服务侧再写一套行级过滤」。只要引擎没按人求值，服务侧过滤只是
> `/api/query` 这一条入口的补丁，BI / CLI 仍然绕得过去。C 的核心是身份下推，不是 SQL 改写。

### 5.1 最小实现（只有一周时先做这三块）

最小目标只有一条闭环（先消掉最硬的合规伤，不押在未验证的 POC 上）：

> **认证身份可信、外部模式有失败限速 → 审计重启不丢、能翻页 → 审计只追加、可验链 → 文档不再自相矛盾。**

| # | 做什么 | 关键文件 | 验收 |
|---|---|---|---|
| 1 | **审计落库 + 分页**：`lake_audit.events`、`AuditContext` 新列、Writer、`AuditQueryRequest` + `GET /api/audit` keyset 分页；本机文件保留 | `sql/state/51_*`、`AuditEventStore` / `AuditEventWriter` / `AuditController` | 重启后能查到旧事件；`limit=500` + `nextCursor` 无重复；新列有值 |
| 2 | **认证头契约**：网关剥离清单 + 服务侧角色允许列表 + 可信代理 + `AuthAttemptGuard` 扩到账号/IP 并接入 `external` | `ApiAuthWebFilter`、`ClientIdentity`、`AuthAttemptGuard`、`../../infra/gateway` | 伪造 `X-Forwarded-*` 无效；审计 `client_ip` 是真实客户端；错误密钥被限速 |
| 3 | **审计只追加 + 最小链校验**：`lake_audit_app` 授权回收 `UPDATE/DELETE`；全字段 canonical 哈希（不以 `FOR UPDATE` 取链头）；`prev_hash` / `hash` + `../../bin/audit-verify.sh` | `sql/state/51_*`、`AuditChainService` | 生产 Postgres profile 下应用账号改不了；手工改 `actor/roles/client_ip/seq` 等任意字段能被检出 |

#### 5.1.1 落地状态（2026-12-16）

三块已实现并通过门禁（`mvn validate` + `../../bin/test.sh` 全 reactor + 真实服务实跑 `bin/security-smoke.sh` / `bin/audit-verify.sh` / `bin/smoke.sh`）：

| # | 落地内容 | 与设计的差异（实情） |
|---|---|---|
| 1 | `sql/state/51_audit_events.sql` + `52_audit_events_indexes.sql`；`StateDbTables.AUDIT_EVENTS` / `StateDbDdl.auditEvents()` / `auditEventsIndexes()`；`AuditContext` / `AuditEventRow` / `AuditQueryRequest` / `AuditPageView` / `AuditCursor`；`AuditEventStore` / `AuditEventWriter` / `AuditQueryService`；`GET /api/audit` keyset 分页（`limit` ≤ 500、`nextCursor`、`from`/`to` 用 `LocalDate`、90 天上限 `AUDIT_RANGE_TOO_WIDE`、降级 `source=buffer`）；`audit.read` 入库；`auditJdbc` 拆池；`/actuator/health` `audit` 组件 | 本地仍默认 `lake.audit.auto-ddl=true`（应用账号跑 `CREATE TABLE`，因为仓库没有迁移 runner）；生产需设 `lake.audit.auto-ddl=false` + 迁移账号建表，此时 `AuditEventStore` 与 `AuditTextStore`（已改走 `auditJdbc`）都只做 `SELECT` 探测、不执行 DDL（`../../infra/postgres/audit_roles.sql` 提供角色授权）——即“启动不再跑 DDL”仅在生产配置下成立。`query_text` 的新旧保留期键（`query-text-retention-days` / 旧 `retention-days`）做成了兼容别名 + 弃用日志；只给 `from` 或只给 `to` 时自动补成有界窗口（`to` 缺省今天 UTC / `from` 缺省 `to-(maxDays-1)`）再校验上限；降级缓冲同样按 cursor 翻页；`outcome` 过滤大小写不敏感 |
| 2 | `ApiAuthWebFilter`（`missing-shared-secret` / `bad-shared-secret` / `missing-identity` / `invalid-identity` / `unknown-role` / `insufficient-role` / 角色允许列表 / `external` 限制限速）；`ClientIdentity` + `TrustedProxyCatalog`（`lake.security.trusted-proxies` + `Forwarded` / `X-Forwarded-For`，最右侧非可信跳，失败回退 socket）；`AuthAttemptGuard` 账号+IP 与 IP 两维度；`../../infra/gateway/README.md` 剥离清单 + nginx 示例；`bin/security-smoke.sh`（external 下验 reason 矩阵、actor 归因、`client_ip` 归因：`SMOKE_TRUSTED_PROXY=1` 期望 `forwarded`+最右非可信跳，默认期望 `socket` 且伪造头被忽略；`SMOKE_RATE_LIMIT=1` 验错密钥 5 次 → 429 `AUTH_RATE_LIMITED`） | `X-Auth-Signature` / `X-Auth-Timestamp`（加固档）**未实现**（设计里本身就是可选加固档，对应 fail-closed 矩阵里的 `stale-signature`/`replay` 两行）；`gateway` 审计字段读取可选头 `X-Gateway-Id`（不在原头契约表里）；限速默认 5 次/60s 窗口、计数在进程内存（多实例不共享）；成功登录只清账号桶不清 IP 桶；external 错误共享密钥只按 IP 计数（没有全局 `gateway` 账号桶，一个 IP 失败不会锁死其他 IP），成功请求也不重置 IP 桶；桶数到上限只淘汰最旧一条而非整表清空；`X-Forwarded-User` 已加 `^[A-Za-z0-9._-]{1,64}$` 白名单；过滤器的审计写入卸到 blocking 调度器；`appendSync` 超时会取消尚未开写的队列项（不双计失败/写入指标，已入写的由写线程按真实结果计一次） |
| 3 | `AuditChainService`（全字段 canonical + SHA-256，`prev_hash` / `hash` 入库时填充，不用 `SELECT ... FOR UPDATE`，`(chain_id, seq)` 唯一约束 + 重试，含缓存链头 `seq=0` 时的首次写冲突）；`GET /api/audit/verify`（AUDITOR）+ `../../bin/audit-verify.sh`（断链退出码 4 并打印断点；自动识别 local/external，支持 `AUDIT_SHARED_SECRET`）；`infra/postgres/audit_roles.sql`（`lake_audit_app` 仅 `INSERT`/`SELECT`，`REVOKE UPDATE/DELETE/TRUNCATE/CREATE`）+ `bin/infra.sh audit-roles`（一条命令建角色）+ `bin/audit-append-only-check.sh`（以应用账号逐项验收，不通过退出 4）；`AuditChainTest` 验证改 `actor`/`roles`/`client_ip`/`request_id`/`outcome`/`seq`/`at_ms`、`fields_json.event_id` 与列不一致与删行都能检出；`AuditAppendOnlyGuardTest` 静态扫源码禁 `UPDATE/DELETE/TRUNCATE/ALTER/DROP lake_audit.events` 与 `FOR UPDATE` | 外部锚点 / WORM / KMS 签名（F 后半）与 `AuditAnchorJob` **未做**；**没有 DB 角色授权时（本地 `state.user=hive` 超级用户）不能声称 append-only**；无外部锚点时能重算整条链，不能对外宣称防篡改。**验链盲区（已知限制）**：① 删掉整条链或链尾时 `chainIdsInWindow` 看不到该链，会被报 continuous（只能发现窗口内改行 / 缺中间行 / 删首条）；② `expectedPrevHash` 信任同库 `audit.purged` 里的 `(last_seq,last_hash)`，拥有维护账号 DELETE+INSERT 的人删任意前缀并伪造一条 `audit.purged` 即可通过；两者都需要外部锚点/WORM 才能封住。已在本机 Postgres 跑过 `audit_roles.sql` 验过：`lake_audit_app` 下 UPDATE/DELETE/TRUNCATE/CREATE/ALTER 全部 permission denied，而服务（`auto-ddl=false`）读写与链校验正常 |
| 4 | 保留期清理落地（§3.7.5 / §3.8.6）：`platform-common` 的 `AuditChainHash`（两侧共用 canonical / SHA-256 / 规范 JSON）；`spark-batch/.../job/AuditRetentionJob`（`LakeJobs.AUDIT_RETENTION="audit-retention"`，cliOnly，不进 `--job all`，不取业务表租约）；默认 dry-run，`--execute` 必带 `--approval`（退出码 4）；维护账号 `lake_audit_maintenance`（`SELECT, INSERT, DELETE`，无 `UPDATE`）；每批在同一事务里先写 `audit.purged` 证据行（链 `retention-<runId>`）再删（删除失败回滚证据）；`audit.purged` 证据行自身不参与保留期清理；链内存在 `legal_hold=true` 时整链暂缓清理（不在保全行前后删出永久缺口）；`AuditChainService.verify` 靠证据里的 `(last_seq, last_hash)` 对齐删前缀后的首条；`AuditRetentionJobTest`（H2）+ `AuditChainTest`（清理后对齐 / 证据被改仍断链）；真实 Postgres 实跑：dry-run（待删 3 / 保全 2）→ `--execute`（删 3 写 1 条 `audit.purged`）→ 删前缀链的 `seq 3` 首条靠证据对齐后 `../../bin/audit-verify.sh` 退出 0；抽掉证据行后同一命令退出 4（`prev-hash-mismatch`）；维护账号 `UPDATE` 被拒 | 归档到对象锁桶未做；`AuditAnchorJob` / 外部锚点未做（仍不能对外宣称防篡改）；调度未接入仓库内 Airflow DAG（只在 `../../scheduler/README.md` crontab 示例里给了一行）；`AuditRetentionJob` 只在 `spark-batch` 单测（H2）与本地 Postgres 验收，CI 只跑 `audit-retention` dry-run（受限维护账号），不跑 `--execute`；保留期键统一为共享 `platform.audit.event-retention-days`（`LAKE_AUDIT_EVENT_RETENTION_DAYS` / `--retention-days`），不再有 `lake.audit.event-retention-days` 这个无消费方的 Spring 键；`--run-id` 先截断 64 字符再参与 canonical/request_id，同 run-id 重跑会续写 `retention-<runId>` 证据链而不是撞 `(chain_id, seq)` |

**§5.1 表内验收逐条实测（2026-12-16）**：

| 验收项 | 结果 |
|---|---|
| 重启后能查到旧事件 | ✓ 重启前 `audit/verify` 12 链 / 135 行，重启后同窗口 13 链 / 136 行（多出的是新实例自己的链），`source=db`；`../../logs/audit.log` 同步保留（145 行） |
| `limit=500` + `nextCursor` 无重复 | ✓ `AuditEventStoreTest.keyset分页无重复无遗漏` + `../../bin/security-smoke.sh`（limit=2 → nextCursor 翻页不同 id） |
| 新列有值 | ✓ 实测事件 `fields` 含 `roles` / `client_ip` / `client_ip_source` / `request_id` / `outcome` / `sql_fp` / `chain_id` / `seq` / `event_id` / `instance_id` |
| 伪造 `X-Forwarded-*` 无效 | ✓ 8097（无 trusted-proxies）带 `X-Forwarded-For: 6.6.6.6` → `client_ip=127.0.0.1 / socket`；8099（trusted=`127.0.0.1/32`）带 `6.6.6.6, 198.51.100.9` → `client_ip=198.51.100.9 / forwarded`（前置伪造无效） |
| 审计 `client_ip` 是真实客户端 | ✓ 同上（`../../bin/security-smoke.sh` 已固化为 external 检查；唯一缺口：多跳代理链未实跑） |
| 错误密钥被限速 | ✓ 8099 external：错密钥 5 次 401 `bad-shared-secret`，第 6 次 429 `AUTH_RATE_LIMITED`，审计 `auth.denied{reason=rate-limited}`（`SMOKE_RATE_LIMIT=1` 可重复；计数在进程内存，多实例不共享） |
| 生产 Postgres profile 下应用账号改不了 | ✓ `../../bin/audit-append-only-check.sh` 13/13；受限账号服务实跑 `security-smoke` 13 + `audit-verify` 退 0 + `smoke` 44 |
| 手工改任意字段能被检出 | ✓ `/tmp` 篡改演练 + `AuditChainTest`（actor/roles/client_ip/request_id/outcome/seq/at_ms，删中间/删首条） |
| 双实例写入均可见 | ✓ 先后两个实例（8099 / 8097）写同一 Postgres，8097 能查到 8099 写入的 `auth.denied{rate-limited}` 事件与链（各自 `chain_id`）；**未做**真正的双实例并发写压测（并发同链串行/重试只有单测） |

**不在 §5.1 三块内、尚未做的**：`X-Auth-Signature` / `X-Auth-Timestamp`（`stale-signature` / `replay` 矩阵两行）；外部锚点 / WORM / KMS 签名与 `AuditAnchorJob`（所以仍不能对外宣称防篡改）；审计事件归档到对象锁桶；`dsar.erased` 事件类型（G04.6 未开工）；多跳代理链实跑（只单跳验过）。

**移出最小集（依赖未验证 POC 或独立前置），放到 C / D 完整版：**

- **引擎按人求值 + 基础表拒绝**（原第 3 块）：依赖 POC 的 `current_user` / 组声明 / definer 视图结论，
  结论未出前放进「一周」会把一周变成一个月；POC 通过后按 PR C 走。
- **拆采样 principal**（原第 4 块）：与 C 解耦，按 PR D 走，可在 POC 期间并行；但不在「一周三块」承诺内。

**可以砍掉或后置：**

- 外部锚点 / WORM / KMS 签名（F 的后半）：最小版先做链校验，能发现「库内被改」；
  但**不能对外宣称防篡改**——没有外部锚点，拥有超级用户的人可以重算整条链。
- token exchange（方案 A）：POC 结论出来后再决定 B 还是 A。
- PII 自动发现、DSAR 全流程：依赖 G06 / G03，后置。
- 密钥托管：最小版可以先做到「配置里无明文 + `/api/config` 不显示密钥 + 环境变量注入」，
  把 `file://`（Vault Agent / ESO）与轮转放到 E 的完整版；但生产上线前必须完成，不能停在环境变量。

**落地顺序（约 3–5 人日；不含等待 DB 角色授权 / 创建 Postgres profile）：**

1. 审计表 + Store + 分页（纯本地，最快拿掉 200 条上限）；
2. 认证头契约 + 可信代理 + `AuthAttemptGuard` 扩维度；
3. append-only（先完成 `lake_audit_app` 角色与 Postgres profile）+ 链校验 + 文档修正。

> append-only 的验收依赖运维前置（建角色、迁移账号分离、CI/本地 Postgres profile），
> 这一步没到位就不算完成，也不能用本地 `state.user=hive` 超级用户替代。

## 6. 回归与验收命令

```bash
# 0) 门禁
mvn -B -ntp validate
bin/test.sh -pl platform-common
bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SqlResourcesTest
bin/test.sh -pl lake-service                    # JDK 21
bin/test.sh -pl spark-batch

# 1) 审计存储与分页
bin/test.sh -pl lake-service -Dtest=AuditEventStoreTest,AuditEventWriterTest,AuditControllerTest,AuditQueryServiceTest,StateDbDdlTest
curl -u auditor:auditor "http://localhost:8088/api/audit?limit=500"
curl -u auditor:auditor "http://localhost:8088/api/audit?event=table.sample&from=2026-12-01&to=2026-12-16"
curl -u auditor:auditor "http://localhost:8088/api/audit?cursor=<nextCursor>&limit=100"
# 预期：重启前后都能查到；超过 200 条仍可翻页；范围超 90 天返回 AUDIT_RANGE_TOO_WIDE

# 2) 认证契约
bin/security-smoke.sh
# external 加验：SMOKE_SHARED_SECRET=<secret> [SMOKE_TRUSTED_PROXY=1] [SMOKE_RATE_LIMIT=1]
#   SMOKE_TRUSTED_PROXY=1 需服务配 LAKE_SECURITY_TRUSTED_PROXIES=127.0.0.1/32（期望 client_ip=198.51.100.9/forwarded）；
#   默认（trusted-proxies 空）期望 client_ip=127.0.0.1/socket，伪造 X-Forwarded-For 被忽略；
#   SMOKE_RATE_LIMIT=1 在第 3 步验错密钥 5 次 → 429 AUTH_RATE_LIMITED（会锁本机出口一个窗口，默认 60s）
# 无密钥 / 无身份头 / 错误密钥 / 直连服务 → 全 401
# 客户端自带 X-Forwarded-User: admin + 合法密钥 → 最终 actor 仍是网关用户
curl -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' \
     http://localhost:8088/api/config          # 401

# 3) 引擎授权（Trino 集成 / security profile；默认门禁不覆盖，必须先跑完 §3.2.2 的 POC）
#    alice/bob 的 IdP 组已映射到 Trino lake-analyst/lake-viewer，system-level file AC 生效
bin/security-smoke.sh --trino
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT current_user'
# 预期：alice（不是 lake_query / lake_service / demo）
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT * FROM iceberg.lake.silver_orders LIMIT 1'
# 预期：Access Denied（与 SECURITY.md §4 一致，§5 已改）
trino --server https://trino.example.com --user alice --password \
  --execute 'SELECT count(*) FROM iceberg.lake.silver_orders_masked'
trino --server https://trino.example.com --user bob --password \
  --execute 'SELECT count(*) FROM iceberg.lake.silver_orders_masked'
# 预期：两个行数按各自 merchant 域不同（行级过滤生效；不能用 analyst 当用户名）

# 4) 冒充隔离（分两层，别让单测背真实 Trino 的验收）
# 4a. 单测（bin/test.sh -pl lake-service 覆盖）：连接属性 / 白名单 / finally 关连接 / 审计字段
bin/test.sh -pl lake-service -Dtest=ImpersonationExecutorTest
# 4b. 真实 current_user 与组声明验证：归入上面的 Trino 集成 / POC（TrinoIdentityPocTest），
#     默认 `bin/test.sh -pl lake-service` 不会连接真实 Trino，不能把它当冒充隔离验收。

# 5) 审计防篡改
bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16
# 预期：连续 → 0；手工改一行 / 删一行 → 退出码 4，并打印断点 seq

# 5b) 数据库层 append-only（应用账号改不了历史）：
bin/infra.sh audit-roles            # 建角色 + 授权/回收（infra/postgres/audit_roles.sql）
bin/audit-append-only-check.sh      # 以 lake_audit_app 逐项验（不通过退出码 4；只做 WHERE 命中 0 行的权限尝试）
# 预期：13 项全过；服务切到 lake_audit_app 需 lake.audit.db.* + lake.audit.auto-ddl=false
#
# 5c) 受限账号下的服务实跑（既能写又不能改历史）：
#   bin/lake-service.sh stop
#   LAKE_AUDIT_DB_URL=jdbc:postgresql://localhost:5432/metastore \
#   LAKE_AUDIT_DB_USER=lake_audit_app \
#   LAKE_AUDIT_DB_PASSWORD=<secret> \
#   LAKE_AUDIT_AUTO_DDL=false bin/lake-service.sh start
#   bin/security-smoke.sh && bin/audit-verify.sh && bin/smoke.sh
# 预期：全部通过（security-smoke 13 项 / smoke 44 项 / 链连续退出 0）
# 注意：本地 `application.yml` 的 state.user=hive 是超级用户，不能拿它验 UPDATE/DELETE 被拒；
#   本地另靠 AuditAppendOnlyGuardTest 静态验证「代码/模板里没有改审计事件表的语句」。
#   CI 的 E2E job 已按 5b → 5c 顺序跑（audit-roles → append-only-check → 受限账号重启服务 → 再跑冒烟/链校验）。

# 5d) 保留期清理（唯一合法的删除路径；维护账号 + 审批 + 证据行）：
#   bin/infra.sh audit-roles      # 维护账号已有 SELECT/INSERT/DELETE（无 UPDATE）
#   LAKE_AUDIT__DB_URL=jdbc:postgresql://localhost:5432/metastore \
#   LAKE_AUDIT__DB_USER=lake_audit_maintenance LAKE_AUDIT__DB_PASSWORD=<secret> \
#     bin/dev-batch.sh --job audit-retention --retention-days 180          # dry-run：只统计待删/保全
#   ... 同上环境变量 ... bin/dev-batch.sh --job audit-retention --execute --approval OPS-1234
#   bin/audit-verify.sh --from 2026-05-01 --to 2026-12-16                  # 删过前缀仍连续（靠 audit.purged 对齐）
# 预期：到期且 legal_hold=false 的行被删，legal_hold=true 保留，audit.purged 记下被删链的 last_seq/last_hash；
#   抽掉证据行后同一校验退出码 4（prev-hash-mismatch，不盲目放行）。
# 单测：bin/test.sh -pl spark-batch -Dtest=AuditRetentionJobTest
#       bin/test.sh -pl lake-service -Dtest=AuditChainTest

# 6) 密钥
bash -n bin/security-smoke.sh
grep -RInE --exclude='*example*' '(secret|password|token)[[:space:]]*[:=][[:space:]]*[^$*[:space:]]' conf/ infra/ \
  | grep -vE '[:=][[:space:]]*(file://|env://|\$\{?[A-Za-z_][A-Za-z0-9_]*\}?)' || echo 'no plaintext secret'
# 预期：无命中；/api/config 对 *secret* / *password* / *key* 显示 ***

# 7) DSAR（依赖 C / G03）
bin/dsar.sh request --type access --subject <user_id> --dry-run
bin/dsar.sh erase --request <request_id> --approval <ticket> --dry-run
bin/dsar.sh erase --request <request_id> --approval <ticket> --erase-history --confirm
# 预期：dry-run 不改数据；无审批 → 拒绝；执行后当前快照查不到该主体
# 恢复演练：restore-verify 只读校验 → 校验通过后运行 DsarEraseJob 重放不可回滚台账中的请求
bin/dev-batch.sh --job dsar-erase --request <request_id> --consume-recovery-ledger --conf conf/platform.restore.properties

# 8) 前端
npm --prefix lake-ui run build
```

测试覆盖建议（除 §3 各节已列）：

| 测试 | 覆盖 |
|---|---|
| `SecurityDocDriftTest` | `../SECURITY.md` 的 analyst 直连基础表命令必须标「拒绝」；`AGENTS.md` / `SECURITY.md` 不再出现「给 lake_service 开 SELECT 做演示」作为生产建议 |
| `PiiCoverageTest` | 每个 `*_masked` / `*_restricted` 视图都在 `MaskingCatalog` 登记；未分类表没有视图 |
| `MaskingCatalogTest`（扩展） | 新增列必须同时有视图表达式与 `rules.json` 掩码，防止两层漂移 |
| `SecretStoreTest` | `env://` / `file://` 缺失 / 格式错误 / 权限过宽 fail fast；刷新失败沿用上一份；`/api/config` 脱敏 |
| `DsarStateMachineTest` | 非法状态迁移被拒；`legal_hold` → `PARTIAL`；重复执行幂等 |
| `AuditAnchorTest` | 链头 → root → 签名 → 锚点；锚点缺失 / 签名失败告警 |

## 7. 明确不做

- **不自己实现 IdP / 登录 / MFA**；认证交给 IdP / 网关，服务只做授权。
- **不用服务侧过滤替代引擎授权**；不在 `QueryService` 里解析 SQL 加 `WHERE user_id = ...`。
- **不承诺「绝对不可篡改」**；没有外部锚点与独立信任域，就不宣称防篡改。
- **不把 `../../logs/audit.log` 当事实源**；它只是兜底与本机排障，长期留存与合规查询以库 / 归档为准。
- **不做审计全文检索 / SIEM**；`GET /api/audit` 只做结构化字段过滤 + 分页，复杂分析交外部平台。
- **不自动上线 PII 掩码**；发现结果只产出候选，必须人工确认 + PR。
- **不承诺「备份里也没有」**；DSAR 的备份例外要写清楚，恢复后重放删除，不能假装备份可改写。
- **不对所有列做加密 / tokenization**；本期只解决密钥、掩码、行级与删除权，列级加密是独立议题。
- **不做多租户隔离（G12）**；本期的「数据域」是行级过滤，不是租户级资源 / 存储隔离。
- **不为每个用户建常驻连接池**；按并发配额建上限；若 POC 通过，B 方案按请求创建短生命周期 `sessionUser` 连接并在 `finally` 关闭；目标态 token exchange 也按请求隔离。
- **不把 `SqlGuard` 扩展成完整 SQL 解析器 / 授权引擎**；它只做只读与标识符白名单。
- **不把 `lake.audit.redact=true` 当主体标识不落原文的主防线**；它只掩码部分猜测的字面量，主体列需结构化识别/强制掩码或关闭原文采集。
- **不在审计事件里存被查询主体的原始标识**（`actor` 是审计必需项，保留）；DSAR 用 `subject_fp` / 加密字段，
  审计库本身不成为 PII 仓库。
- **不在未配置 DB 角色授权的本地 Postgres / H2 单测上宣称 append-only**；H2 只是单测替身，验收必须标注 profile。

## 8. 待确认

### 8.1 开工前置条件（P0，未闭环不得开工 PR C / 不得定稿 §3.2）

- **Trino 双用户 POC（对应 §3.2.2 的 5 步）**：两个 LDAP/OIDC 用户 → 两个 group → 同一 `*_masked` 视图
  返回不同行数；`user=lake_query` + `sessionUser=alice` 下 `SELECT current_user` 与 `Identity.getGroups()`
  是否按目标用户求值；`SECURITY DEFINER` 视图是否旁路行过滤；`filter_environment` / `mask_environment`
  的 principal 需要 `SELECT` 还是 `SELECT + GRANT_SELECT`。**结论写回本文件并附命令与输出**。
- **失败分支先写死**：若 `sessionUser` 不改变 `current_user`、或不保留目标用户组声明、或 definer 视图旁路过滤，
  按 §3.2.2 转方案 A（RFC 8693）或 OPA/Ranger；不得退回静态用户名规则。
- **`../SECURITY.md` §5 修正**（PR B 的一部分）：analyst 直连基础表命令改为「拒绝」。

> 这三条是**前置条件**，不是「待确认」。其中第 2 条（Trino 授权引擎选型）和第 1 条（IdP 是否支持
> token exchange）会影响 POC 失败时的兜底路径，但都不阻塞当前离线可做的 A / B / append-only 工作。

### 8.2 其余待确认

1. **IdP 能力**：是否支持 RFC 8693 token exchange？如果支持，POC 不成立时可直接走方案 A（引擎按人认证）；
   若也不支持，则需要 OPA/Ranger 或接受门禁失败、暂停 C。
2. **Trino 授权引擎选型**：继续 `file` + 静态 JSON，还是上 OPA / Ranger？策略仓库归谁、
   变更要不要审批、能否实时生效？file AC 的 `filter` 子查询每次查询重新规划（无缓存）、递归过滤报错、
   带 filter 表禁用 UPDATE/MERGE/ALTER EXECUTE——生产规模下是否可接受？迁 OPA/Ranger 时
   `GRANT_SELECT` / `mask_environment` / `filter_environment` 的等价语义如何保留？
3. **impersonation POC 结论**：见 §8.1（P0）；Trino 476 + Iceberg 下 POC 输出必须记录
   `current_user`、组/角色声明、行过滤、列掩码、`SECURITY DEFINER` 视图五项结果。
4. **AUDITOR 明文采样**：生产是否完全关闭？如果保留，谁审批、单次行数 / 频率上限、保留多久、
   是否要求双人同时在线？`lake_auditor` 的凭据由谁托管？
5. **DSAR 主体键**：用原始 `user_id`、哈希还是加密映射？`subject_enc` 的密钥与审计密钥是否同一套？
   主体键在各层是否一致（bronze / silver 是否都保留原值）？
6. **「彻底删除」的边界**：能否接受为单个 DSAR 过期整表快照（牺牲时间旅行）？
   备份保留期内的例外由谁签字、期限多长？恢复后重放删除是否作为强制步骤？
7. **审计保留期与 WORM**：合规要求多少天（180 / 365 / 7 年）？锚点桶用哪家对象锁、
   是否 compliance mode、密钥归谁？「热库 + 归档」的查询入口谁维护？
8. **角色 / 组映射归属**：IdP 组 → `QUERY/ANALYST/AUDITOR/BATCH/OPS` 与 Trino 组（`lake-analyst` / `lake-viewer`）的映射放网关还是 IdP？
   `OPS` / break-glass `admin` 如何审批？是否要求双人？
9. **可信代理与链路加密**：网关到服务是否 mTLS？`trusted-proxies` 的网段由谁维护？
   服务是否可能被同集群其他 Pod 直连（NetworkPolicy 是否已限制）？
10. **PII 扫描的合法性**：允许对生产数据采样多少行、采样值是否出域？扫描 principal 已定为 `lake_pii_scan`，其只读授权范围由谁维护？
    扫描结果（`ops.pii_findings`）谁能读，是否本身需要脱敏？
11. **审计列表的可见性**：`QUERY` 是否还能看 `/api/audit`（现状可以）？还是收紧到 `AUDITOR`？
    前端「审计」页面对普通分析用户是否保留？
12. **本地 Postgres / H2 差异**：本地状态库实际是 Postgres，且 `application.yml` 的 `state.user=hive` 是超级用户，未配置 DB 角色授权与 WORM；是否接受「本地验证行为与角色配置、生产验证授权 / WORM」的双轨验收（§6 第 5 步已明确标注生产 profile）？CI 是否要起一个带 `lake_audit_app` 角色的 Postgres profile 跑 append-only 权限测试——这是 §5.1 第 3 块的显式前置，建议在开工前定下来。
