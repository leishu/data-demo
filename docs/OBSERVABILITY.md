# 可观测性：指标、审计与 SLI/SLO

lake-service 用 Micrometer 埋点，同时暴露 `GET /actuator/metrics`（人看）和
`GET /actuator/prometheus`（Prometheus 文本抓取）。两者都需要 BATCH 角色（demo 里用 `operator/operator`）。
仓库自带可选的 Prometheus + Grafana 栈（`bin/infra.sh up monitoring`），凭据、告警规则和面板都已预置；
不想起容器时直接用 curl 抓端点也一样。

审计事件入共享库 `lake_audit.events`（事实源，重启 / 多实例仍可查，带哈希链），同时写本机 `logs/audit.log`（按 90 天滚动，兜底）与每实例最近 200 条的内存环形缓冲（降级读）。
`GET /api/audit` 分页查库（QUERY 或 AUDITOR 角色都可以，`admin` 不行），返回分页信封
`{items, nextCursor, source, degraded}`；库不可用时 `source=buffer` + `degraded=true`，业务接口不 500。
每条事件写 `chain_id / seq / prev_hash / hash`（哈希链覆盖全部 canonical 列），用 `bin/audit-verify.sh`
或 `GET /api/audit/verify`（需 AUDITOR）校验；详见 [G04_DESIGN.md](gap/G04_DESIGN.md) §3.7 / §3.8。

保留期清理是唯一合法的删除路径：`--job audit-retention`（spark-batch，默认 dry-run，`--execute --approval`
才真删，用独立维护账号 `lake_audit_maintenance` 直连审计库）。每批先写 `audit.purged`（带被删区间的
`chain_id / last_seq / last_hash / rows / approval`）再删，`legal_hold=true` 永不删；删掉链前缀后，
校验先用库里 `seq-1` 的行对齐，查不到再按证据里的 `(last_seq, last_hash)` 对齐——所以
「按保留期删旧数据」不会被误判成「有人删了证据」，而证据本身被改 / 缺失依然报断链（退出码 4）。
命令见上方验证节与 [G04_DESIGN.md](gap/G04_DESIGN.md) §3.7.5 / §3.8.6。

## 指标清单

| 指标名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `lake.batch.submitted` | counter | `job` | 提交的作业数 |
| `lake.batch.completed` | counter | `status` | 各终态作业数（SUCCEEDED/FAILED/TIMEOUT/ABORTED） |
| `lake.batch.duration` | timer | `status` | 作业从认领到终态的耗时 |
| `lake.batch.queue.wait` | timer | `job` | 在 QUEUED 停留的时间 |
| `lake.batch.queue.depth` | gauge | — | 当前排队数（每次调度扫描刷新） |
| `lake.batch.queue.rejected` | counter | `job` | 队列打满（`lake.batch.max-queued-jobs`）被拒的提交数 |
| `lake.query.executed` | counter | `outcome` | 用户查询次数（success/error） |
| `lake.query.duration` | timer | — | 查询耗时（JSON 与 SSE 都计） |
| `lake.query.rows` | counter | — | 累计返回行数 |
| `lake.query.quota.rejected` | counter | `reason` | 配额拒绝（rate-limit / concurrency） |
| `lake.auth.denied` | counter | `reason` | 鉴权拒绝（missing-credentials / bad-credentials / missing-shared-secret / bad-shared-secret / missing-identity / unknown-role / insufficient-role / rate-limited） |
| `lake.auth.failed` | counter | — | 认证失败次数（账号+IP 与 IP 两个维度计数；过滤器 / 登录页 / 登录态回显共用；不带 IP 标签） |
| `lake.audit.vault.decrypt.error` | counter | — | 查询原文密钥缺失/解密失败（需要人工介入，不能当作“记录不存在”） |
| `lake_audit_written_total` | counter | — | 成功入库的审计事件数 |
| `lake_audit_write_failed_total` | counter | — | 审计写入失败数（持续增长告警；`/actuator/health` 的 `audit` 组件同时转 DOWN） |
| `lake_audit_dropped_total` | counter | — | 队列满 / 同步写超时被丢弃的审计事件数（本机日志有 `audit.dropped`） |
| `lake_audit_queue_depth` | gauge | — | 审计写队列积压（接近 `lake.audit.queue-capacity` 告警） |
| `lake.iceberg.files` | gauge | `table` | Iceberg 数据文件数（查 `$files`） |
| `lake.iceberg.avg_file_size_bytes` | gauge | `table` | 平均文件大小（小文件多会降低查询效率） |
| `lake.iceberg.total_size_bytes` | gauge | `table` | 数据文件总字节数 |
| `lake.iceberg.snapshots` | gauge | `table` | 快照数（查 `$snapshots`，暴涨说明该跑 `maintain` 了） |
| `lake.iceberg.last_committed_epoch_ms` | gauge | `table` | 最近快照提交时间（epoch 毫秒）；资产目录据此判定新鲜度 SLA |
| `lake.governance.freshness.hours` | gauge | `table` | 最近快照距今小时数；无快照补 -1（UNKNOWN，不参与告警） |
| `lake.governance.freshness.sla.hours` | gauge | `table` | 该表在 `GovernanceCatalog` 里登记的新鲜度 SLA（小时） |
| `lake.governance.dq.failed` | gauge | `check`, `severity`, `owner` | 该检查项最新一次检查是否失败（1/0），恢复后清零；`owner` 由 `QualityCheck.table` 查 `GovernanceCatalog` 派生，告警按它路由 |

表级指标由 `IcebergTableMetrics` 每 60s 从 Trino 查元数据表写入，可用
`lake.metrics.iceberg.enabled/interval-seconds/tables` 调整；表还不存在或 Trino 没起时保留上次的值，
不影响服务启动。元数据表在 Trino 里要写成 `iceberg.lake."silver_orders$files"`（`$` 必须加双引号）。
同一份采集结果也通过 `IcebergTableMetrics.snapshot()` 暴露给 `/api/governance/assets`，用来算「多久没更新」；
没快照或采集未开启时返回 UNKNOWN，不会拿当前时间冒充更新时间。

新鲜度与质量告警指标由 `GovernanceMetrics` 同样每 60s 换算一次：新鲜度直接读 `IcebergTableMetrics.snapshot()`，
质量读 `ops.dq_results` 每个检查项的最新一条（`DqResultService.latestPerCheck()`，在 Trino 侧用
`row_number()` 取，不再靠「最近 100 行」窗口兜底），可用
`lake.metrics.governance.enabled/interval-seconds` 调整。服务只暴露数字，不在 Java 里判定告警，
阈值交给 Prometheus 规则比较。

**按 scope 选区**：`QualityScope.DAY` 项只认 `logical_date IS NOT NULL` 的行，`FULL_TABLE` 项
（`gold_row_count`）只认 `logical_date IS NULL` 的行——回填模式给全表口径写的跳过证据行
（`observed=0, logical_date=D`）两边都不算，不会冒充 PASS。
**`lake_governance_dq_failed` 只表示「最新一次检查」，不是趋势**：趋势走
`GET /api/governance/dq/trend?check=<name>&days=30`（每个逻辑日取最新一次运行，只支持 DAY 项）。

Spring Boot 自带 `http.server.requests`、`jvm.*`、`hikari.*` 等基础指标，不再重复定义。状态库连接池在
`hikari.*` 里按 `pool=batch-state` 区分（用户查询池是 `trino`，内部轮询池是 `trino-internal`）；
并发压测重点看
`hikaricp_connections_pending` 是否持续非零——它说明配额/调度在等连接，而不是额度本身不够。

**配额压测实测**（本机 Postgres 16，64 线程反复 acquire/release，各 200 次）：

| 版本 | 池 4 | 池 16 |
|---|---|---|
| P0（全局行锁） | 439/s，p95 90ms | 412/s，p95 99ms |
| P1（分片原子计数） | 1281/s，p95 33ms | **1648/s，p95 27ms** |

结论随算法改变：全局行锁时期放大连接池只会让更多事务挤在同一行上；分片计数器落地后，
池 16 反而比池 4 快约 29%。所以现在 `lake.batch.state.pool-size` 默认 16（32 与 16 基本持平）。

复现命令已固化在仓库：`bin/load-test.sh quota 64 200 64 16`（第 4 个参数换成 4/32 做对比）、
`bin/load-test.sh http 96 5`（需先启动服务，看 429 是否落在 `acquire-timeout-ms` 边界）。
工具源码在 `bin/load-test/`，不进 Maven 源码树，也不参与 CI 默认流程；quota 模式默认会清空
`lake_batch.query_events` / `query_leases`，不要对仍有用户查询的共享状态库运行。

**Prometheus 命名换算**：Micrometer 的 `lake.query.executed` 在抓取文本里是 `lake_query_executed_total`；
timer 会展开成 `lake_query_duration_seconds_bucket` / `_sum` / `_count`；gauge 保持
`lake_batch_queue_depth`。下面 SLO 表达式用的是抓取后的名字。

## 本地监控栈（可选）

```bash
bin/lake-service.sh build && bin/lake-service.sh start   # 被抓取的服务
bin/infra.sh up monitoring                              # Prometheus :9090 + Grafana :3000
```

- Prometheus 配置在 `infra/prometheus/prometheus.yml`：每 15s 抓 `127.0.0.1:8088/actuator/prometheus`，
  用户名 `operator`，口令用 `password_file: /etc/prometheus/operator_password` 引用，仓库里不落明文。
  `bin/infra.sh up monitoring` 会把 `LAKE_PROMETHEUS_PASSWORD`（缺省 `operator`）写到被 `.gitignore` 忽略的
  `infra/prometheus/operator_password`（compose 已把 `./prometheus` 只读挂到 `/etc/prometheus`）。
  容器用 `network_mode: host`，所以**宿主机服务和全栈模式下的
  lake-service 容器**（端口都发布在宿主机回环上）都能被同一个 target 抓到，不需要改配置。
- 告警规则在 `infra/prometheus/rules/lake-slo.yml`，对应下面的 SLO 与建议告警；改完可执行
  `curl -X POST http://localhost:9090/-/reload` 热加载。
- Grafana（`http://localhost:3000`，`admin/admin`）自动装载 `Lakehouse` 文件夹下的
  `lake-service SLI/SLO` 面板，数据源指向本机 Prometheus。
- 全栈一键起：`bin/stack.sh up --monitoring`；只想停监控：`bin/infra.sh stop prometheus grafana`。

> 如果改了 demo 账号口令，用 `LAKE_PROMETHEUS_PASSWORD=<新口令> bin/infra.sh up monitoring`（或手工改写该文件）重新生成 `infra/prometheus/operator_password`，再用 `curl -X POST http://localhost:9090/-/reload`（或 `bin/infra.sh restart prometheus`）使之生效（同时改 `application.yml` 的 `operator` 口令）；注意 `restart` 只重启容器、不会重新生成口令文件；生产环境请换成网关签发的 token / 密钥托管。

## SLI 与 SLO（demo 目标，不是生产承诺）

| SLI | 计算方式 | SLO 目标 | 观察窗口 |
|---|---|---|---|
| 查询可用性 | `sum(rate(lake_query_executed_total{outcome="success"}[5m])) / sum(rate(lake_query_executed_total[5m]))` | ≥ 99.5% | 30 天 |
| 查询延迟 | `histogram_quantile(0.95, rate(lake_query_duration_seconds_bucket[5m]))` | P95 ≤ 5s | 30 天 |
| 作业成功率 | `sum(rate(lake_batch_completed_total{status="SUCCEEDED"}[1h])) / sum(rate(lake_batch_completed_total[1h]))` | ≥ 99% | 30 天 |
| 排队等待 | `histogram_quantile(0.95, rate(lake_batch_queue_wait_seconds_bucket[5m]))` | P95 ≤ 60s | 7 天 |
| 依赖健康 | `up{job="lake-service"} == 1 and trino health == UP` | 可用性 ≥ 99% | 30 天 |

> 说明：本项目是单机 demo，Trino / MinIO / HMS 都在本机 Docker 里，延迟目标比生产宽；
> 这些数字的作用是**让「坏掉」有明确定义**，而不是声称达到某个 SLA。

### 建议告警

下面除最后一条候选外都已落成 Prometheus 规则（`infra/prometheus/rules/lake-slo.yml`），告警名带 `Lake` 前缀：

- **查询错误率 > 5% 持续 5 分钟**：先看 `/actuator/health` 的 trino 组件与 `lake.query.quota.rejected`；
  配额拒绝多说明是容量问题而不是依赖挂了。
- **队列深度 > 20 持续 10 分钟**：调大 `lake.batch.max-concurrent-jobs`，或检查是否有作业卡在 RUNNING。
- **作业失败率 > 10% 持续 15 分钟**：看 `logs/batch/*.log` 与审计里 `batch.completed` 的 status 分布。
- **候选（尚无规则）· 鉴权失败突增**：`lake.auth.denied` 计数异常通常意味着有人在扫接口或凭据配置错了；`lake-slo.yml` 目前没有对应告警规则。
- **新鲜度 SLA 超时**：`lake_governance_freshness_hours > on(table) lake_governance_freshness_sla_hours`
  持续 10 分钟；`>= 0` 条件会跳过没有快照的 UNKNOWN 表，不会在没跑 init 时误报。
  先查 ingest / transform 是否还在跑，再看 `/api/governance/assets` 的徽标。
- **质量检查失败**：`lake_governance_dq_failed == 1`——ERROR 持续 5 分钟为 critical，
  WARN 持续 15 分钟为 warning；告警带 `owner` 标签（来自 `GovernanceCatalog`），
  `lake-slo.yml` 把它透传为告警 label，Alertmanager 按 owner 分派到责任人。
  去治理页按 `run_id` 跳作业日志看 `detail` 证据；行上展开「趋势」看近 30 天 observed 曲线。

## 审计事件

统一字段：`at`（ISO-8601）、`event`、`actor`，外加事件字段。事件类型：

| event | 字段 | 触发点 |
|---|---|---|
| `auth.denied` | path, reason / required_role / unknown_roles | 缺凭据、权限不足、未知角色、网关凭据缺失/错误、认证失败触顶限速（reason=rate-limited） |
| `auth.failed` | path, reason | 口令错误（actor 是尝试的用户名） |
| `batch.submit` | run_id, job, idempotent | 作业入队 |
| `batch.queue.rejected` | job, limit | 队列打满被拒的提交（429） |
| `batch.completed` | run_id, job, status, duration_ms | 作业终态 |
| `query.execute` | sql_fp, sql_len, outcome, rows | 查询完成/失败 |
| `query.export` / `semantic.export` | sql_fp, request_fp, approval_id, approver, watermark, outcome, rows（语义导出带 metric） | 导出成功 / 失败 / 取消（高价值事件；审批关闭时 approval_id/approver 为空串） |
| `export.approval.requested` / `decided` / `consumed` / `denied` | approval_id, export_type, request_fp / requester, decision, note / reason | 导出二次审批申请、决策、下载消费与拒绝留痕（decided / consumed / denied 为高价值事件同步写） |
| `table.sample` | table, access, limit, outcome, rows | 表采样完成/失败（AUDITOR 档读基础表明文也留痕） |
| `actuator.write` | path, method | actuator 写操作成功（改日志级别等；权限不足的尝试记 `auth.denied`） |
| `audit.read` | filter_fp, limit, rows, source | 每次通过参数校验的 `GET /api/audit`（查审计也被审计；400 范围校验失败不记） |
| `audit.text_access` / `audit.text_hold` | event_id, reason / hold | 调阅查询原文 / 置位法律保全 |
| `audit.report.export` | from, to, parts, format, events, text_access, truncated / events_truncated / text_access_truncated | `POST /api/audit/report/export` 导出合规报告（高价值事件同步写；不写 `audit.read`） |
| `audit.dropped` | event, event_id, reason | 只进本机日志：写队列满、同步写超时或写库失败（`write-failed` 逐条记），该条未入库 |

认证失败按「账号 + IP」与「IP」两个维度做滑动窗口（`lake.security.max-auth-failures-per-window` /
`auth-failure-window-seconds`，默认 5 次 / 60 秒），任一维度超限即 429；
计数器只进指标和内存，不把 IP 写进指标标签；成功校验会清空该账号的失败记录，IP 桶保留到窗口过期
（防止用合法低权限账号登录一次就重置 IP 维度限速）；桶数到上限只淘汰最旧一条、不整表清空。
`local` 与 `external` 都接入（external 下错误共享密钥按 IP 限速）。

每条事件库里的列：`event_id / chain_id / seq / at_ms / event / actor / roles / client_ip /
request_id / outcome / sql_fp / fields_json / instance_id / prev_hash / hash / legal_hold`；
其中 `roles / client_ip / request_id / outcome / sql_fp / seq` 读出时并回 `fields`，前端时间线不用改。
`outcome` 统一小写（success / error / denied / cancelled）。

**隐私约定**：SQL 只写 SHA-256 前 16 位指纹（`sql_fp`）和长度，不写原文、参数或结果；
采样事件不记 SQL——`table` / `access` / `limit` 已唯一决定采样语句，不进原文保险箱；
口令和 Authorization 头永不入审计。字段值里的空白收敛成 `_`，避免伪造出额外的 key=value。
应用日志同样受此约束：`QueryService` 的 `query ok` / `stream ok` 也只记 `sql_fp` 和 `sql_len`，
不能把 SQL 原文写进 `lake-service.log` 绕过保险箱的开关。

### 查询原文保险箱（合规可选）

普通审计只有指纹，无法回答"那条查询到底写了什么"。需要逐字回溯时，开启独立保险箱：

```yaml
lake:
  audit:
    sql-capture-enabled: true
    redact: true          # 字符串字面量掩码，日期/短数字/短 ID 保留
    retention-days: 30
    key-id: v1
```
密钥通过环境变量 `LAKE_AUDIT_KEY`（base64 的 32 字节 AES-256 密钥）注入。**开启了却没配密钥时服务启动失败**，
不会悄悄写明文。开启后每次查询在审计表里多出一个 `event_id`，原文经脱敏 + AES-GCM 加密后写入
`lake_audit.query_text`，与日志层通过 `event_id` 关联。

读取需要 **`AUDITOR` 角色**（`auditor/auditor`）：

```bash
curl -u auditor:auditor 'http://localhost:8088/api/audit/sql/<event_id>?reason=INCIDENT-123'
curl -u auditor:auditor -X POST 'http://localhost:8088/api/audit/sql/<event_id>/hold?hold=true'
```

**密钥轮换**：每条原文都会记录写入时的 `key_id`。轮换时保留旧密钥，旧记录才读得出来：

```yaml
lake:
  audit:
    key-id: v2                 # 当前密钥编号
    keys:                      # 也可以用环境变量 LAKE_AUDIT_KEYS_V1 / LAKE_AUDIT_KEYS_V2 ...
      v1: <base64 32 字节>      # 旧密钥
      v2: <base64 32 字节>
```

`LAKE_AUDIT_KEY` 始终表示“当前密钥”，优先级高于同编号的历史配置；若密钥环里没有当前
`key_id`，启动直接失败。读取时按记录里的 `key_id` 选密钥：缺密钥或 GCM 校验失败会抛明确错误，
并累加 `lake.audit.vault.decrypt.error`，**不再伪装成 404 “记录不存在”**。

每条原文记录带 `redacted` 字段说明是否脱敏；`legal_hold=true` 的记录不会被 TTL 清理。
**每次读取原文也会再写一条 `audit.text_access` 审计事件**（含 reason），响应带 `Cache-Control: no-store`。

> 脱敏是启发式规则：保留表/列/函数和日期、短数字、短字母 ID，掩码其它字符串字面量，
> 遇到 password/token/phone/id_card 等上下文一律掩码。如果法规要求逐字原文，
> 把 `redact` 设为 false，并按最高敏感级管理保险箱（独立数据库角色、不进备份、不进日志采集）。
> 更完整的生产方案是 Trino Event Listener：在引擎侧统一捕获所有客户端的查询事件。

## 怎么验证

```bash
# 指标：人看 / Prometheus 抓取
curl -u operator:operator http://localhost:8088/actuator/metrics/lake.batch.submitted
curl -u operator:operator http://localhost:8088/actuator/prometheus | grep lake_query_executed_total

# 监控栈（起起来之后）
curl http://localhost:9090/api/v1/targets | python3 -m json.tool | grep -A2 lake-service
curl -u admin:admin http://localhost:3000/api/dashboards/uid/lake-service-slo | python3 -m json.tool | head

# 审计（分页信封；超过 200 条靠 nextCursor 继续翻；from/to 是 UTC 日标签，单页上限 90 天）
curl -u operator:operator 'http://localhost:8088/api/audit?limit=20'
curl -u auditor:auditor 'http://localhost:8088/api/audit?event=table.sample&outcome=success&from=2026-12-01&to=2026-12-16'
curl -u auditor:auditor "http://localhost:8088/api/audit?cursor=<nextCursor>&limit=100"
tail -20 logs/audit.log

# 哈希链校验（连续 → 退出码 0；断链 → 4 并打印断点 seq）
bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16

# 保留期清理（先 dry-run 看条数；--execute 必带 --approval；用维护账号连审计库）
LAKE_AUDIT__DB_URL=jdbc:postgresql://localhost:5432/metastore \
LAKE_AUDIT__DB_USER=lake_audit_maintenance LAKE_AUDIT__DB_PASSWORD=<secret> \
  bin/dev-batch.sh --job audit-retention --retention-days 180
LAKE_AUDIT__DB_URL=jdbc:postgresql://localhost:5432/metastore \
LAKE_AUDIT__DB_USER=lake_audit_maintenance LAKE_AUDIT__DB_PASSWORD=<secret> \
  bin/dev-batch.sh --job audit-retention --execute --approval OPS-1234
bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16   # 清理后仍连续（靠 audit.purged 对齐）

# 新鲜度 / 质量告警输入
curl -u operator:operator http://localhost:8088/actuator/metrics/lake.governance.freshness.hours
curl -u operator:operator http://localhost:8088/actuator/metrics/lake.governance.dq.failed
curl -u operator:operator http://localhost:8088/actuator/prometheus | grep lake_governance_

# 一条命令把上面这些（含 401/安全响应头/查询/SSE/语义层/审计/只读守卫/指标抓取）全验一遍
bin/smoke.sh                       # 宿主机全量；容器模式加 SMOKE_BATCH=0，项数以脚本输出为准
```
