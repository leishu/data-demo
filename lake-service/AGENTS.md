# lake-service/AGENTS.md — 服务模块规范

构建/运行需 JDK 21（父 pom release 17，本模块覆盖成 21；`mvn -pl lake-service` 必须跑 21）。
根仓约定不重复（根 [AGENTS.md](../AGENTS.md)）。

## 1. 模块结构（AI 定位用）

```
lake-service/src/main/java/com/demo/lake/server/
├── LakeServiceApplication.java          # Spring Boot 入口（JDK 21）
├── config/                              # LakeProperties / LakeConfiguration / OpenApiConfig / WebConfig
├── controller/                          # 全部 HTTP 入口（除公开接口外走 HTTP Basic）
│   ├── AuthController.java              # /api/auth/session|login：控制台登录态（公开，不弹原生 Basic 框）
│   ├── AuditController.java             # /api/audit*：最近事件 + 原文保险箱（原文需 AUDITOR）
│   ├── BatchController.java             # /api/batch/{job}（202 + runId）、/api/batch/runs（ETag + SSE 列表流）
│   ├── GovernanceController.java        # /api/governance/{assets,dq,lineage,retention}
│   ├── QueryController.java             # /api/query、/api/query/stream（SSE）、/api/tables、/api/config
│   └── SemanticController.java          # /api/semantics/**（指标查询与 SQL 渲染）
├── query/                               # 领域包：根下不放类，只分 model / service / store
│   ├── model/                           # Column / QueryResult / TableInfo / QueryEvent
│   └── service/                         # QueryService（执行 + 配额编排）/ QueryQuotaService（包内可见，配额并发实现）
│                                        # + SqlGuard（只读守卫：白名单 select/with/show/describe/desc/explain，看穿 EXPLAIN ANALYZE）
│                                        # + InvalidQueryException / QueryFailedException / TrinoUnavailableException 等 5 个领域异常
├── batch/                               # 领域包：根下不放类，只分 model / service / store
│   ├── model/                           # BatchRun / JobView / RunsView / BatchEvent / BatchIdentity
│   ├── service/                         # JobDispatcher / JobExecutor（Local / Kubernetes）/ JobCompletionService
│   │                                    # + BatchJobService（提交端查队列深度上限，满则 429）/ BatchHistoryService / BatchWatcher / LogTailCursor
# 停机：LocalProcessJobExecutor @PreDestroy 先把 RUNNING 落 ABORTED 再杀子进程（一次回调闸门防重复终态）
│   └── store/                           # RunStateStore / JdbcRunStateStore / LogStore / JdbcLogStore（状态库访问）
│                                        # + RunningRunRegistry（本实例活跃 run 的内存态存储）
├── governance/
│   ├── model/                           # GovernanceAsset / DqResultView / LineageView / RetentionAuditView
│   └── service/                         # GovernanceService / DqResultService / LineageService / RetentionAuditService
├── observability/                       # 审计 / 指标（按 model / store / service 分层，同 governance）
│   ├── model/                           # AuditEvent（审计事件 record）
│   ├── store/                           # AuditBuffer（内存环形缓冲）/ AuditTextStore（加密原文保险箱）
│   │                                    # + SqlRedactor（写保险箱前的 SQL 字面量脱敏）
│   └── service/                         # AuditService / LakeMetrics / IcebergTableMetrics / GovernanceMetrics
│                                        # + LakeViewDdl（启动线程只起虚拟线程；异步建/补建脱敏视图，配置见 lake.views.*）
├── security/                            # ApiAuthWebFilter（HTTP Basic）/ ApiPrincipal
├── exception/                           # ApiErrorWriter（唯一错误体出口）/ ApiExceptionHandler / ErrorMapper
│                                        # + ApiError / ErrorCode / CodedException / ApiException
├── filter/                              # RequestIdFilter（X-Request-Id + traceId）/ WebAccessLogFilter
│                                        # + SecurityHeadersFilter（CSP / nosniff / Referrer-Policy）
├── health/TrinoHealthIndicator.java     # /actuator/health（trino 组件）
└── support/                             # StateDbDdl（DDL 模板装载）/ StateDbTables（表名单一事实源）/ DbLocks
                                         # + ClientIdentity（actor / clientIp / clientAddress，控制器与访问日志共用）

lake-service/src/main/resources/sql/state/   # H2/Postgres 双兼容 DDL：schema / 各表 / 索引 / 迁移列定义
lake-service/src/main/resources/static/index.html   # 落地页：探测 ui/ 后可跳，跳转逻辑在同目录 entry.js
lake-service/src/main/resources/static/entry.js     # 落地页跳转脚本：CSP 禁止内联脚本，它必须匿名可访问
```

## 2. 工作流

- 改接口/配额/审计/批作业编排 → `bin/test.sh -pl lake-service`（JDK 21）+ `bin/smoke.sh`；要产物用 `bin/build.sh -pl lake-service -am`
- 只动 `platform-common` → `bin/test.sh -pl platform-common`，然后 `bin/test.sh -pl lake-service`
- **单模块跑测试一律带 `-am`**（`bin/test.sh` 自动补）：少了它用的是 `~/.m2` 里的旧 `platform-common` 快照，表现为「找不到新增类/方法」或跑着旧行为
- 服务行为验收用 `bin/smoke.sh`（健康/鉴权/安全响应头/配置回显/查询/SSE/语义层/审计/配额/指标，项数以脚本输出为准）

## 3. 本模块约定（重点项）

- **领域包分层**：`batch/governance/query/observability` 下只放 `model/service/store` 三层，根包不放类；领域异常和 `SqlGuard` 归 `query/service`。`controller/config/exception/filter/security/support/health` 是跨切面包，不套这套分层。`NamingArchitectureTest` 会拦违规放置。
- **阻塞 IO offload**：WebFlux 请求线程就是 Netty 事件循环；Hikari 取连接、`rs.next()`、等子进程都要 `subscribeOn(blocking)` 到虚拟线程。改路径时别破坏这一点。
- **SSE 流式**：查询结果与作业跟踪都是 `Flux` 推送（`meta` → `rows` → `done`）；客户端断开时服务端 `stmt.cancel()` / 停日志游标，别“白算”。
- **批作业经子进程**：`JobExecutor`（`LocalProcessJobExecutor` / `KubernetesJobExecutor`）默认 `command-template = bin/dev-batch.sh --job {job}`（`java -cp` 跑 spark-batch）；`ingest` / `all` 会按 `lake.batch.ingest-source` 自动补 `--ingest-source`（模板已带则不重复）；**本模块不养 SparkSession**。
- **权限**：`/api/**` 走 HTTP Basic（`viewer/viewer` 只读，`analyst/analyst` 带 `ANALYST` 角色采样时保留 merchant_id 明文，`operator/operator` + 批作业，`auditor/auditor` 审计原文，`admin/admin` 持 `OPS` 可写 actuator 改日志级别）；静态页面（`/`、`/index.html`、`/entry.js`、`/ui/**`）、`/actuator/health`、`/actuator/info`、`/api/auth/session|login` 公开。服务无会话，控制台登录页把凭据放进每个请求头（SSE 走 fetch 流，EventSource 带不了头）；过滤器只在「没带凭据」时发挑战头，别让原生弹框盖掉登录页。
- **状态库语义**：`lake_batch.batch_runs`（共享）+ `ops.batch_runs`（归档）合并读；`history.status` 是兜底，不要编造状态。
- **OpenAPI/Swagger**：`/v3/api-docs` 公开；网关接管文档时设 `springdoc.api-docs.enabled=false`。
- **审计与原文保险箱**：`AuditService` 只记身份/动作/结果 + SQL 指纹（`logs/audit.log` + 内存环形缓冲）；原文保险箱 `AuditTextStore` 可选开启，写 Postgres `lake_audit.query_text`（AES-256），`SqlRedactor` 在写入前对 SQL 字面量脱敏。
- **状态库 DDL**：SQL 文本在 `resources/sql/state/`，由 `StateDbDdl` 装载，表名以 `StateDbTables` 为准（不要在各 Store 里硬编码）；索引单独成文件，便于老 H2 不支持 `IF NOT EXISTS` 时单独降级。新增模板要补 `StateDbDdlTest` 守卫。各 `@PostConstruct` 原有的 fail-closed / 降级策略保持不变。

## 4. 配置

- 运行配置：`conf/platform.properties`（不入库）+ `conf/platform.stack.properties`（`bin/stack.sh` 生成）。
- `lake.security.enabled=false` 关掉 Basic 认证（生产环境应由网关/IdP 接管）。

## 5. 常见踩坑

- Trino 没起：查询返回 503 并给出“先起 Trino”提示，健康检查如实报 DOWN。
- `SqlGuard` 改语义：`EXPLAIN ANALYZE` 真执行内层语句；`setReadOnly` 只是驱动标记。
- 配额/状态改动看 Postgres：`QueryQuotaService`、`JobDispatcher` 的并发/超时规则放在 `lake_batch.*` 表里；`BatchHistoryService` 读的是湖表 `ops.batch_runs`（状态库查不到时兜底）。
- `bin/smoke.sh` 失败最常见的是 401/429/公开接口不公开（security 关开状态不一致）。
