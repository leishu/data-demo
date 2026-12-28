# 对外错误码

> 本文件由 `lake-service/src/main/java/com/demo/lake/server/exception/ErrorCode.java` 生成，不要手工编辑。
> 重新生成（仓库根目录）：`ERROR_CODES_GENERATE=true bin/test.sh -pl lake-service -Dtest=ErrorCodeDocsTest`。
> CI 会比对枚举与本文，不一致即失败。

## 契约

- `code` 是契约：发布后只增不改不删；调用方只按它分支，不匹配中文文案。
- `status` 保留给网关、缓存、重试与监控；同一个 code 永远对应一个 HTTP 状态。
- `message` / `hint` 给人看，随时可改；5xx 的 message 是脱敏后的固定文案。
- `details` 给机器用（如 `runId` / `limit` / `sqlState`），空时为 `{}`。
- `traceId` 与 `X-Request-Id` 响应头、访问日志一致；排障时直接报这个值。
- 429 / 503 的退避看 HTTP 原生 `Retry-After`，错误体里没有 `retryable` 字段。

## HTTP 出口

JSON 异常、鉴权短路、静态资源 404、SSE 首帧前失败都走同一个 `ApiErrorWriter`；SSE 流已提交后只发一条 error 事件，字段与下表一致。

## 码表

| code | HTTP | message | hint | 运维提示（不对外） |
| --- | --- | --- | --- | --- |
| `QUERY_SQL_INVALID` | 400 | SQL 不合法 | 只允许单条只读语句（select / with / show / describe / explain） | SqlGuard 拒绝：空语句、多语句或非只读关键字 |
| `QUERY_SQL_FAILED` | 400 | SQL 执行失败 | 按返回的报错信息修正 SQL | Trino 拒绝执行；sqlState / errorCode 见 details |
| `SEMANTIC_QUERY_INVALID` | 400 | 语义层请求不合法 | 检查 metric / dimensions / filters 是否在指标目录的白名单内 | SemanticCatalog 白名单校验未通过 |
| `REPORT_RANGE_INVALID` | 400 | 报表查询区间不合法 | from 不能晚于 to，跨度不超过 366 天；rangeDays 只能是 7 或 30 | 报表参数/范围校验未通过：from/to 冲突、跨度超限或 rangeDays 非法 |
| `QUERY_ENGINE_UNAVAILABLE` | 503 | 查询引擎暂不可用 | 稍后重试；持续失败请联系运维并提供 traceId | 先起 Trino：bin/infra.sh up trino；或改用 bin/trino-query.sh 的本地模式校验 SQL |
| `QUOTA_EXCEEDED` | 429 | 查询配额已用尽 | 稍后重试，或联系管理员调整配额 | 调大 lake.query 下的 max-concurrent-queries / max-queries-per-minute |
| `AUTH_MISSING_CREDENTIALS` | 401 | 需要登录 | 提供有效的账号凭据后重试 | 未收到 Basic 凭据；缺失凭据才发 WWW-Authenticate 挑战 |
| `AUTH_BAD_CREDENTIALS` | 401 | 用户名或密码错误 | 检查凭据后重试 | 口令校验失败；reason 见 details |
| `AUTH_GATEWAY_CREDENTIALS_INVALID` | 401 | 网关凭据无效 | 请经网关访问 | 共享密钥校验失败；reason 见 details |
| `AUTH_MISSING_IDENTITY` | 401 | 缺少身份头 | 请经网关访问 | 网关没有注入 X-Forwarded-User |
| `AUTH_RATE_LIMITED` | 429 | 登录失败次数过多，请稍后再试 | 等失败计数窗口过期后再试 | AuthAttemptGuard 触发限流 |
| `AUTH_INSUFFICIENT_ROLE` | 403 | 没有权限 | 联系管理员分配角色，或确认功能开关 | 路径要求的角色没有命中 |
| `AUTH_LOGIN_UNAVAILABLE` | 400 | 本页不支持登录 | 认证由网关接管，请经网关访问 | external 模式下 /api/auth/login 不可用 |
| `BATCH_DISABLED` | 403 | 批作业编排已关闭 | 联系管理员开启批作业能力 | lake.batch.enabled=false |
| `BATCH_JOB_UNKNOWN` | 400 | 不支持的作业 | 用控制台列出的作业名提交 | 作业名不在 allowedJobs 白名单内 |
| `BATCH_KEY_INVALID` | 400 | 提交参数不合法 | 日期用 YYYY-MM-DD；幂等键只用字母数字与 . _ : -（最长 128 字符） | 请求体 idempotencyKey / logicalDate / runKind 或 date 查询参数未通过格式校验 |
| `BATCH_STATE_DB_UNAVAILABLE` | 503 | 运行状态库不可用 | 稍后重试；持续失败请提供 traceId | 状态库读写失败；原始异常见日志 |
| `BATCH_QUEUE_FULL` | 429 | 排队中的作业已达上限 | 等队列消化后再提交 | maxQueuedJobs 已满；上限见 details.limit |
| `BATCH_RUN_NOT_FOUND` | 404 | 没有这个运行记录 | 先用 GET /api/batch/runs 确认 runId | 状态库与湖表历史都没有该 runId |
| `BATCH_CANCEL_CONFLICT` | 409 | 当前状态无法取消作业 | 稍后重试，或联系运维处理 | 执行器不可用，或作业由其他实例执行 |
| `BATCH_NOT_READY` | 409 | 前置条件未满足 | 等上游作业完成、数据就绪后再提交 | 运行依赖或就绪信号未通过；质量门由 quality 作业的 BLOCKING 退出码经运行依赖阻断 |
| `EXPORT_APPROVAL_REQUIRED` | 403 | 导出需要先获得审批 | 先提交导出审批申请，由 EXPORT_APPROVER 批准后携带 X-Export-Approval 再导出 | lake.export.approval-required=true 且请求未带有效审批单 |
| `EXPORT_APPROVAL_INVALID` | 403 | 导出审批单无效 | 确认审批单号、申请人与导出内容是否一致，或重新申请审批 | 审批单不存在 / 未批准 / 已过期 / 已使用 / 申请人或请求指纹不匹配 |
| `EXPORT_APPROVAL_CONFLICT` | 409 | 审批单当前状态无法决策 | 刷新审批列表确认最新状态后再操作 | 重复决策、自审被拒或审批单已过期 |
| `GOV_TABLE_UNKNOWN` | 400 | 未知业务表 | 从表清单里选一个表名 | 表名不在 LineageCatalog 白名单内 |
| `GOV_QUALITY_CHECK_UNKNOWN` | 404 | 没有这个质量检查项 | 用 /api/governance/dq 里出现过的检查项名；全表口径项没有按日趋势 | 检查名不在 QualityChecks 注册表内，或 scope 不是 DAY |
| `AUDIT_SQL_TEXT_NOT_FOUND` | 404 | 没有这条查询原文 | 确认事件 ID，或联系管理员开启原文保险箱 | 保险箱未开启或记录已过期 |
| `AUDIT_RANGE_TOO_WIDE` | 400 | 审计查询时间范围过大 | 把 from / to 拆成更小的区间分段查询（单页上限见 details.limitDays） | lake.audit.page-max-days 已超；或 from 晚于 to |
| `CLIENT_BAD_JSON` | 400 | 请求体不是合法 JSON | 检查请求体 JSON 语法，并带上 Content-Type: application/json | 请求体解析失败（@RequestBody 的 ServerWebInputException） |
| `CLIENT_BAD_REQUEST` | 400 | 请求不合法 | 检查请求参数 | 框架抛出的 400，尚未归类到具体业务码 |
| `CLIENT_NOT_FOUND` | 404 | 资源不存在 | 检查请求路径或资源 ID | 框架或静态资源解析抛了 404 |
| `CLIENT_METHOD_NOT_ALLOWED` | 405 | HTTP 方法不支持 | 检查请求方法（GET / POST / ...） | 框架抛了 405 |
| `REQUEST_CONFLICT` | 409 | 请求与当前状态冲突 | 稍后重试；重复提交请复用同一个 idempotencyKey | 框架抛出的 409 |
| `CLIENT_UNSUPPORTED_MEDIA_TYPE` | 415 | 请求内容类型不支持 | 用 application/json | 框架抛了 415 |
| `REQUEST_RATE_LIMITED` | 429 | 请求过于频繁 | 稍后重试 | 框架抛出的 429，尚未归类到具体业务码 |
| `SYS_UNAVAILABLE` | 503 | 服务暂不可用 | 稍后重试；持续失败请联系运维并提供 traceId | 依赖不可用（状态库 / 执行器等） |
| `SYS_UNEXPECTED` | 500 | 服务内部错误 | 把 traceId 提供给运维定位 | 未归类异常，堆栈见服务日志 |

## 前端本地伪码（服务端不会返回）

| code | 场景 |
| --- | --- |
| `CLIENT_NETWORK` | fetch 失败：服务不可达 / 断开 / CORS |
| `CLIENT_STREAM_ERROR` | SSE error 帧缺少 code（兼容旧服务） |
| `CLIENT_UNKNOWN` | 前端拿到没有 code 的错误对象时的展示兜底 |

## 变更纪律

新错误只在满足以下任一条件时才加码：调用方会因此做不同动作，或运维要分开统计。
否则复用现有 code，把差异放进 `details`。5xx 只保留 `SYS_UNEXPECTED` 与少数 `*_UNAVAILABLE`，异常原文与部署命令只进日志。
