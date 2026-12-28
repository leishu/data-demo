# 统一指标服务与数据 API 开发交接说明

> 交接范围：PRD **§3.2 统一指标服务与数据 API**（指标目录、方言渲染、受控查询、控制台「指标」页）  
> 需求基线：`docs/应用场景产品需求文档.md` §3.2 统一指标服务与数据 API  
> 状态：**单测/构建通过（2026-12-23 复核）；T7 的渠道维度、批量与导出尚未完成真实 Trino/端点联调与导出下载验收**，尚未进入产品验收 · 接口与页面已在 `lake-service` / `lake-ui` 落地（页面目前只接单指标 `render`/`query`；批量与导出为接口能力）  
> 验收口径：本文档记录的是**单测通过**，不等于联调/验收完成；PRD §3.2 的 `[ ]` 保持未勾选，待产品按验收标准统一确认后再勾选。导出按 PRD Q7 落地**二次审批 + 带水印一次性下载**（独立 `EXPORT_APPROVER` 角色，见 §13.3）。

## 1. 交接结论

- **已交付能力**：`GET /api/semantics`（指标目录）、`GET /api/semantics/{metric}`（单指标定义）、`POST /api/semantics/render`（Trino/Spark 双方言 SQL 预览，不执行）、`POST /api/semantics/query`（固定 Trino 方言执行，走配额、只读守卫、结果截断与审计）、`POST /api/semantics/query/batch`（多指标共享维度与过滤，合成一条 SQL，占 1 个配额）、`POST /api/semantics/export`（服务端生成 `.xlsx` 导出，写 `semantic.export` 审计），以及控制台 `#/semantics`「指标语义」页。
- **本迭代补齐**（承接经营报表看板 T1/T3，属于 §3.2）：
  - 语义查询**校验失败也写审计**：`semantic.query`（`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`、不存原文）；此前只有执行路径写审计。
  - 指标文案收敛：`buyers` 的 key 保持兼容不改名，中文名统一为「下单人次」、描述明确「按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数）」；新增 `SemanticCatalogTest` 锁死 5 个指标的来源表/中文名/描述。
  - **T7 交付（2026-12-22）**：
    - **P0 渠道维度**：`gold_daily_revenue` 粒度扩为 `(dt, merchant_id, category, channel)`；`channel` 由 silver 的 `user_id` 哈希派生（demo 口径：`PMOD(HASH(user_id),3)` → `APP`/`MINI_APP`/`WEB`，同 V2b 规则）；5 个指标的维度白名单都加 `channel`；存量 gold 表由 InitJob 跑 V14 `ADD COLUMNS`（历史分区需重跑 transform 重算，见 §13.3）。
    - **P1 批量指标查询**：`POST /api/semantics/query/batch`（`metrics` 最多 5 个、不允许重复、同来源表；与单指标共用渲染器白名单与 `request_fp` 规则）。
    - **P1 Excel 导出**：`POST /api/semantics/export`（POI 6.0.1 生成 `.xlsx`，数值列写数字单元格并右对齐（金额/小数列套千分位格式，整数列不加千分位），null 留空；`QUERY` 角色；写 `semantic.export` 审计；按 Q7 须经 `/api/exports/approvals` 二次审批并带 `X-Export-Approval` 一次性下载，xlsx 带溯源水印）。
- **不在本迭代范围**：
  - 除 **渠道维度** 外，未新增其他指标或维度；后续扩展按 §8.4 流程（渠道已作为 P0 示例落地，其余待口径评审 Q4）。
  - **Spark 执行**：`render(engine=spark)` 只产出 Spark 方言 SQL 供跨引擎下推；`/api/semantics/query` 固定 Trino，不在服务层开放 Spark 执行。
- **实现原则**：口径只维护一份（`platform-common` 的 `SemanticCatalog`）；维度/过滤字段/操作符只由 `SemanticSqlRenderer` 白名单校验，调用方不能提交任意 SQL 表达式或标识符；指标来源当前全部为 `gold_daily_revenue`（聚合表，不含 `user_id`/`order_id`/`amount` 等明细敏感列）。

### 1.1 调用链（一图看清）

```mermaid
flowchart LR
    UI["lake-ui #/semantics"]
    UI -->|"① GET /api/semantics"| AF
    UI -->|"② POST /api/semantics/render"| AF
    UI -->|"③ POST /api/semantics/query"| AF
    AF["ApiAuthWebFilter<br/>requiredRoles：/api/semantics* → QUERY"] --> C[SemanticController]
    C -->|"① 目录（Mono.just，不切线程）"| CAT[SemanticCatalog<br/>编译期不可变常量]
    C -->|"② render（纯字符串渲染，无 I/O）"| R["SemanticSqlRenderer<br/>白名单校验 + 方言引号"]
    C -->|"③ query：先校验并渲染（固定 TRINO）"| R
    R -.->|"校验失败：IllegalArgumentException<br/>→ InvalidSemanticQueryException（400）"| E1["POST 校验失败：写 semantic.query<br/>outcome=error / error_code / request_fp<br/>不占配额、不进 Trino、不存原文"]
    C -->|"③' Mono<QueryResult><br/>queryWithQuota(actor, sql, limit)"| QS[QueryService]
    QS -->|"占配额：并发名额 + 60s 滑动窗口<br/>（Postgres 锁/窗口，多实例共享）"| QQ[QueryQuotaService]
    QS -->|"SqlGuard.requireReadOnly → Hikari trinoJdbc"| T[Trino]
    T --> G[(iceberg.lake.gold_daily_revenue)]
    C -.->|"③'' 成功：record semantic.query（metric / outcome=success / sql_fp / rows）<br/>+ metrics.queryExecuted(true, elapsed, rows)"| A[AuditService 异步队列]
    C -.->|"③''' 成功：AuditTextStore.save(eventId, actor, ip, sql)<br/>（仅开启原文保险箱且 redact 按配置）"| TX[(query_text 加密保险箱)]
    C -.->|"③'''' 执行失败（配额 429 / Trino 503 / SQL 失败）：<br/>record semantic.query（metric / outcome=error / error_code / request_fp / sql_fp）<br/>+ metrics.queryExecuted(false, 0, 0)"| A
```

> 读图要点：
> - **目录与渲染不占配额、不写审计、不触达 Trino**：`GET /api/semantics` 直接返回 `SemanticCatalog.METRICS`（不可变列表），`POST /api/semantics/render` 是纯字符串渲染 + 白名单校验，都在当前线程算完。
> - **查询只有一条执行链路**：`SemanticController.query` → `QueryService.queryWithQuota(actor, sql, limit)`；`QueryService.query(...)` / `execute(...)` 都是包内可见，HTTP 入口不能绕配额。
> - **校验先于执行**：`/api/semantics/query` 先渲染 SQL（固定 `Dialect.TRINO`，忽略请求里的 `engine`）；校验失败在进入 `queryWithQuota` 之前就抛出 400 —— 不占配额、不发 Trino 查询，但**仍写 1 条 `semantic.query` 审计**。
> - **配额**在 `queryWithQuota` 里通过 `Mono.usingWhen(quotas.acquire(client), ...)` 完成，正常/失败/取消都会归还；并发名额抢不到（等待超过 `acquire-timeout-ms`，默认 3000ms）或每分钟超限返回 429 `QUOTA_EXCEEDED`。
> - **审计两条旁路**：`semantic.query` 非高价值（走异步 `append`，与 `query.execute` 同队列）；`semantic.export` 属高价值事件（同步等写入，导出审计不因队列满丢弃）；三条成功路径都用 `recordIfEnqueued` 仅在事件被接受时再调 `AuditTextStore.save(...)` 固化 SQL 原文（保险箱默认关闭 `lake.audit.sql-capture-enabled=false`，关闭时 `save` 直接 no-op）。
> - **批量与导出共用查询链**：`/api/semantics/query/batch` 与 `/api/semantics/export` 都先校验并渲染 SQL（失败 400 + 留痕，不占配额），再走同一条 `QueryService.queryWithQuota`（占 1 个配额）；批量/导出校验失败分别写 `semantic.query`（`metrics` 字段）/ `semantic.export` 审计。
> - **指标来源固定**：`MetricDefinition.source` 拼接为 `PlatformConfig.catalogName() + "." + database() + "." + source`（默认 `iceberg.lake.gold_daily_revenue`），表名每一段再过标识符正则校验。

### 1.2 架构级约束（硬约束，评审/测试逐条对照）

> 「§9」列是本文档 §9 的验收条目编号（`I*` 接口与口径 / `P*` 页面级）。所有 PR 共同门禁：`mvn -B -ntp validate`（Checkstyle）、`bin/test.sh -pl lake-service`（ArchUnit + 单测）、`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest`、前端改动另跑 `npm --prefix lake-ui run lint && typecheck && test && build`。

| # | 约束 | 落地方式 | 怎么验证（测试/观测手段） | §9 |
|---|---|---|---|---|
| 1 | 口径单一事实源 | 5 个指标的 key / 中文名 / 描述 / 来源表 / 聚合表达式 / 允许维度只在 `SemanticCatalog.METRICS` 定义；服务、UI、报表都从它读取；`refund_rate` 与 `sql/adhoc/01_daily_revenue.sql` 口径一致（注释互相指向） | `SemanticCatalogTest` 锁死来源表 `gold_daily_revenue`、中文名与描述（含 `buyers` =「下单人次」）；`SemanticSqlRendererTest` 断言 `refund_rate` 用 `NULLIF` 防除零 | I14, I15 |
| 2 | 维度/过滤白名单只由渲染器校验 | 维度必须在 `metric.getDimensions()` 内（当前 5 个指标均为 `dt`/`merchant_id`/`category`/`channel`）并保序去重；过滤字段必须在同一白名单内（注意：指标名如 `gmv`、`refund_rate` 不在白名单内，不能当过滤字段）；操作符只认 `eq/neq/gt/gte/lt/lte`（大小写不敏感）；批量查询时维度逐指标校验、过滤字段必须属于所有指标维度白名单的交集；控制器把 `IllegalArgumentException` 统一翻译为 `InvalidSemanticQueryException`（400 `SEMANTIC_QUERY_INVALID`），不泄露 500 | `SemanticSqlRendererTest.非白名单维度过滤操作与表名都被拒绝`、`批量渲染拒绝空指标重复指标与越界维度`；`SemanticControllerTest.非法维度映射成语义请求异常`；真实服务 `render/query` 传非法维度/字段/操作符均 400 | I5, I6, I18 |
| 3 | 值按类型渲染，不做字符串拼接入口 | 过滤值不能为空；`dt` 字段强制 `yyyy-MM-dd` **并通过 `LocalDate.parse` 校验日历合法性**后渲染为 `DATE '...'`；其他字段先按 `BigDecimal` 数值字面量，否则单引号转义字符串（`'` → `''`）；表名每段过 `[A-Za-z_][A-Za-z0-9_]*` 正则 | `SemanticSqlRendererTest` 断言 `merchant_id = 'M''1'`、`dt >= DATE '2026-11-01'`、非法表名抛错、`dt过滤拒绝非法日历日期`（`2026-13-99` / `2026-02-30`）；`SemanticControllerTest.dt日历非法时映射为语义请求异常并写校验失败审计` | I6 |
| 4 | 双方言只差标识符引号 | Trino 用 `"ident"`、Spark 用 `` `ident` ``；SELECT 列表、`measure AS 指标名`、WHERE、GROUP BY、ORDER BY、LIMIT 由同一段代码生成，口径完全一致 | `SemanticSqlRendererTest.spark方言只改标识符引号`：`spark.replace("`", "\"") == trino`；`SemanticControllerTest.同一口径渲染成两种方言` | I3 |
| 5 | render 不执行、不占配额、不写审计 | `SemanticController.render` 只做 `dialect()` + `sql()`；`engine` 空/空白/`trino`（不区分大小写）→ Trino，`spark` → Spark，其它 → 400 `SEMANTIC_QUERY_INVALID` | `SemanticControllerTest` + 真实服务实测（非法引擎 400）；render 不经过 `QueryService`（代码结构保证） | I3, I4 |
| 6 | 查询固定 Trino，唯一入口走配额 | `query` 忽略请求的 `engine`（总是 `sql(request, TRINO, true)`）；执行只走 `QueryService.queryWithQuota(actor, sql, limit)`（`limit` 是 `resolveLimit` 收口后的有效上限）；`query(...)`/`execute(...)` 包内可见，不对外暴露免配额入口 | 代码结构 + `SemanticControllerTest` 用测试替身断言 `queryWithQuota` 只调用一次且 limit 为有效上限；`QueryQuotaServiceTest` 覆盖并发名额/滑动窗口/租约回收/通知唤醒；`ApiAuthWebFilter` 只读守卫见约束 8 | I8, I9 |
| 7 | 行数上限单一口径 + 截断探测 | 有效上限只在控制器 `resolveLimit` 收口：请求 `limit` 未传或 ≤0 → `lake.query.max-rows`（默认 1000），否则 `min(limit, max-rows)`；渲染器不再自行夹取（原 `min(limit, 1000)` 硬上限已移除）；**执行路径**（`query`/`query/batch`/`export`）SQL 用 `LIMIT 有效上限+1` 多取 1 行，`QueryService.read` 只保留有效上限行、读到第 limit+1 行即丢弃并置 `truncated=true`，再叠加字符预算 `max-result-chars`（默认 16 MiB）截断；预览 SQL 只给有效上限（不带 +1） | `SemanticSqlRendererTest.渲染器按传入limit输出不再自行夹到一千`；`QueryServiceTest.行数达到上限且存在多出的一行时标记截断`（1001 行：limit=1000 → 1000 行 + truncated=true；刚好 1000 行 → truncated=false；limit=5 → 5 行 + truncated=true，同步与流式都测）；`SemanticControllerTest.查询limit超过maxRows时按上限夹取且SQL多取一行探测截断` / `渲染预览与执行共用maxRows口径` / `导出成功返回xlsx并带截断响应头与成功审计` | I7 |
| 8 | 角色与鉴权 | `ApiAuthWebFilter.requiredRoles`: `/api/semantics*` 落在只读路径分支 → `QUERY`；无 `QUERY` 403 `AUTH_INSUFFICIENT_ROLE`；未认证 401；`/api/audit/sql/{eventId}` 另需 `AUDITOR` | 2026-12-22 真实服务实测：`auditor` 调 `/api/semantics` → 403、未认证 → 401、`viewer/operator` → 200；`ApiAuthWebFilterTest` 对六个 `/api/semantics*` 路径均有独立 `→ QUERY` 断言 | I13 |
| 9 | 命名/格式/ArchUnit 门禁 | Controller 请求体参数名统一 `request`；嵌套 DTO `SemanticRequest` / `BatchQueryRequest`（`*Request`）、`FilterItem`（`*Item`）；导出写入器 `SemanticExportWriter`（`*Writer`）；指标键 `gmv/orders/buyers/net_revenue/refund_rate` 保持 snake_case 兼容 | `mvn -B -ntp validate`；`bin/test.sh -pl lake-service`（含 `NamingArchitectureTest` 等 ArchUnit） | 共同门禁 |
| 10 | 阻塞 JDBC 不跑事件循环 | `queryWithQuota → query(...)` 内部 `Mono.fromCallable(...).subscribeOn(blocking)`；目录/渲染无 I/O 留在调用线程 | 代码评审 + 单测（控制器返回 `Mono`）；`bin/smoke.sh` 语义接口在事件循环上正常返回 | I8 |
| 11 | 审计 `semantic.query` / `semantic.export` 必留痕 | `query` / `query/batch` 走 `semantic.query`（非高价值、异步队列）：成功字段 = `metric`（批量用 `metrics`）+ `outcome=success` + `sql_fp` + `rows`；校验失败字段 = `metric`/`metrics` + `outcome=error` + `error_code=SEMANTIC_QUERY_INVALID` + `request_fp`（无 `sql_fp`，不存原文、不占配额）；执行失败字段 = `metric`/`metrics` + `outcome=error` + `error_code`（`ErrorMapper` 映射，如 `QUOTA_EXCEEDED`/`QUERY_ENGINE_UNAVAILABLE`/`QUERY_SQL_FAILED`）+ `request_fp` + `sql_fp`；`export` 走独立的 `semantic.export`（**高价值事件**：同步等写入并计入降级，导出审计不因队列满丢弃；字段同单指标 `query`，执行失败也带 `error_code`/`request_fp`/`sql_fp`）；三条成功路径都用 `recordIfEnqueued`，**仅当 eventId 非 null 时**才调 `AuditTextStore.save`，不留孤儿；公共上下文由 `AuditService` 自动注入 | `SemanticControllerTest`（单指标/批量/导出的校验失败、**成功链路**与**执行失败**审计字段、`recordIfEnqueued` 返回 null 时不写原文）；`AuditServiceTest`/`AuditEventWriterTest` 覆盖队列丢弃与高价值判定（含 `semantic.export`） | I10, I11, I18, I19 |
| 12 | SQL 原文保险箱 | 成功路径（`query` / `query/batch` / `export`）`AuditTextStore.save(eventId, actor, ip, sql)`：仅 `lake.audit.sql-capture-enabled=true` 时落库；AES-256-GCM（`LAKE_AUDIT_KEY`，base64 32 字节，`key_id` 支持轮换）、`redact=true` 时字符串字面量掩码；保留期 `query-text-retention-days`（0 回退 `retention-days`，默认 30 天）；读取 `GET /api/audit/sql/{eventId}` 需 `AUDITOR` 且再记一条 `audit.text_access`；保险箱关闭/记录过期返回 404 `AUDIT_SQL_TEXT_NOT_FOUND` | 真实服务实测：关闭时读 404；临时开启（`LAKE_AUDIT_SQLCAPTUREENABLED=true` + 临时 `LAKE_AUDIT_KEY`）后 `viewer` 查询成功 → `auditor` 读回原文（`redacted=true`、`key_id=v1`）→ 200；`AuditEventStoreTest` / `AuditTextStore` 相关用例 | I12 |
| 13 | 渠道维度（T7 P0） | `gold_daily_revenue` 粒度扩为 `(dt, merchant_id, category, channel)`；`channel` 由 silver 的 `user_id` 哈希派生（demo 口径，同 V2b：`PMOD(HASH(user_id),3)` → `APP`/`MINI_APP`/`WEB`），不依赖 `silver.channel` 列；存量 gold 表由 InitJob 跑 V14 `ADD COLUMNS`（历史分区需重跑 transform 重算） | `SemanticCatalogTest`（维度含 `channel`）、`SemanticSqlRendererTest.渠道维度可分组可过滤`、`TransformSqlTest`、`IcebergLocalRoundTripTest`（gold `channel` 非 NULL）；最终需真实服务按 `channel` 分组/过滤验证 | I6, I17 |
| 14 | 批量指标查询（T7 P1） | `POST /api/semantics/query/batch`：`metrics` 最多 5 个、不允许重复、必须同一来源表；与单指标共用 `SemanticSqlRenderer.renderBatch`（维度逐指标判白名单、过滤字段取维度交集），合成一条 SQL（列 = 维度 + 各指标 `measure AS 指标名`）；固定 Trino，走 `queryWithQuota` 占 1 个配额 | `SemanticSqlRendererTest.批量渲染多个指标共享维度过滤且只占一条SQL` / `批量渲染拒绝空指标重复指标与越界维度`；`SemanticControllerTest.批量查询空指标列表写入校验失败审计` / `批量查询拒绝未知重复超限指标与null过滤并留痕` | I18 |
| 15 | Excel 导出（T7 P1） | `POST /api/semantics/export`：请求体同 `SemanticRequest`（单指标，固定 Trino）；服务端 `SemanticExportWriter` 用 Apache POI 6.0.1 生成 `.xlsx`（带水印时首行为可见水印横幅，次行表头加粗；数值列写数字单元格并右对齐（金额/小数列套千分位格式，整数列不加千分位），超精度 DECIMAL 用千分位字符串保精度，null 留空）；响应 `Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` + `Content-Disposition: attachment; filename="semantic-<metric>-<UTC时间戳>.xlsx"` + `X-Truncated: true|false`（与 `truncated` 一致）+ `Cache-Control: no-store`；走同一配额/审计/原文保险箱，写高价值 `semantic.export` 审计（同步等写入）；**按 PRD Q7 已落地二次审批与水印**：须先经 `/api/exports/approvals` 申请并由 `EXPORT_APPROVER` 批准，导出带导出人/审批人/审批单号水印且一次性消费（见 §13.3） | `SemanticExportWriterTest`（读回 xlsx 断言表头/行值/null 空单元）；`SemanticControllerTest` 覆盖导出校验失败审计、响应头/文件名、**成功链路（xlsx 内容 + X-Truncated=true）与执行失败审计**；真实服务导出与下载待联调 | I19 |

## 2. 页面入口与权限

| 项 | 约定 | 说明 |
|---|---|---|
| 页面路由 | `#/semantics` | 沿用现有 hash 路由；在 `lake-ui/src/router.js` 注册，`meta.title=指标语义`、`meta.subtitle=受控口径查询，可预览 Trino / Spark 两种方言 SQL` |
| 菜单 | 左侧导航第 4 项「指标」 | `lake-ui/src/components/AppShell.vue`：`{ key: '/semantics', label: '指标', index: '4' }` |
| 权限 | 需要 `QUERY` 角色 | 六个接口（`GET /api/semantics`、`/{metric}`、`render`、`query`、`query/batch`、`export`）都在 `/api/semantics*`，`ApiAuthWebFilter.requiredRoles` 映射为 `QUERY`；无角色 403，未认证 401；导出另需审批单 `X-Export-Approval`（Q7 已落地，见 §13.3） |
| 写操作 | 无 | 页面只做受控只读查询与 SQL 预览；不提供任意 SQL 输入框；`export` 也只读服务端已校验的语义 SQL |
| 审计 | `query` / `query/batch` → `semantic.query`；`export` → `semantic.export` | 目录、单指标、`render` 不写审计、不占配额；`query` / `query/batch` / `export` 成功与两类失败都写（见 §8.2） |
| 敏感数据 | 仅聚合数据 | 5 个指标来源均为 `gold_daily_revenue`（字段 `dt`/`merchant_id`/`category`/`channel`/`order_cnt`/`buyer_cnt`/`gmv`/`refund_amount`/`net_revenue`），不含 `user_id`/`order_id`/`amount`；`merchant_id` 与 `channel` 属于聚合表业务维度，按 §3.1 已确认决策保持 `QUERY` 可见。若未来引入明细来源指标，必须经 `MaskingCatalog` 按角色解析目标视图（见 §8.4） |

## 3. 页面结构与区块

```text
指标语义（#/semantics）
├── 指标定义卡片
│   ├── 指标下拉：5 个指标（label 展示中文名，value 为 key）
│   ├── 指标说明：description + measure（口径表达式）
│   ├── 维度复选：来自 metric.dimensions（dt / merchant_id / category / channel）
│   ├── 过滤条件行：字段下拉（同维度白名单）+ 操作符下拉（6 种）+ 值输入 + 删除；「+ 加条件」
│   └── 操作区：执行指标查询（主按钮）+ 方言下拉（Trino SQL / Spark SQL）+ 预览 SQL
├── 错误提示（ErrorNotice，折叠展示错误体 + 重试按钮，仅在出错时出现）
├── 生成的 SQL 卡片（仅在预览成功后出现，`<pre>` 展示所选方言 SQL）
└── 结果卡片
    ├── 卡片头：行数 · 耗时（有结果时）
    └── ResultTable（列名/类型、行号、NULL 样式、截断标记、复制 TSV）或 el-empty 引导语
```

## 4. 数据与口径

### 4.1 底层数据

数据源表：`iceberg.lake.gold_daily_revenue`（指标目录中 `source = gold_daily_revenue`，服务端按 `PlatformConfig` 的 catalog/database 拼全限定名）

| 字段 | 类型 | 含义 |
|---|---|---|
| `dt` | DATE | 业务日期（UTC 日标签） |
| `merchant_id` | STRING | 商户号 |
| `category` | STRING | 品类 |
| `channel` | STRING | 下单渠道（`APP` / `MINI_APP` / `WEB`）；由 silver 的 `user_id` 哈希派生（demo 口径：`PMOD(HASH(user_id),3)`，同 V2b 规则） |
| `order_cnt` | BIGINT | 有效订单数 |
| `buyer_cnt` | BIGINT | `(dt, merchant_id, category, channel)` 粒度下的去重下单用户数；跨分组求和是**人次**，不是去重人数 |
| `gmv` | DECIMAL(18,2) | 成交总额 |
| `refund_amount` | DECIMAL(18,2) | 退款金额 |
| `net_revenue` | DECIMAL(18,2) | 净收入 = GMV − 退款 |

### 4.2 指标目录（5 个）

| key | 中文名（label） | 描述（description） | 来源表（source） | 聚合表达式（measure） | 允许维度 |
|---|---|---|---|---|---|
| `gmv` | 成交总额 | 有效订单的 GMV 之和 | `gold_daily_revenue` | `SUM(gmv)` | `dt`, `merchant_id`, `category`, `channel` |
| `orders` | 有效订单数 | 计入口径的订单数之和 | `gold_daily_revenue` | `SUM(order_cnt)` | 同上 |
| `buyers` | 下单人次 | 按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数） | `gold_daily_revenue` | `SUM(buyer_cnt)` | 同上 |
| `net_revenue` | 净收入 | GMV 扣掉退款后的金额之和 | `gold_daily_revenue` | `SUM(net_revenue)` | 同上 |
| `refund_rate` | 退款率 | 退款金额 / GMV | `gold_daily_revenue` | `SUM(refund_amount) / NULLIF(SUM(gmv), 0)` | 同上 |

> - `refund_rate` 的口径与 `sql/adhoc/01_daily_revenue.sql` 保持一致（退款金额 / GMV、`NULLIF` 防除零、返回 0~1 比例），改任一处须同步另一处。
> - `buyers` key 保持兼容不改名；中文名/描述在经营报表迭代中已统一为「下单人次」；T7 渠道维度把 gold 粒度扩为 `(dt, merchant_id, category, channel)`，因此描述/维度同步包含 `channel`（同一用户跨渠道会分别计入，属「人次」口径的自然结果）。
> - 新增指标必须写明 `name`（key）、`label`、`description`、`source`、`measure`、`dimensions`，并同步 `SemanticCatalogTest`（锁死来源/中文名/描述）与必要的 `SemanticSqlRendererTest`。

### 4.3 维度与过滤白名单

- **维度白名单**：每个指标的 `dimensions`（当前 5 个指标都是 `dt`、`merchant_id`、`category`、`channel`）。渲染器按请求顺序保序去重；`null` 或不在白名单的值抛 `IllegalArgumentException("指标 <name> 不支持维度: <dim>")` → 400 `SEMANTIC_QUERY_INVALID`。批量查询时每个维度都要在**每个**指标的白名单内，过滤字段必须属于所有指标维度白名单的交集。
- **过滤字段白名单**：过滤 `field` 必须在同一 `dimensions` 白名单内（指标名如 `gmv`/`refund_rate` 不是维度，不能作为过滤字段）；不合法 → 400，消息 `过滤字段不在指标维度白名单里: <field>`。
- **操作符白名单**（大小写不敏感，内部按小写匹配）：

| op | SQL 符号 | 说明 |
|---|---|---|
| `eq` | `=` | 等于 |
| `neq` | `<>` | 不等于 |
| `gt` | `>` | 大于 |
| `gte` | `>=` | 大于等于 |
| `lt` | `<` | 小于 |
| `lte` | `<=` | 小于等于 |

  其它操作符（如 `like`）→ 400 `不支持的过滤操作: <op>`。
- **过滤值字面量**（`SemanticSqlRenderer.literal`）：
  - 值 `null` 或空串 → 400 `过滤值不能为空: <field>`；
  - `field = dt`：必须匹配 `\d{4}-\d{2}-\d{2}` 并通过 `LocalDate.parse` 校验日历合法性，再渲染为 `DATE '<value>'`；格式或日历非法（如 `2026-13-99`、`2026-02-30`）均在渲染阶段 400 `SEMANTIC_QUERY_INVALID`；
  - 其它字段：先尝试 `new BigDecimal(value)`，成功则作为数值字面量裸写；否则渲染为单引号字符串，内部 `'` 转义为 `''`（如 `M'1` → `'M''1'`）。
- 所有维度/过滤只作用于 `gold_daily_revenue` 聚合后的受控查询，不接受调用方提交任意列、任意函数或 HAVING/子查询。

### 4.4 SQL 形态

渲染结果固定为：

```sql
SELECT <dims 逐个按方言引号, ...>, <measure> AS <指标名按方言引号>
FROM <catalog>.<database>.<source>
[WHERE <过滤条件 AND 连接...>]
[GROUP BY <dims 逐个按方言引号, ...>
 ORDER BY <首个维度> DESC]
LIMIT <有效上限[+1]>
```

- 无维度时没有 `GROUP BY` / `ORDER BY`，聚合返回 1 行。
- 有维度时 `ORDER BY` 固定取**第一个维度** `DESC`（不是所有维度）；`dims` 为空时不排序。
- 有效上限只在控制器 `resolveLimit` 收口：`limit<=0` 或未传取 `lake.query.max-rows`（默认 1000），否则 `min(limit, max-rows)`；渲染器不再自行夹到 1000。`/render` 预览写 `LIMIT <有效上限>`；**执行路径**（`/query`、`/query/batch`、`/export`）写 `LIMIT <有效上限+1>` 多取 1 行，`QueryService.read` 读到第 limit+1 行时丢弃并置 `truncated=true`。`LIMIT` 为整数常量，不是绑定参数。
- 方言差异只有标识符引号：Trino 双引号 `"dt"`，Spark 反引号 `` `dt` ``；`measure` 表达式与过滤字面量两方言一致。

真实渲染示例（`POST /api/semantics/render` 实测）：

```sql
-- engine=trino, metric=gmv, dimensions=[dt, merchant_id],
-- filters=[{field:dt,op:gte,value:2026-12-01},{field:merchant_id,op:eq,value:M001}], limit=5
SELECT "dt", "merchant_id", SUM(gmv) AS "gmv"
FROM iceberg.lake.gold_daily_revenue
WHERE "dt" >= DATE '2026-12-01' AND "merchant_id" = 'M001'
GROUP BY "dt", "merchant_id" ORDER BY "dt" DESC LIMIT 5

-- engine=spark, metric=refund_rate, dimensions=[dt], limit=0（→ max-rows=1000）
SELECT `dt`, SUM(refund_amount) / NULLIF(SUM(gmv), 0) AS `refund_rate`
FROM iceberg.lake.gold_daily_revenue
GROUP BY `dt` ORDER BY `dt` DESC LIMIT 1000
```

> 绑定与注入边界：语义渲染器把校验后的字面量直接写进 SQL（与报表的 JDBC `?` 绑定不同），安全性完全依赖「维度/字段/操作符白名单 + 表名标识符正则 + 值类型化与引号转义」；不得绕过 `SemanticSqlRenderer` 手拼 SQL。
>
> 批量查询 SQL 形态（`/api/semantics/query/batch`，`SemanticSqlRenderer.renderBatch`）：
> ```sql
> SELECT <dims...>, <m1.measure> AS "<m1.name>", <m2.measure> AS "<m2.name>"
> FROM <catalog>.<database>.<同一来源表>
> [WHERE <过滤条件 AND 连接...>]
> [GROUP BY <dims...> ORDER BY <首个维度> DESC]
> LIMIT <有效上限[+1]>
> ```

## 5. 接口方案

六个接口统一前缀 `/api/semantics`（目录、单指标、render、query、query/batch、export），均需要 `QUERY` 角色（`ApiAuthWebFilter.requiredRoles`）。错误响应统一为 `{code, status, message, hint, details, traceId}`（见 `docs/ERROR_CODES.md`）。

请求体公共结构（`SemanticController.SemanticRequest`）：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `metric` | string | 是 | 指标 key，见 §4.2 |
| `dimensions` | string[] | 否 | 维度列表，须在指标维度白名单内；保序去重；空/不传 = 不分组 |
| `filters` | FilterItem[] | 否 | `{field, op, value}` 列表，多条之间 `AND` |
| `limit` | int | 否 | 不传或 ≤0 用 `lake.query.max-rows`（默认 1000）；超过 `max-rows` 按 `max-rows` 夹取（渲染器不再另设 1000 硬上限） |
| `engine` | string | 否 | **仅 `render` 生效**：`trino`（默认/空白）或 `spark`（大小写不敏感）；`query` 固定 Trino、忽略该字段 |

### 5.1 指标目录接口

**`GET /api/semantics`** → 200，`List<MetricDefinition>`：

```json
[
  {
    "name": "buyers",
    "label": "下单人次",
    "description": "按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数）",
    "source": "gold_daily_revenue",
    "measure": "SUM(buyer_cnt)",
    "dimensions": ["dt", "merchant_id", "category", "channel"]
  }
]
```

**`GET /api/semantics/{metric}`** → 200 返回单个 `MetricDefinition`；不存在 → 400 `SEMANTIC_QUERY_INVALID`（`没有这个指标: <metric>`）。两者都不占配额、不写审计、不触达 Trino。

### 5.2 SQL 预览接口

**`POST /api/semantics/render`** → 200，返回 `{engine, sql}`（JSON 字段顺序不保证）：

```json
{
  "engine": "trino",
  "sql": "SELECT \"dt\", SUM(gmv) AS \"gmv\" FROM iceberg.lake.gold_daily_revenue GROUP BY \"dt\" ORDER BY \"dt\" DESC LIMIT 5"
}
```

- 不执行 SQL、不占配额、不写审计；`limit` 按与 `/query` 相同的有效上限渲染（不带执行的 +1 探测行）。
- `engine` 非 `trino`/`spark`（大小写不敏感，空白视为 `trino`）→ 400 `SEMANTIC_QUERY_INVALID`（`不支持的引擎: <engine>（可选 trino / spark）`）。
- 校验失败（维度/过滤/指标/limit 之外的所有非法输入）→ 400 `SEMANTIC_QUERY_INVALID`，**不写审计**（render 不是审计事件）。

### 5.3 受控查询接口

**`POST /api/semantics/query`** → 200，返回 `QueryResult`（与 `POST /api/query` 完全同结构）：

```json
{
  "columns": [
    {"name": "dt", "type": "date", "comment": null},
    {"name": "gmv", "type": "decimal(38,2)", "comment": null}
  ],
  "rows": [["2026-12-22", "859251.93"], ["2026-12-21", "972195.74"]],
  "rowCount": 2,
  "truncated": false,
  "elapsedMs": 67,
  "stats": null
}
```

- 执行固定 Trino 方言（忽略请求 `engine`）；内部调用 `QueryService.queryWithQuota(actor, sql, limit)`（`limit` 为 `resolveLimit` 后的有效上限），走 `SqlGuard.requireReadOnly`、配额、超时（`timeout-seconds` 默认 60）、行数/字符预算截断。
- 响应列值一律为字符串或 `null`；执行 SQL 为 `LIMIT <有效上限+1>`，读到第 limit+1 行即丢弃并置 `truncated=true`（行数不超过上限）。
- 执行侧仍按 `max-rows` 与字符预算再截断（若调用方 SQL 未多取 1 行，行数截断无法被感知，因此控制器渲染执行 SQL 时固定 +1）。

执行顺序（写死）：请求绑定 → `metric`/维度/filters/engine 校验与 SQL 渲染（失败 400 `SEMANTIC_QUERY_INVALID`，写校验失败审计，不占配额、不发 Trino）→ `queryWithQuota` 占配额（429 `QUOTA_EXCEEDED`）→ Trino 执行（503 `QUERY_ENGINE_UNAVAILABLE` / 400 `QUERY_SQL_FAILED`）→ 成功返回 + 审计/原文/指标。

### 5.4 错误场景

| 场景 | 期望行为 |
|---|---|
| `metric` 为空或不存在 | 400 `SEMANTIC_QUERY_INVALID`；写 `semantic.query` 校验失败审计（`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`、无 `sql_fp`），不占配额、不发 Trino。**消息细分**：`metric` 缺失或为 `null` → `metric 不能为空`（请求体整体为 `null` 同）；`metric` 非 `null` 但不在目录（含空串 `""`）→ `没有这个指标: <metric>`（空串时消息末尾为空） |
| 过滤条件列表含 `null` 元素（如 `filters: [null]`） | 400 `SEMANTIC_QUERY_INVALID`（`过滤条件不能为空`）；`render`/`query` 同拦；`query` 走校验失败审计（`metric`、`outcome=error`、`error_code`、`request_fp`），不占配额、不发 Trino，不出现 NPE/500 |
| 维度/过滤字段/操作符/过滤值/引擎非法 | 400 `SEMANTIC_QUERY_INVALID`（消息指明具体字段/操作/值），同上写校验失败审计 |
| 日期格式非法（`dt` 过滤值不是 `yyyy-MM-dd`） | 400 `SEMANTIC_QUERY_INVALID`（`dt 过滤值必须是 yyyy-MM-dd: <value>`）；在渲染阶段拒绝，不发 Trino |
| `dt` 值格式合法但日历非法（如 `2026-13-99`、`2026-02-30`） | 渲染阶段即 400 `SEMANTIC_QUERY_INVALID`（`dt 过滤值不是合法日期: <value>`），写校验失败审计，不占配额、不发 Trino |
| 查询配额超限（并发等待超 `acquire-timeout-ms` 或每分钟超 `max-queries-per-minute`） | 429 `QUOTA_EXCEEDED`（带 `Retry-After`）；执行失败审计（`metric` + `outcome=error` + `error_code=QUOTA_EXCEEDED` + `request_fp` + `sql_fp`）；不保存原文 |
| Trino 不可用 / 连接池打满 / 语句超时 | 503 `QUERY_ENGINE_UNAVAILABLE`；执行失败审计同上（`error_code=QUERY_ENGINE_UNAVAILABLE`）；不保存原文 |
| SQL 只读守卫拒绝（理论上生成 SQL 永远是只读 SELECT，兜底） | 400 `QUERY_SQL_INVALID`；执行失败审计 |
| 通用查询返回行数/字符超限 | `truncated=true` 且行数不超 `max-rows`、字符不超 `max-result-chars` |
| 未认证 / 角色不足 | 401 `AUTH_MISSING_CREDENTIALS` / 403 `AUTH_INSUFFICIENT_ROLE`；不写 `semantic.query` 审计 |
| 读取 SQL 原文：保险箱未开启或过期 | 404 `AUDIT_SQL_TEXT_NOT_FOUND`（`没有这条查询原文，或保险箱未开启`） |
| 渲染器校验异常（`IllegalArgumentException`） | 控制器翻译为 400 `SEMANTIC_QUERY_INVALID`，不得落成 500 |
| 批量查询：`metrics` 缺失/为空、含重复/未知指标、超过 5 个、跨来源表、或维度/过滤不满足全部指标白名单 | 400 `SEMANTIC_QUERY_INVALID`（消息如 `metrics 不能为空` / `指标名不能为空` / `指标不能重复: <name>` / `没有这个指标: <name>` / `批量查询最多 5 个指标`）；写 `semantic.query` 校验失败审计（`metrics`、`outcome=error`、`error_code`、`request_fp`），不占配额、不发 Trino |
| 导出：请求非法（同 `/query` 校验规则） | 400 `SEMANTIC_QUERY_INVALID`；写 `semantic.export` 校验失败审计（`metric`、`outcome=error`、`error_code`、`request_fp`），不占配额、不发 Trino、不生成 xlsx |
| 导出：执行阶段失败（429/503/400 SQL 失败等） | 与 `/query` 同错误码；`semantic.export` 执行失败审计（`metric` + `outcome=error` + `error_code` + `request_fp` + `sql_fp`）；不保存原文 |

### 5.5 明确不采用的备选方案

- **允许调用方提交 SQL 表达式/任意列名**：会绕过指标口径单一事实源与白名单，直接否定语义层存在意义 —— 不采用。
- **语义层直接执行 Spark 方言**：服务层没有 Spark 会话资源规划与配额模型；本迭代只在 `render` 产出 Spark SQL 供外部调度/Spark 侧使用，执行只走 Trino —— 不采用。
- **让 `/api/semantics/query` 复用到 `/api/query` 的免配额执行**：会绕过并发/分钟配额与审计口径 —— 不采用；唯一执行入口为 `queryWithQuota`。
- **批量查询循环调多次 `queryWithQuota`**：会多占配额且多次往返，无法保证多个指标口径同一快照 —— 不采用；改为合成一条 SQL（共享维度与过滤，固定 Trino）。
- **导出放在浏览器端拼 Excel**：结果需先离开服务端、限额与审计在客户端可绕过 —— 不采用；服务端生成 xlsx（POI 6.0.1），与查询同一条配额与审计链路。

### 5.6 批量指标查询接口

**`POST /api/semantics/query/batch`** → 200，返回 `QueryResult`（结构与 `/query` 相同，列 = 维度 + 各指标列，按 `metrics` 顺序）。

请求体（`SemanticController.BatchQueryRequest`）：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `metrics` | string[] | 是 | 指标 key 列表，1~5 个，不允许重复（`指标不能重复: <name>`）、必须在目录里、必须同一来源表；按请求顺序输出列 |
| `dimensions` | string[] | 否 | 维度列表，须在每个指标的维度白名单内；保序去重 |
| `filters` | FilterItem[] | 否 | 过滤条件，字段须属于所有指标维度白名单的交集；null 项 → 400 `过滤条件不能为空` |
| `limit` | int | 否 | 同 `/query`（有效上限 `min(limit, max-rows)`；执行 SQL 多取 1 行探测截断） |

```json
POST /api/semantics/query/batch
{"metrics":["gmv","orders"],"dimensions":["dt"],"filters":[{"field":"channel","op":"eq","value":"APP"}],"limit":100}
```

- 固定 Trino 方言；生成 SQL 形如 `SELECT "dt", SUM(gmv) AS "gmv", SUM(order_cnt) AS "orders" FROM iceberg.lake.gold_daily_revenue WHERE "channel" = 'APP' GROUP BY "dt" ORDER BY "dt" DESC LIMIT 101`（请求 `limit=100`，执行 SQL 多取 1 行探测截断；`/render` 预览仍为 `LIMIT 100`）。
- 占 **1 个**查询配额；成功/失败审计写 `semantic.query`，字段用 `metrics`（逗号连接、保序去重）而不是 `metric`；成功同样保存 SQL 原文到保险箱（若开启）。
- `request_fp = fingerprint(metrics + "\n" + dimensions + "\n" + filters + "\n" + limit)`（`metrics` 保序去重；dimensions/filters 去重排序；`null` → 空串；请求对象 `null` 或字段全空时整串为 `"\n\n\n"` → 指纹）。

### 5.7 Excel 导出接口

**`POST /api/semantics/export`** → 200，`Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`，`Content-Disposition: attachment; filename="semantic-<metric>-<UTC时间戳>.xlsx"`（文件名只保留 `[A-Za-z0-9_-]`，其余字符替换为 `_`）。

- 请求体与 `/query` 相同（`SemanticRequest`，单指标，固定 Trino；忽略 `engine`）；校验、配额、超时、截断、原文保险箱与 `/query` 完全一致。
- 工作簿由 `SemanticExportWriter.toXlsx(result)` 生成：无审批水印关闭时首行表头（加粗）+ 数据行，带水印时首行为可见水印横幅、次行表头；数值列写数字单元格右对齐，只有金额/小数列套千分位格式（`#,##0.00` 按最大小数位扩展），整数计数列（订单数等）只右对齐不加千分位；超 double 精确范围的 DECIMAL 用千分位字符串保精度，`null` 单元格留空；单 sheet `semantic-query`。
- 审计写独立事件 `semantic.export`（成功：`metric`/`outcome=success`/`sql_fp`/`rows`；校验失败：`metric`/`outcome=error`/`error_code`/`request_fp`；执行失败：`metric`/`outcome=error`/`error_code`/`request_fp`/`sql_fp`）。
- **导出审批与水印（PRD Q7，2026-12-28 落地）**：二次审批 + 带水印一次性下载，独立 `EXPORT_APPROVER` 角色且禁止自审，审批单绑定请求指纹；导出仅限单指标（批量导出未实现，记 §13.3）。
- 依赖：`org.apache.poi:poi-ooxml:6.0.1`（仅 `lake-service`）。

## 6. 交互与状态

### 6.1 默认值与行为

- 首次进入：`onMounted` 调 `GET /api/semantics`，默认选中列表第一个指标（`gmv`）；维度、过滤、SQL、结果均为空。
- 切换指标：清空已选维度、过滤条件、已预览 SQL 与上次结果（避免旧指标选项残留）。
- 维度：`el-checkbox-group` 按 `metric.dimensions` 渲染（当前为 `dt` / `merchant_id` / `category` / `channel`），可多选、可不选（不选＝不分组，聚合返回 1 行）。页面目前只调用单指标 `render`/`query`；批量查询与 Excel 导出为接口能力，未加页面入口（见 §13.3）。
- 过滤：`+ 加条件` 追加一行（字段默认取 `metric.dimensions[0]`，操作符默认 `eq`，值空）；值在发送前 `trim`，为空的行**不发送**；同字段多条过滤之间 `AND`。
- 执行指标查询：请求体 `{metric, dimensions, filters, limit: 500}`（页面固定 `limit=500`，**不带 `engine`**）；`running` 期间按钮 loading 且 `run()` 早返回，防重复提交；成功后展示结果卡片（行数、耗时、结果表），失败时清空旧结果并展示 `ErrorNotice`（重试按钮按最近失败的操作路由：目录失败重拉目录、查询失败重跑 `run()`、预览失败重新 `preview()`）。
- 预览 SQL：发送 `{...payload, engine}`，`engine` 由方言下拉决定（`Trino SQL` / `Spark SQL`）；仅把返回 SQL 展示在「生成的 SQL」卡片，不执行、不占配额；切换方言不会自动重新预览，需要再点一次。卡片标题的方言取自**预览成功时的快照**（`sqlEngine`，来自响应 `engine` 或请求 `engine`），因此只切下拉不重新预览时，标题仍与卡片内旧 SQL 一致。
- 错误提示：`ErrorNotice` 展示统一错误体（`code`/`message`/`hint`/`traceId`）；`QUERY_ENGINE_UNAVAILABLE`（503）只走页面内错误卡片，不再弹重复的 toast，其它错误额外 `ElMessage.error`。
- 不做 URL 持久化、不自动轮询、无写操作；刷新页面恢复初始态。

### 6.2 页面状态

| 状态 | 页面表现 |
|---|---|
| 加载中（执行查询） | 主按钮 loading，禁止重复提交；上次结果保留或按实现清空（当前实现：成功前不清空旧 `result`，仅清除旧 `error`；请求开始前 `error=null`） |
| 成功有结果 | 结果卡片显示 `rowCount` 行 · `elapsedMs` ms + `ResultTable`（列名/类型、行号、NULL 单元格、复制 TSV）；`truncated=true` 时显示「已截断」标签与提示 |
| 成功但 0 行 | `ResultTable` 空态「该语句没有返回任何行」；卡片头显示 `0 行` |
| 校验失败 400 | `ErrorNotice` 显示 `SEMANTIC_QUERY_INVALID` 文案与重试；不弹空白图表/不出现 500 信息 |
| 配额 429 / 引擎 503 | `ErrorNotice` 显示 `QUOTA_EXCEEDED`/`QUERY_ENGINE_UNAVAILABLE` 与 traceId；保留当前筛选；503 不重复弹 toast |
| 鉴权失败 401/403 | 由全局登录态/错误提示处理（401 踢回登录页，403 展示无权限错误体） |
| 无指标/目录请求失败 | 首次 `api.semantics()` 失败时设置 `error` 与 `failureKind=catalog`，页面展示「指标目录加载失败」；`ErrorNotice @retry="retry"` 按 `failureKind` 分派：目录失败重新 `loadMetrics()`、查询失败 `run()`、预览失败 `preview()`，标题分别为「指标目录加载失败」「指标查询失败」「SQL 预览失败」 |

### 6.3 数字与文案格式

- 页面不自行格式化数值：结果表直接展示服务端返回的字符串；列头展示「字段名 + 数据库类型」（如 `gmv` / `decimal(38,2)`），数值类型右对齐、`NULL` 用弱化样式显示。
- 指标下拉展示 `label`（中文名），指标说明展示 `description · measure`。
- 行数/耗时：`{rowCount} 行 · {elapsedMs} ms`（卡片头与 `ResultTable` 头部各有一处，见 §13.3 小瑕疵说明）。
- SQL 预览用等宽字体块展示原始 SQL（不做语法高亮）。

## 7. 视觉与实现约束

- **技术栈**：Vue 3 `<script setup>` + Element Plus；复用 `AppShell` 深色主题变量（`--bg`/`--panel`/`--border`/`--faint`/`--mono` 等），不引入亮色/不同圆角风格。
- **组件**：`el-card` ×3（指标定义 / 生成的 SQL / 结果）、`el-form`、`el-select`、`el-checkbox-group`、`el-input`、`el-button`、`ResultTable`（复用，`max-height=420`）、`ErrorNotice`；无图表库依赖。
- **状态管理**：组件内 `ref` + `computed` 即可，无需新增 store；`api.js` 已有 `semantics()` / `semanticRender(payload)` / `semanticQuery(payload)`。
- **渲染安全**：SQL 仅以纯文本 `<pre>` 展示，不使用 `v-html`；页面不拼接 SQL。
- **可访问性**：表单项均有 `label`，按钮文案明确；错误区提供重试操作。
- **响应式**：表单纵向排列，窄屏自然换行；1280px 下表宽可容纳结果列（结果表列 `min-width`：数值列 112、其它列 152，超宽时表格内部横向滚动）。
- **性能**：目录与渲染无 I/O 不切线程；`query` / `query/batch` / `export` 阻塞 JDBC 在 blocking 调度器执行；结果行数/字符双重上限（默认 1000 行 / 16 MiB）。
- **导出实现**：`lake-service` 引入 Apache POI 6.0.1（`poi-ooxml`）在服务端写 `.xlsx`；不新增前端表格/导出库依赖。

## 8. 权限、审计与非功能要求

### 8.1 权限

- `/api/semantics`、`/api/semantics/{metric}`、`/api/semantics/render`、`/api/semantics/query`、`/api/semantics/query/batch`、`/api/semantics/export` 全部要求 `QUERY` 角色（`ApiAuthWebFilter.requiredRoles` 对 `/api/semantics*` 只读分支映射为 `QUERY`）；无角色 403 `AUTH_INSUFFICIENT_ROLE`，未认证 401 `AUTH_MISSING_CREDENTIALS`。
- 不提供写接口；`AUDITOR` 不能访问语义接口（实测 403），但可读审计列表（`/api/audit` 同时放行 `QUERY`/`AUDITOR`）与 SQL 原文保险箱（`/api/audit/sql/{eventId}` 仅 `AUDITOR`，且每次读取再记 `audit.text_access`）。
- 导出（`export`）复用 `QUERY` 角色并按 PRD Q7 加独立审批门控（**临时无审批能力已移除**）：须持 `/api/exports/approvals` 批准的 `X-Export-Approval` 一次性审批单，xlsx 带导出人/审批人/审批单号水印；`semantic.export` 审计带 `approval_id` / `approver` / `watermark`，另记 `export.approval.*` 事件（见 §13.3）。

### 8.2 审计口径（`semantic.query` / `semantic.export`）

- 事件来源：`POST /api/semantics/query` 与 `POST /api/semantics/query/batch` 写 `semantic.query`；`POST /api/semantics/export` 写独立的 `semantic.export`；目录、单指标、`render` 不写审计。
- 非高价值事件（不在 `AuditEventWriter` 高价值清单），走异步 `AuditEventWriter.append` 队列，不阻塞响应；队列满时沿用现有丢弃计数 + `audit.dropped` 告警。

| 结局 | 事件字段（除 `AuditService` 自动注入的 `event_id`/`roles`/`client_ip`/`client_ip_source`/`request_id`/`gateway`/`instance_id`） | 原文保险箱 | 配额 |
|---|---|---|---|
| 校验失败（`InvalidSemanticQueryException`） | `metric`（顶层字段 `null` → 空串 `""`，与 `request_fp` 归一规则一致）、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp` | 不调用 `save` | 不占 |
| 执行成功 | `metric`、`outcome=success`、`sql_fp`（渲染后 SQL 的 SHA-256 前 16 hex）、`rows`（字符串化行数） | `recordIfEnqueued` 返回非 null eventId 时调用 `AuditTextStore.save(eventId, actor, ip, sql)`（保险箱开启才落库；`redact=true` 时字符串字面量掩码） | 占 1 个名额 |
| 执行失败（429/503/400 SQL 失败等） | `metric`、`outcome=error`、`error_code`（`ErrorMapper.map(e).code()`，如 `QUOTA_EXCEEDED`/`QUERY_ENGINE_UNAVAILABLE`/`QUERY_SQL_FAILED`）、`request_fp`、`sql_fp` | 不调用 `save` | 已尝试占名额，失败后归还 |
| 批量查询（`semantic.query`） | 成功：`metrics`、`outcome=success`、`sql_fp`、`rows`；校验失败：`metrics`、`outcome=error`、`error_code`、`request_fp`；执行失败：`metrics`、`outcome=error`、`error_code`、`request_fp`、`sql_fp` | 同单指标（仅 eventId 非 null 时 save） | 同单指标（1 个名额） |
| 导出成功/失败（`semantic.export`） | 成功：`metric`、`outcome=success`、`sql_fp`、`rows`；校验失败：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`；执行失败：`metric`、`outcome=error`、`error_code`、`request_fp`、`sql_fp` | 成功且 eventId 非 null 时 `save`（若保险箱开启）；失败不存 | 同单指标 |

- `request_fp` 规范化规则（校验失败路径，`SemanticController.requestFingerprint`）：
  - 拼接串 = `metric + "\n" + dimensions + "\n" + filters + "\n" + limit + "\n" + engine`，`AuditService.fingerprint`（SHA-256 前 16 hex）。
  - `metric`/`engine`：`null` → `""`；**按原始入参归一，不套默认值**（`engine` 传 `spark` 或留空会得到不同指纹；`query` 实际用 Trino 执行但指纹仍按传入 `engine` 记录）。
  - `dimensions`：逐项 `null` → `""`，去重 + 字典序排序，`,` 连接；`null` 列表 → `""`。
  - `filters`：每项序列化为 `field=op:value`（三者 `null` → `""`；filter 项为 `null` → `""`），去重 + 字典序排序，`,` 连接；`null` 列表 → `""`。（注意：filter 项为 `null` 在指纹里归一为 `""` 只是指纹规则，校验仍拒绝并返回 400 `过滤条件不能为空`。）
  - `limit`：`null` → `""`，否则十进制字符串（不替换成默认 1000）。
  - 五个字段全 `null`（或请求对象本身为 `null`）时拼接串为 `"\n\n\n\n"`，指纹为 `AuditService.fingerprint("\n\n\n\n")`；这里说的是**请求对象为 `null` 或五个顶层字段全为 `null`**，不是「`limit` 为 `null`」这类单字段为空。
- 批量查询 `request_fp` 规则（`SemanticController.batchRequestFingerprint`）：拼接串 = `metrics + "\n" + dimensions + "\n" + filters + "\n" + limit`，其中 `metrics` 保序去重（顺序影响 SELECT 列顺序）、`dimensions` 去重排序、`filters` 同单指标规则、`limit` `null` → `""`；`null` → 空串；请求对象 `null` 或字段全空时为 `"\n\n\n"`。
- 导出校验失败的 `request_fp` 与单指标 `query` 校验失败完全相同（`requestFingerprint`，含 `engine` 段）。
- 指标：`LakeMetrics.queryExecuted` 同时为语义查询/批量/导出记录 `lake.query.executed{outcome}`、`lake.query.duration`、`lake.query.rows`（与 `/api/query` 共用指标）。
- 原文保险箱细则与开关见 §1.2 #12；读取接口与保留期由 `AuditTextStore` / 审计保留期作业管理。

### 8.3 查询配额与资源

- 配额实现在 `QueryQuotaService`（包内可见实现细节）：并发上限 `lake.query.max-concurrent-queries`（默认 4，分片计数行锁）、单账号 60 秒滑动窗口 `max-queries-per-minute`（默认 60，按秒桶累加）、等待并发名额 `acquire-timeout-ms`（默认 3000ms，超时 429）；租约 TTL = `max(1, timeout-seconds)×1000 + 5000` ms，实例崩溃由下次 acquire 回收过期租约；Postgres 下用 `LISTEN/NOTIFY` 唤醒等待者，H2 退化为轮询。
- 执行使用现有 `trinoJdbc` 池（`pool-size` 默认 8）；超时 `timeout-seconds` 默认 60；只读守卫 `SqlGuard.requireReadOnly`（单条 `select/with/show/describe/explain`，`allow-writes=false` 时拒绝写语句）。
- 结果截断：`max-rows`（默认 1000）与 `max-result-chars`（默认 16 MiB）任一触顶即 `truncated=true` 并提前停止读取；语义接口的执行 SQL 按有效上限+1 渲染，保证行数截断可被感知（`X-Truncated` 同步准确）。

### 8.4 新增指标/维度流程（P0；渠道维度已按此落地，其他维度/指标待 Q4 评审）

1. 在 `platform-common/.../common/semantic/SemanticCatalog.java` 的 `METRICS` 增加/修改 `MetricDefinition`（`name`/`label`/`description`/`source`/`measure`/`dimensions`）。
2. 同步 `SemanticCatalogTest`（来源表白名单、中文名、描述、维度）与 `SemanticSqlRendererTest`（口径表达式、过滤示例）；若口径与 `sql/adhoc/*.sql` 有重叠（如 `refund_rate` ↔ `01_daily_revenue.sql`），同步外部脚本注释与表达式。
3. 若新增维度，确认来源表存在该列并在 `GOLD_DIMENSIONS`（或对应指标维度列表）登记；报表页需要该维度选项时，同步 `docs/经营报表看板开发交接说明.md` 与前端下拉/列配置。
4. 若指标来源不再是 `gold_daily_revenue`（含明细敏感列），必须先接入 `MaskingCatalog` 的按角色目标视图解析（`SemanticCatalogTest` 当前锁死 5 个指标来源均为 `gold_daily_revenue`；改动来源需评审并更新该测试与安全文档）。
5. 跑共同门禁：`mvn -B -ntp validate`、`bin/test.sh -pl platform-common`、`bin/test.sh -pl lake-service`、前端改动跑 `npm --prefix lake-ui run lint && typecheck && test && build`。

## 9. 验收标准（开发自测 + 联调）

> 产品验收以 PRD `docs/应用场景产品需求文档.md` §3.2「验收标准」为单一事实源；本节是实现侧测试清单。
>
> **勾选说明（2026-12-22）**：`[x]` 表示已有自动化单测/真实服务联调/目视核对；`[ ]` 表示未做或留待后续排期。真实服务联调与 1280px 目视记录见 §13.2。

**接口与口径**（编号 `I*`）

- [x] **I1** `GET /api/semantics` 返回当前 5 个指标，字段含 `name`/`label`/`description`/`source`/`measure`/`dimensions`，维度白名单可直接渲染为复选项；`buyers` 中文名为「下单人次」且描述明确跨分组为人次、非去重人数。
- [x] **I2** `GET /api/semantics/{metric}` 返回单个指标定义；不存在的指标返回 400 `SEMANTIC_QUERY_INVALID`（`没有这个指标: <metric>`）。
- [x] **I3** 同一请求（同指标/维度/过滤/limit）分别 `render(engine=trino)` 与 `render(engine=spark)`：SQL 除标识符引号（`"` ↔ `` ` ``）外完全一致，口径语义等价。
- [x] **I4** `render` 的 `engine` 为空/空白/`trino`（任意大小写）→ Trino；`spark`（任意大小写）→ Spark；其它值 → 400 `SEMANTIC_QUERY_INVALID`（`不支持的引擎: <engine>（可选 trino / spark）`）。
- [x] **I5** 维度必须在指标白名单内：非法维度（如 `secret_col`、`user_id`）→ 400 `SEMANTIC_QUERY_INVALID`（`指标 <name> 不支持维度: <dim>`）；重复维度保序去重；空维度列表/`null` 合法（不分组）。
- [x] **I6** 过滤白名单：`field` 必须在指标维度白名单内（`gmv` 等指标名不行）；`op` 仅 `eq/neq/gt/gte/lt/lte`（大小写不敏感）；`value` 不能为 null/空串；`filters` 列表内出现 `null` 项（如 `[null]`）→ 400 `过滤条件不能为空`（不 NPE/500，`query` 仍写校验失败审计）；`dt` 值必须 `yyyy-MM-dd` 且通过 `LocalDate.parse` 日历校验后渲染为 `DATE '...'`（`2026-13-99`/`2026-02-30` 在渲染阶段即 400）；数值渲染为裸字面量；其它字符串单引号转义（`M'1` → `'M''1'`）；任一不合法 400 `SEMANTIC_QUERY_INVALID`。
- [x] **I7** `limit` 规则：有效上限只在控制器收口（未传/≤0 → `lake.query.max-rows`，否则 `min(limit, max-rows)`，默认 1000）；渲染器按传入值输出 `LIMIT`（不再自行夹到 1000）；执行路径 SQL 用 `LIMIT 有效上限+1`，读到第 limit+1 行即丢弃并置 `truncated=true`（行数不超上限），再叠加字符预算（默认 16 MiB）截断；预览与执行共用同一上限。单测：`QueryServiceTest.行数达到上限且存在多出的一行时标记截断`（1001 行：limit=1000 → 1000 行 + truncated=true；刚好 1000 行 → truncated=false；limit=5 → 5 行 + truncated=true；同步与流式均测）、`SemanticControllerTest` 的 limit 夹取/预览口径/导出 `X-Truncated=true` 用例。
- [x] **I8** `POST /api/semantics/query` 固定 Trino 方言执行（忽略请求 `engine`），返回结构与 `POST /api/query` 一致：`{columns, rows, rowCount, truncated, elapsedMs, stats}`，列值为字符串或 `null`。
- [x] **I9** 语义查询走查询配额（并发名额 + 60s 滑动窗口，等待超时 3000ms）与只读守卫：超限 429 `QUOTA_EXCEEDED`，正常/异常/取消均归还名额；不暴露免配额入口（控制器只调 `queryWithQuota`）。
- [x] **I10** 语义查询成功/校验失败/执行失败都尽力写 `semantic.query` 审计：成功含 `metric`（批量用 `metrics`）、`outcome=success`、`sql_fp`、`rows`；校验失败含 `metric`/`metrics`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp` 且无 `sql_fp`；执行失败含 `metric`/`metrics`、`outcome=error`、`error_code`（`ErrorMapper` 映射）、`request_fp`、`sql_fp`。事件为非高价值异步队列（队列满丢弃计数告警）；`export` 写 `semantic.export`（高价值同步写），字段同单指标 `query`。
- [x] **I11** 校验失败 `request_fp` 按 §8.2 固定拼接规则归一（维度/过滤去重排序、`null` → 空串、`limit` 不套默认值）；请求对象为 `null` 或五个顶层字段全为 `null` 时为 `"\n\n\n\n"` 的指纹；校验失败事件的 `metric` 字段 `null` 归一为空串；同请求多次访问指纹稳定。
- [x] **I12** SQL 原文保险箱：成功查询在 `lake.audit.sql-capture-enabled=true` 且配好 `LAKE_AUDIT_KEY` 时按 `eventId` 保存加密原文（`redacted=true` 掩码字符串字面量），`AUDITOR` 通过 `GET /api/audit/sql/{eventId}` 可读且每次读取再记 `audit.text_access`；保险箱关闭或记录过期返回 404 `AUDIT_SQL_TEXT_NOT_FOUND`，校验失败/执行失败不保存原文。
- [x] **I13** 鉴权：六个 `/api/semantics*` 接口（目录、单指标、render、query、query/batch、export）都需要 `QUERY` 角色；`auditor`（无 `QUERY`）→ 403 `AUTH_INSUFFICIENT_ROLE`，未认证 → 401 `AUTH_MISSING_CREDENTIALS`；`viewer`/`operator` → 200。
- [x] **I14** 指标字典单一事实源由测试锁死：`SemanticCatalogTest` 断言 5 个指标来源均为 `gold_daily_revenue`、名称集合、中文名与描述（含 `buyers` 文案与维度）。
- [x] **I15** `refund_rate` 口径与 `sql/adhoc/01_daily_revenue.sql` 一致（`SUM(refund_amount) / NULLIF(SUM(gmv), 0)`，0~1 比例，防除零），口径注释互相指向（人工核对，无跨文件自动测试）。
- [x] **I16** 指标来源均为聚合表 `gold_daily_revenue`（无明细敏感列）；任何明细来源扩展须经 `MaskingCatalog` 按角色解析并补测试（当前由 `SemanticCatalogTest` + 代码结构保证）。
- [x] **I17** 渠道维度（T7 P0）：`gold_daily_revenue` 粒度含 `channel`（由 silver 的 `user_id` 哈希派生：`APP`/`MINI_APP`/`WEB`）；5 个指标维度白名单含 `channel`；`render`/`query` 按 `channel` 分组与 `channel=APP` 过滤可用；存量 gold 表由 InitJob 跑 V14 补列（历史分区需重跑 transform 重算，见 §13.3）。单元测试：`SemanticCatalogTest`（维度锁定）、`SemanticSqlRendererTest.渠道维度可分组可过滤`、`TransformSqlTest`、`IcebergLocalRoundTripTest`（gold channel 非 NULL）。
- [x] **I18** 批量指标查询（T7 P1）：`POST /api/semantics/query/batch` 接受 1~5 个指标（不重复、同来源表），与单指标共用白名单与 limit，合成一条 Trino SQL 且只占 1 个配额；审计写 `semantic.query`（`metrics` 字段 + `outcome=success`/`sql_fp`/`rows`，校验失败与执行失败带 `outcome=error`/`error_code`/`request_fp`，执行失败另带 `sql_fp`）；单测：`SemanticSqlRendererTest` 2 例 + `SemanticControllerTest` 3 例（空指标列表留痕、非法入参留痕、成功链路单条 SQL 只占一次配额）。
- [x] **I19** Excel 导出（T7 P1）：`POST /api/semantics/export` 用 POI 6.0.1 生成 `.xlsx`（带水印时顶部可见水印横幅 + 表头 + 行；金额/小数列千分位格式、整数列不加千分位，均右对齐，`null` 留空），响应 xlsx MIME + attachment 文件名（UTC 时间戳）+ `X-Truncated` + `Cache-Control: no-store`；走同一配额/校验/原文保险箱，写 `semantic.export` 审计；**按 Q7 已落地二次审批与带水印一次性下载**（`EXPORT_APPROVER`，已在接口描述/README/本文档标注）；单测：`SemanticExportWriterTest` + `SemanticControllerTest` 4 例（校验失败审计、响应头/文件名、成功链路 xlsx 内容 + `X-Truncated=true` + 成功审计、执行失败审计）；真实服务导出下载待联调。

**页面级**（编号 `P*`）

- [x] **P1** 首次进入加载指标目录并默认选中第一个指标（`gmv`）；展示指标说明（`description · measure`）与维度复选项（来自 `dimensions`）。
- [x] **P2** 维度复选、过滤条件行（字段下拉同维度白名单、6 种操作符、值输入、删除、`+ 加条件`）可用；空白过滤值不发送。
- [x] **P3** 点击「执行指标查询」调用 `POST /api/semantics/query`（`limit=500`，不带 `engine`），结果表显示行数、耗时、列类型、行号、NULL 样式与复制按钮；运行中按钮 loading 禁止重复提交。
- [x] **P4** 点击「预览 SQL」按所选方言（Trino SQL / Spark SQL）调用 `POST /api/semantics/render`，在「生成的 SQL」卡片展示 SQL，不触发执行/配额/审计。
- [x] **P5** 错误态：`ErrorNotice` 展示统一错误体（code/message/hint/traceId）并可重试；503 `QUERY_ENGINE_UNAVAILABLE` 不重复弹 toast，其它错误额外 `ElMessage.error`；不出现 NaN/内部堆栈。
- [x] **P6** 切换指标时清空已选维度、过滤条件、SQL 与结果，避免旧指标选项/结果残留。
- [x] **P7** 1280px 宽度下页面无横向溢出、无文字截断或区块错乱（`documentElement.scrollWidth == clientWidth == 1280`）；结果表列宽足够、超宽时表格内部横向滚动。
- [x] **P8** 深色主题与现有控制台一致；不读写 URL 筛选参数、不自动轮询；`QUERY` 角色可正常访问。

## 10. 已确认决策与待排期项

| 项 | 结论 | 状态 |
|---|---|---|
| 指标口径单一事实源 | 只在 `SemanticCatalog` 维护；5 个指标 key/中文名/描述/来源/表达式/维度由 `SemanticCatalogTest` 锁死 | 已确认 |
| `buyers` 文案 | key 保持 `buyers` 不改名；中文名「下单人次」、描述明确跨分组不去重 | 已确认 |
| 执行引擎 | `/api/semantics/query` 固定 Trino；`engine=spark` 仅 `render` 产出 SQL 供跨引擎下推 | 已确认 |
| 白名单校验 | 维度/过滤字段/操作符/表名/值类型全部由 `SemanticSqlRenderer` 校验；Controller 把 `IllegalArgumentException` 翻成 400 `SEMANTIC_QUERY_INVALID` | 已确认 |
| `limit` 上限 | 只在控制器 `resolveLimit` 收口：未传/≤0 用 `max-rows`（默认 1000），超过按 `max-rows` 夹取；渲染器不再自夹；执行 SQL 多取 1 行探测 `truncated`，再按字符预算截断 | 已确认（2026-12-23 统一为上单单一口径） |
| 审计事件 | `query` / `query/batch` 写 `semantic.query`（非高价值、异步）；成功带 `outcome=success`；校验失败与执行失败均带 `outcome=error`/`error_code`/`request_fp`（执行失败另带 `sql_fp`）；`export` 写独立 `semantic.export`；目录与 render 不写 | 已确认 |
| 原文保险箱 | 默认关闭（`lake.audit.sql-capture-enabled=false`）；开启需 `LAKE_AUDIT_KEY`；`AUDITOR` 可读且读取再记 `audit.text_access`；`query` / `query/batch` / `export` 成功且 `recordIfEnqueued` 返回非 null eventId 时才调用 `save` | 已确认 |
| 角色 | `/api/semantics*`（六个接口）需 `QUERY`；`AUDITOR` 不开放语义接口；导出须持已批准审批单（**Q7 二次审批已落地**） | 已确认（2026-12-23 添加显式声明） |
| 渠道来源（T7 P0） | **按 `user_id` 哈希派生（demo 口径）**：`PMOD(HASH(user_id),3)` → `APP`/`MINI_APP`/`WEB`（同 V2b）；gold 粒度扩为 `(dt, merchant_id, category, channel)`，buyers 人次按更细粒度求和 | 已确认（2026-12-22） |
| 批量指标查询（P1） | 已实现：`POST /api/semantics/query/batch`，1~5 个不重复同源指标合成一条 SQL，占 1 个配额，审计 `semantic.query` + `metrics` | **已完成（T7）** |
| Excel 导出（P1） | 已实现：`POST /api/semantics/export`（POI 6.0.1 服务端生成 `.xlsx`）；**按 Q7 二次审批 + 带水印一次性下载（`EXPORT_APPROVER`）**；写 `semantic.export` 审计；仅单指标导出 | **接口已完成（T7）；审批/水印已落地（Q7），真实端点审批下载验收待补** |
| 指标/维度扩展（P0） | 渠道维度已落地（流程见 §8.4）；其他指标/维度待口径评审 Q4 后按流程新增 | 已实现渠道维度（其余待排期） |
| 敏感明细来源 | 若指标来源改为明细表，必须经 `MaskingCatalog` + 角色解析并补测试 | 约束已定（未触发） |

## 11. 参考文件

- PRD：`docs/应用场景产品需求文档.md` §3.2
- 指标目录（单一事实源）：`platform-common/src/main/java/com/demo/lake/common/semantic/SemanticCatalog.java`、`MetricDefinition.java`、`SemanticFilter.java`
- SQL 渲染器：`platform-common/src/main/java/com/demo/lake/common/semantic/SemanticSqlRenderer.java`（含 `renderBatch`）
- 三层表定义：`platform-common/src/main/resources/sql/ddl/30_gold_daily_revenue.sql`、`20_silver_orders.sql`
- 渠道迁移与转换：`platform-common/src/main/resources/sql/migrate/V14__gold_add_channel.sql`、`sql/transform/silver_to_gold.sql`、`platform-common/src/main/java/com/demo/lake/common/catalog/{Migrations,TransformSql}.java`、`spark-batch/.../job/InitJob.java`（`prepareGold`）
- Excel 导出：`lake-service/src/main/java/com/demo/lake/server/query/service/SemanticExportWriter.java`、`lake-service/pom.xml`（`org.apache.poi:poi-ooxml:6.0.1`）
- 口径对齐脚本：`sql/adhoc/01_daily_revenue.sql`
- 语义接口：`lake-service/src/main/java/com/demo/lake/server/controller/SemanticController.java`
- 查询执行与配额：`lake-service/src/main/java/com/demo/lake/server/query/service/{QueryService,QueryQuotaService,SqlGuard,InvalidSemanticQueryException}.java`、`query/model/QueryResult.java`
- 鉴权与角色：`lake-service/src/main/java/com/demo/lake/server/security/ApiAuthWebFilter.java`、`lake-service/src/main/resources/application.yml`
- 审计与原文保险箱：`lake-service/src/main/java/com/demo/lake/server/observability/service/{AuditService,LakeMetrics}.java`、`observability/store/{AuditEventWriter,AuditTextStore}.java`、`observability/model/AuditContext.java`
- 错误码：`lake-service/src/main/java/com/demo/lake/server/exception/{ErrorCode,ApiExceptionHandler,ErrorMapper}.java`、`docs/ERROR_CODES.md`（由 `ErrorCodeDocsTest` 生成，不要手改）
- 脱敏目录：`platform-common/src/main/java/com/demo/lake/common/governance/MaskingCatalog.java`、`docs/SECURITY.md`
- 前端页面与路由：`lake-ui/src/views/SemanticView.vue`、`lake-ui/src/router.js`、`lake-ui/src/components/AppShell.vue`、`lake-ui/src/api.js`、`lake-ui/src/components/{ResultTable,ErrorNotice}.vue`
- 测试：`platform-common/src/test/java/com/demo/lake/common/semantic/{SemanticCatalogTest,SemanticSqlRendererTest}.java`、`lake-service/src/test/java/com/demo/lake/server/controller/SemanticControllerTest.java`、`query/service/{QueryQuotaServiceTest,QueryServiceTest,SqlGuardTest,SemanticExportWriterTest}.java`、`security/ApiAuthWebFilterTest.java`、`observability/**`、`spark-batch/.../IcebergLocalRoundTripTest.java`
- 验收留档截图：`.freepi/screenshots/semantics-1280.png`（真实服务 1280×900）
- 相关交接说明：`docs/经营报表看板开发交接说明.md`（§3.1，T1/T3 与本文件衔接）
- 规范：`AGENTS.md`、`docs/CODING_STANDARDS.md`、`docs/NAMING.md`、`docs/TIME_SEMANTICS.md`、`docs/REACTIVE.md`

## 12. 开发任务拆分（供排期）

| 任务 | 范围 | 涉及文件/测试 | 门禁 | 状态 |
|---|---|---|---|---|
| T1 语义查询校验失败审计补齐（P0，已并入报表迭代） | `SemanticController.query()` 中 `sql(request, TRINO)` 同步抛 `InvalidSemanticQueryException` 时也要留痕：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`；不占配额、不发 Trino、不存原文；`request_fp = fingerprint(metric + "\n" + sorted(distinct dimensions, ",") + "\n" + sorted(distinct filters "field=op:value", ",") + "\n" + limit + "\n" + engine)`（`null` → `""`）；评审补丁：`filters` 含 `null` 项在 `sql()` 内判空抛 `InvalidSemanticQueryException`（`过滤条件不能为空`，避免 NPE/500 且保证留痕）、校验失败事件 `metric` 为 `null` 时归一为空串 | `SemanticController`、`SemanticControllerTest`（新增 5 例：失败留痕、指纹规范化、空字段归一、过滤条件含 `null`、校验失败 `metric` 空值归一） | `bin/test.sh -pl lake-service -Dtest=SemanticControllerTest` | **已完成** |
| T2 指标文案与来源锁死（P0，已并入报表迭代） | `buyers` 中文名改「下单人次」、描述改「按 (dt, merchant_id, category, channel) 分组的下单用户数之和（跨分组为下单人次，非去重人数）」（T7 渠道维度后含 `channel`）；新增 `SemanticCatalogTest` 锁死 5 个指标来源均为 `gold_daily_revenue`、中文名与描述 | `SemanticCatalog`、`SemanticCatalogTest` | `bin/test.sh -pl platform-common -Dtest=SemanticCatalogTest` | **已完成** |
| T3 指标目录与双方言渲染（既有基线） | `GET /api/semantics`、`GET /api/semantics/{metric}`、`POST /api/semantics/render`；白名单校验、Trino/Spark 引号差异、`limit` 夹取 | `SemanticController`、`SemanticSqlRenderer`、`SemanticSqlRendererTest`、`SemanticControllerTest` | 共同门禁 | **已完成（既有）** |
| T4 受控查询与配额/审计/保险箱（既有基线） | `POST /api/semantics/query` 固定 Trino，走 `queryWithQuota` + `SqlGuard` + 截断 + `semantic.query` 审计 + 原文保险箱 | `SemanticController`、`QueryService`、`QueryQuotaService`、`AuditService`、`AuditTextStore`、`QueryQuotaServiceTest`、`QueryServiceTest` | 共同门禁 + `bin/smoke.sh` | **已完成（既有）** |
| T5 控制台「指标」页（既有基线） | `#/semantics`：指标下拉/描述、维度复选、过滤行、执行查询、方言下拉 + 预览 SQL、结果表与错误态 | `lake-ui/src/views/SemanticView.vue`、`router.js`、`AppShell.vue`、`api.js` | `npm --prefix lake-ui run lint && typecheck && test && build` + 1280px 目视 | **已完成（既有）** |
| T6 交接说明核对与实测（本次） | 核对代码/接口/页面与 PRD §3.2，补真实服务联调、原文保险箱开关实测、1280px 目视与门禁记录（§13） | 本文件 | 评审 | **已完成（本文档）** |
| T7a 渠道维度扩展（P0） | 渠道来源按 `user_id` 哈希派生（demo 口径）；`gold_daily_revenue` 加 `channel` 并扩粒度；5 个指标维度加 `channel`；V14 迁移 + InitJob `prepareGold`；gold 粒度变化同步文档与测试 | `30_gold_daily_revenue.sql`、`silver_to_gold.sql`、`TransformSql`、`Migrations`、`V14__gold_add_channel.sql`、`InitJob`、`SemanticCatalog`、`SemanticCatalogTest`、`SemanticSqlRendererTest`、`TransformSqlTest`、`IcebergLocalRoundTripTest` | `bin/test.sh -pl platform-common` + `bin/test.sh -pl spark-batch` | **已完成（2026-12-22）** |
| T7b 批量指标查询（P1） | `SemanticSqlRenderer.renderBatch`；`POST /api/semantics/query/batch`（`metrics` 1~5 不重复同源；占 1 个配额；审计 `semantic.query` + `metrics` + `request_fp`） | `SemanticSqlRenderer`、`SemanticController`、`SemanticSqlRendererTest`、`SemanticControllerTest` | `bin/test.sh -pl platform-common` + `bin/test.sh -pl lake-service` | **已完成（2026-12-22）** |
| T7c Excel 导出（P1） | 引入 POI 6.0.1；`SemanticExportWriter`；`POST /api/semantics/export`（单指标，写 `semantic.export` 审计；按 Q7 二次审批 + 水印，一次性消费） | `lake-service/pom.xml`、`SemanticExportWriter`、`SemanticController`、`SemanticExportWriterTest`、`SemanticControllerTest` | `bin/test.sh -pl lake-service` + `mvn -B -ntp validate` | **接口已完成（2026-12-22）；真实端点/下载验收待补** |
| T8 评审修复（P0/P1/P2，2026-12-23） | ① **P0 截断失真**：渲染器移除 `min(limit,1000)` 自夹，`resolveLimit` 作为唯一上限收口，执行路径 SQL 用 `limit+1` 探测截断（`query`/`query/batch`/`export`），`QueryService.read` 丢弃第 limit+1 行并置 `truncated=true`；② **P0** `buyer_cnt` DDL 注释与新口径对齐；③ **P1** 审计字段对称：成功 `outcome=success`，执行失败带 `error_code`/`request_fp`/`sql_fp`，仅 eventId 非 null 时写原文保险箱；④ **P1** 导出临时无审批能力显式标注（OpenAPI/README/本文档）；⑤ **P2** `dt` 用 `LocalDate.parse` 校验日历合法性；⑥ 补控制器成功链路/失败审计/配额/原文/导出 xlsx 单测与 `ApiAuthWebFilterTest` 的 `/api/semantics*` 独立断言 | `SemanticSqlRenderer`、`SemanticController`、`QueryService`、`30_gold_daily_revenue.sql`、`SemanticSqlRendererTest`、`SemanticControllerTest`、`QueryServiceTest`、`ApiAuthWebFilterTest`、README、本文档 | `mvn -B -ntp validate`、`bin/test.sh -pl platform-common`、`bin/test.sh -pl lake-service`、`bin/test.sh -pl spark-batch`、`npm --prefix lake-ui run lint && typecheck && test && build` | **已完成（2026-12-23，单测/构建级）** |

> 合并前总门禁（每个 PR 都跑）：`mvn -B -ntp validate`、`bin/test.sh -pl lake-service`、`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest`；前端任务另跑 `npm --prefix lake-ui run lint && typecheck && test && build`。

## 13. 交付记录（changelog）

### 13.1 交付结果（2026-12-22 核对）

| 项 | 交付结果 | 对应条目 |
|---|---|---|
| 语义查询校验失败审计（报表迭代 T1） | `SemanticController.query()` 同步校验失败也写 `semantic.query`：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`；不存原文、不占配额、不发 Trino。`SemanticControllerTest` 当次为 **8 个 `@Test`**（既有 3 个：非法维度映射、双方言、目录非空；当次新增 5 个：失败留痕、指纹规范化、空字段归一、过滤条件含 `null` → 400 + 审计、校验失败 `metric` 空值归一）；**当前（2026-12-23）已增至 22 个 `@Test`**。 | I10, I11 |
| 评审补丁（2026-12-22） | ① `filters` 含 `null` 元素 → 400 `过滤条件不能为空` + 校验失败审计（不再 NPE/500）；② 校验失败审计 `metric` 的 `null` 归一为空串，与 `request_fp` 一致；③ 前端 SQL 卡片标题改用预览时的方言快照（切换下拉不再与卡片内 SQL 不一致）；④ 目录加载失败时 `ErrorNotice` 重试重新拉取目录；新增 `SemanticView.test.js`（2 例）。 | I6, I10, I11, P5, P8 |
| 指标文案与来源锁死（报表迭代 T3） | `buyers` 中文名/描述统一「下单人次」口径；新增 `SemanticCatalogTest` 锁死 5 指标来源/中文名/描述/维度。 | I1, I14, I15 |
| 目录/渲染/查询/页面（既有基线） | 4 个 `/api/semantics*` 接口 + `#/semantics` 页面 + 配额/只读守卫/截断/审计/原文保险箱链路均已在库；本次核对无功能缺口需补代码（除经营报表迭代已完成的 T1/T3）。 | I2–I9, I12, I13, I16, P1–P8 |
| T7 交付（2026-12-22） | ① **渠道维度（P0）**：gold 加 `channel` 并扩粒度为 `(dt, merchant_id, category, channel)`，由 silver `user_id` 哈希派生（demo 口径：APP/MINI_APP/WEB），V14 迁移（只追加到末尾，避免 Hive Metastore 拒绝中段插列；新建 DDL 同序）+ InitJob `prepareGold`，`SemanticCatalog` 5 指标维度加 `channel`；② **批量指标查询（P1）**：`POST /api/semantics/query/batch`（1~5 个不重复同源指标，合成一条 SQL，占 1 个配额，`semantic.query` + `metrics` 审计）；③ **Excel 导出（P1）**：POI 6.0.1 + `SemanticExportWriter` + `POST /api/semantics/export`（单指标带水印 xlsx，高价值 `semantic.export` 审计，`X-Truncated` + `Cache-Control: no-store` 响应头，按 Q7 走二次审批）。 | I17, I18, I19 |
| T7 评审补丁（2026-12-22） | ① **P0 阻塞修复**：`silver_to_gold.sql` 子查询由 `SELECT *` 改为显式列清单（silver 跑过 evolve 带 `channel` 时不再 `AMBIGUOUS_REFERENCE`）；`IcebergLocalRoundTripTest` evolve 用例补 `rebuildGold` 回归断言，`IcebergBackfillIsolationTest` 期望值同步四维含 `channel`；② `TransformJob` 入口检查 gold 有 `channel`，缺列时提示先 `--job init`（V14），并更新 `GOLD_TOP_SQL`/日志为四维；③ `semantic.export` 加入高价值事件（同步写），`query`/`query/batch`/`export` 成功路径统一用 `recordIfEnqueued` 避免孤儿原文；④ 导出响应补 `X-Truncated` 与 `Cache-Control: no-store`；⑤ P2 文档与文案：`quality/04`、`05` 的 detail 补 `channel`（golden 同步更新）、PRD/报表交接/ReportView 脚注/README/交接说明示例与三维旧记录标注。 | I17, I18, I19, I6, I10 |
| **T8 评审修复（2026-12-23）** | ① **P0 截断失真**：`SemanticSqlRenderer` 移除 `min(limit,1000)` 自夹；`SemanticController.resolveLimit` 作为唯一上限收口（`min(requested or max-rows, max-rows)`）；执行路径 SQL 用 `limit+1` 探测截断（`query`/`query/batch`/`export`）；`QueryService.read` 丢弃第 limit+1 行并置 `truncated=true`；② **P0** `30_gold_daily_revenue.sql` 的 `buyer_cnt` 注释改为「按 (dt, merchant_id, category, channel) 粒度统计的下单用户数；跨分组求和为下单人次，不是去重人数」；③ **P1** 审计字段对称：成功事件带 `outcome=success`，执行失败带 `error_code`/`request_fp`/`sql_fp`，三条成功路径仅 `recordIfEnqueued` 返回非 null 时写原文保险箱；④ **P1** 导出「临时无审批能力」在 OpenAPI 描述/README/本文档显式标注；⑤ **P2** `dt` 过滤值用 `LocalDate.parse` 校验日历合法性，非法日历 400 `SEMANTIC_QUERY_INVALID`；⑥ 新增控制器成功链路/执行失败/批量配额/原文保险箱/导出 xlsx 单测与 `ApiAuthWebFilterTest` 的 `/api/semantics*` 独立断言。 | I6, I7, I10, I13, I18, I19 |

### 13.2 核对与实测记录

#### 当前基线（2026-12-23 复核，T8 评审修复后）

- **门禁与单测（本次实跑）**：`mvn -B -ntp validate` 通过；`bin/test.sh -pl platform-common` → **112/112**（含 `SemanticCatalogTest` 3、`SemanticSqlRendererTest` 9）；`bin/test.sh -pl lake-service` → **514/514**（含 `SemanticControllerTest` 22、`QueryServiceTest` 7、`SemanticExportWriterTest` 1、`ApiAuthWebFilterTest` 与 ArchUnit）；`bin/test.sh -pl spark-batch` → **137/137**（含 `IcebergLocalRoundTripTest` 14）；`npm --prefix lake-ui run lint && typecheck && test` → 38/38，`build` 通过。
- **已完成验证级别**：截断语义（`QueryServiceTest.行数达到上限且存在多出的一行时标记截断`）、审计字段对称与原文保险箱条件写入、导出 xlsx 内容与 `X-Truncated`、`dt` 日历校验、`/api/semantics*` → `QUERY` 路径映射，均有单测/切片测试覆盖。
- **待补验证（未做）**：T7 渠道维度与批量/导出均**未**在真实 Trino / 真实服务端点重跑（导出 `.xlsx` 下载未验收）；当前真实服务联调记录仍为 2026-12-22、T7 之前（目录维度三维、无 `channel`/无批量/无导出），不能当作 T7 或 T8 的验收证据。建议验收前按 §13.3「待补验证」清单补一轮真实服务冒烟。

#### 历史实测记录（逐条标注日期，仅作追溯，不代表当前基线）

> 下面「自动化门禁 / 评审补丁复跑 / T7 复跑 / 真实服务联调」均为 **2026-12-22 的记录**；当时目录维度为三维或刚扩四维，测试数字与审计字段形状均为当时状态（成功事件无 `outcome`、失败事件无 `error_code`/`request_fp`/`sql_fp`）。当前基线以本节上面「当前基线」为准。

- **自动化门禁（2026-12-22，T7 之前）**：`mvn -B -ntp validate` 通过；`bin/test.sh -pl lake-service` 全量 **496/496** 通过；`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest` 5/5 通过；`npm --prefix lake-ui run lint && typecheck && test`（36/36）与 `build` 通过。
- **评审补丁复跑（2026-12-22，T7 之前）**：`bin/test.sh -pl lake-service -Dtest=SemanticControllerTest` → 8/8；`bin/test.sh -pl lake-service` 全量 → **496/496**；`npm --prefix lake-ui run test` → 38/38（含新增 `SemanticView.test.js` 2 例：目录加载失败重试重新拉目录、`limit=500` 无 `engine` 查询 + 预览方言快照标题）。
- **T7 复跑（2026-12-22）**：`mvn -B -ntp validate` 通过；`bin/test.sh -pl platform-common` → **110/110**（含 `SemanticCatalogTest` 3、`SemanticSqlRendererTest` 7、`TransformSqlTest` 6）；`bin/test.sh -pl spark-batch` → **137/137**；`bin/test.sh -pl lake-service` → **502/502**（含 `SemanticControllerTest` 13、`SemanticExportWriterTest` 1）；`npm --prefix lake-ui run lint && typecheck && test` → 38/38。注：渠道维度与批量/导出未重跑真实 Trino/服务联调与导出下载验收（仅单测 + 真实 Spark/Iceberg 集成测试）。
- **真实服务联调（2026-12-22，T7 之前三维口径；不能作为 T7 证据）**（`bin/lake-service.sh start`，`/actuator/health` UP，Trino 在 `http://localhost:8080`，`iceberg.lake.gold_daily_revenue` 最大 `dt=2026-12-22`）：
  - `GET /api/semantics`（`viewer`）→ 200，5 个指标；`buyers` 为「下单人次」+ 跨分组人次描述，5 个指标 `source=gold_daily_revenue`、`measure` 与 `dimensions=[dt,merchant_id,category]`（当时三维，T7 后为四维含 `channel`）。
  - `GET /api/semantics/gmv` → 200；`GET /api/semantics/nope` → 400 `SEMANTIC_QUERY_INVALID`（`没有这个指标: nope`）。
  - `POST /api/semantics/render`：`gmv` + `dimensions=[dt,merchant_id]` + `dt>=2026-12-01` + `merchant_id=M001` + `limit=5` → 200，SQL 与 §4.4 示例一致；`refund_rate` + `engine=spark` + `limit=0` → Spark 反引号 SQL 且 `LIMIT 1000`；`engine=hive` → 400 `不支持的引擎: hive（可选 trino / spark）`；维度 `user_id` → 400 `指标 gmv 不支持维度: user_id`；过滤字段 `gmv` → 400 `过滤字段不在指标维度白名单里: gmv`；`op=like` → 400 `不支持的过滤操作: like`。
  - `POST /api/semantics/query`：`gmv` + `dt>=2026-12-16` + `limit=5` → 200，`columns=[dt(date), gmv(decimal(38,2))]`、`rows` 5 行（倒序 `2026-12-22` 起）、`rowCount=5`、`truncated=false`、`elapsedMs=67`、`stats=null`；非法维度 `secret_col` → 400 `SEMANTIC_QUERY_INVALID`；`limit=5000` → 200，`rowCount=1000`、`truncated=false`、4 列（`dt/merchant_id/category/gmv`）（历史记录：当时渲染器自夹 1000，故 `truncated=false` 失真；T8 已改为 `limit+1` 探测，当前应为 `truncated=true`）。
  - 鉴权：未认证 `POST /api/semantics/render` → 401；`auditor` 调 `GET /api/semantics` → 403 `AUTH_INSUFFICIENT_ROLE`；`operator` → 200。
  - 审计：`GET /api/audit`（`auditor`）可见 `semantic.query`：成功事件含 `metric=gmv`、`rows=5`/`1000`、`sql_fp`（历史记录：当时无 `outcome` 字段；T8 后成功带 `outcome=success`）；校验失败事件含 `metric=gmv`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`，无 `sql_fp`（T8 后执行失败也会带 `error_code`/`request_fp`/`sql_fp`）。
  - 原文保险箱：默认配置（未开）`GET /api/audit/sql/<成功事件 eventId>` → 404 `AUDIT_SQL_TEXT_NOT_FOUND`（预期）；以临时环境变量 `LAKE_AUDIT_SQLCAPTUREENABLED=true` + 临时 `LAKE_AUDIT_KEY`（base64 32 字节，未落入仓库）重启后，`viewer` 执行 `gmv` 聚合（`limit=2`）→ 成功事件 `sql_fp` 与新 `eventId`；`auditor` 读 `GET /api/audit/sql/<eventId>` → 200，返回 `{event_id, key_id:"v1", redacted:true, actor:"viewer", sql:"SELECT \"dt\", SUM(gmv) AS \"gmv\" FROM iceberg.lake.gold_daily_revenue WHERE \"dt\" >= DATE '2026-12-20' GROUP BY \"dt\" ORDER BY \"dt\" DESC LIMIT 2", ...}`（`dt` 日期字面量保留、字符串字面量按 `redact=true` 掩码）。验证后已停止服务并清理临时环境变量。
- **1280×900 目视（真实服务 + 无头 Chrome/CDP）**：登录 `operator` 打开 `#/semantics`，点击「执行指标查询」与「预览 SQL」后核对：`documentElement.scrollWidth == clientWidth == 1280`，无页面横向溢出；指标定义表单（指标下拉/描述 `有效订单的 GMV 之和 · SUM(gmv)`/维度复选/`+ 加条件`/执行按钮/方言下拉/预览按钮）、生成的 SQL 卡片（`SELECT SUM(gmv) AS "gmv" FROM iceberg.lake.gold_daily_revenue LIMIT 500`）、结果卡片（`1 行 · 48 ms`，`gmv decimal(38,2)`，值 `39664788.58`）均正常渲染。留档：`.freepi/screenshots/semantics-1280.png`。

### 13.3 已知残余与边界

> 本节整合为单一清单：**已修复（不要当残余）/ 仍需处理 / 待补验证**。

**已修复（不要当残余）**

- **截断语义失真（T8，2026-12-23）**：`SemanticSqlRenderer` 移除 `min(limit,1000)` 自夹，`SemanticController.resolveLimit` 成为唯一上限收口；执行路径（`query`/`query/batch`/`export`）SQL 用 `limit+1` 探测截断，`QueryService.read` 丢弃第 limit+1 行并置 `truncated=true`；`X-Truncated` 同步准确。
- **审计字段不对称（T8）**：成功事件带 `outcome=success`；执行失败事件带 `error_code`（`ErrorMapper` 映射）、`request_fp`、`sql_fp`；三条成功路径仅 `recordIfEnqueued` 返回非 null eventId 时写原文保险箱（不再留孤儿）。
- **`dt` 日历合法性（T8）**：渲染阶段 `LocalDate.parse` 校验，`2026-13-99`/`2026-02-30` 等返回 400 `SEMANTIC_QUERY_INVALID` 并写校验失败审计，不再发到 Trino。
- **`buyer_cnt` 口径注释（T8）**：`30_gold_daily_revenue.sql` 注释改为「按 (dt, merchant_id, category, channel) 粒度统计的下单用户数；跨分组求和为下单人次，不是去重人数」，与 `SemanticCatalog` 一致。
- **导出合规边界声明（T8，Q7 已于 2026-12-28 落地）**：OpenAPI `@Operation` 描述、README 与本说明均标注二次审批与水印要求。
- **Q7 导出审批与水印（2026-12-28）**：新增 `/api/exports/approvals`（申请 / 列表 / `EXPORT_APPROVER` 决策）与 `lake_batch.export_approvals` 表；审批单绑定申请人、导出类型与请求指纹（`SemanticController.requestFingerprint` 单一事实源），禁止自审、批准后 1800s 有效、导出成功后原子一次性消费。两个导出接口在查询前校验 `X-Export-Approval`，失败 403 `EXPORT_APPROVAL_REQUIRED` / `EXPORT_APPROVAL_INVALID`，不占查询配额；`ResultExportWriter.Watermark` 把导出人/审批人/审批单号/UTC 时间/请求指纹写入五层：工作表背景斜向平铺水印（普通视图整表可见）、顶部高对比水印横幅（黄底深红加粗）、页眉页脚、文档核心属性与隐藏 `__watermark` 表（带水印时列名行/数据行下移一行），数据列名与行值不变；数值列只对金额/小数列加千分位，整数计数列仅右对齐；`query.export` / `semantic.export` 审计增加 `approval_id` / `approver` / `watermark`，另有 `export.approval.requested` / `decided` / `consumed` / `denied`。配置 `lake.export.*` 默认全开，仅本地兼容可临时关闭 `approval-required`。单测：`ExportApprovalServiceTest`、`ExportApprovalControllerTest`、`ResultExportWriterWatermarkTest`、`QueryControllerExportTest` / `SemanticControllerTest` 门控用例。
- **（T7 评审补丁既有）**：`filters` 含 `null` → 400 + 留痕；校验失败审计 `metric=null` 归一空串；方言快照标题；目录重试；导出 `X-Truncated`/`Cache-Control: no-store`；`silver_to_gold.sql` 显式列清单；`TransformJob` 缺 `channel` 提示先 init。

**仍需处理 / 未闭环**

- **Q7 剩余边界**：真实服务审批→下载联调、查询原文调阅的对外合规审批流程与法务签字仍待确认（导出审批与水印已落地）。
- **前端未接语义批量与语义导出入口**：`#/semantics` 页面只调用单指标 `render`/`query`；即席查询导出已接审批流程（`#/export-approvals`），语义批量与语义导出仍仅接口能力（PRD 功能 5/6 只要求接口，若验收要求页面入口需另排期）。
- **导出仅单指标、无批量导出、无异步大导出**；与 `/query` 共用 `lake.query.max-rows` 行数上限。
- **存量 gold 表列注释与历史分区**：T8 改了 `30_gold_daily_revenue.sql` 注释，只影响新建表；存量 Iceberg 表列注释不会自动更新（如需同步可执行 `ALTER TABLE ... ALTER COLUMN buyer_cnt COMMENT '...'` 或重建环境），不影响语义层口径。`channel` 列与历史分区：老表经 InitJob V14 `ADD COLUMNS` 后历史分区 `channel=NULL`，需重跑 transform（覆盖日期窗口，如 `bin/dev-batch.sh --job transform --days <覆盖天数>` 或逐日回填）重算，否则旧分区按 channel 分组/过滤看不到数据。
- **渠道维度为 demo 口径**：`channel` 由 `user_id` 哈希派生（APP/MINI_APP/WEB），不是真实上游渠道数据；gold 粒度由 `(dt, merchant_id, category)` 扩为四维后：`buyers`（下单人次）会因同一用户跨渠道分别计入而变大，`06_gold_row_count`（相邻日行数比 >2 倍告警）在粒度切换当天可能命中 WARN（新环境两侧都是新粒度不会触发）。
- **T7 升级顺序**：存量 gold 表必须先 `--job init`（V14 `ADD COLUMNS` 追加 `channel` 到末尾）再 `--job transform`；`TransformJob` 入口会检查 gold 是否有 `channel`，缺列时抛 `IllegalStateException` 并提示先 init（不再直接抛 `MISSING_COLUMN`）。V14 不能写 `AFTER category`：Hive Metastore 的 `alter_table` 按位置校验已有列类型，中段插列会把 `buyer_cnt`/`net_revenue` 等列位置后移并被拒绝（`columns have types incompatible ... positions`）；新建 DDL 也把 `channel` 放在末尾保持一致（由 `SqlResourcesTest` 与 `IcebergLocalRoundTripTest.渠道列迁移追加在末尾以兼容HiveMetastore` 守卫）。
- **ResultTable 序号列（已修复）**：`ResultTable` 序号列宽度已由 `52` 调整为 `62`，表头不再出现 10px 内部滚动；结果卡片头与 `ResultTable` 头部仍都显示「行数 · 耗时」（元信息重复，属既有展示，不影响功能）。
- **页面行为细节**：页面请求固定 `limit=500`、不带 `engine`（`engine` 仅预览发送）；`ErrorNotice` 重试按最近失败操作分派（目录 / 查询 / 预览），预览失败重试会重新调用 `semanticRender` 而不是 `semanticQuery`；无 URL 持久化与自动轮询。

**待补验证**

- **真实 Trino / 真实服务联调（验收前必补）**：T7 渠道维度（`channel` 分组/过滤）、`/api/semantics/query/batch`、`/api/semantics/export` 端点与 `.xlsx` 下载验收均未在真实服务重跑；建议补一条冒烟：`render`/`query`/`query/batch`/`export` + `channel` 过滤 + `limit` 触顶时 `truncated=true`（导出 `X-Truncated=true`）+ 真实审计字段核对。
- **页面自动化**：`SemanticView.test.js` 3 例（目录加载失败重试、查询 payload + 预览方言快照、预览失败重试重新预览），错误码分支、切换指标清空等仍以目视核对为主。
- **跨文件口径守卫**：`refund_rate` 与 `sql/adhoc/01_daily_revenue.sql` 的一致性靠注释与人工核对，无跨文件自动测试。
- **控制器切片测试的边界**：成功/失败链路目前由测试替身（`StubQueryService`/`RecordingTextStore`）覆盖，不替代真实 Trino 集成；真实端点与审计字段形状仍需上一条的真实服务冒烟确认。
