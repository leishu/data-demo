# 统一指标服务与数据 API 开发交接说明

> 交接范围：PRD **§3.2 统一指标服务与数据 API**（指标目录、方言渲染、受控查询、控制台「指标」页）  
> 需求基线：`docs/应用场景产品需求文档.md` §3.2 统一指标服务与数据 API  
> 状态：**开发自测与联调完成（已实现部分），尚未进入产品验收（2026-12-22 核对）** · 接口与页面均已在 `lake-service` / `lake-ui` 落地并接入真实 Trino；PRD §3.2 的 **P0 指标/维度扩展**与本迭代**不含的批量指标查询、Excel 导出（P1）仍未开发（见 §10 / §12 T7）  
> 验收口径：本文档记录的是**已实现部分的开发自测/联调完成**，不等于「§3.2 已交付」或验收通过；PRD §3.2 的 `[ ]` 保持未勾选——需待剩余范围（P0 指标/维度扩展、P1 批量/导出）按 §12 T7 排期开发并交付后，再由产品按验收标准统一验收勾选。

## 1. 交接结论

- **已交付能力**：`GET /api/semantics`（指标目录）、`GET /api/semantics/{metric}`（单指标定义）、`POST /api/semantics/render`（Trino/Spark 双方言 SQL 预览，不执行）、`POST /api/semantics/query`（固定 Trino 方言执行，走配额、只读守卫、结果截断与审计），以及控制台 `#/semantics`「指标语义」页。
- **本迭代补齐**（承接经营报表看板 T1/T3，属于 §3.2）：
  - 语义查询**校验失败也写审计**：`semantic.query`（`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`、不存原文）；此前只有执行路径写审计。
  - 指标文案收敛：`buyers` 的 key 保持兼容不改名，中文名统一为「下单人次」、描述明确「按 (dt, merchant_id, category) 分组的下单用户数之和（跨分组为下单人次，非去重人数）」；新增 `SemanticCatalogTest` 锁死 5 个指标的来源表/中文名/描述。
- **不在本迭代范围**：
  - **指标/维度扩展（PRD 标 P0，但需先评审口径）**：机制已就绪（单一事实源 `SemanticCatalog` + 守卫测试，流程见 §8.4），本迭代未新增任何指标或维度。
  - **批量指标查询（P1）**、**Excel 导出（P1）**：未实现，按 §10 待排期。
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
    C -.->|"③'' 成功：record semantic.query（metric / sql_fp / rows）<br/>+ metrics.queryExecuted(true, elapsed, rows)"| A[AuditService 异步队列]
    C -.->|"③''' 成功：AuditTextStore.save(eventId, actor, ip, sql)<br/>（仅开启原文保险箱且 redact 按配置）"| TX[(query_text 加密保险箱)]
    C -.->|"③'''' 执行失败（配额 429 / Trino 503 / SQL 失败）：<br/>record semantic.query（metric / outcome=error）<br/>+ metrics.queryExecuted(false, 0, 0)"| A
```

> 读图要点：
> - **目录与渲染不占配额、不写审计、不触达 Trino**：`GET /api/semantics` 直接返回 `SemanticCatalog.METRICS`（不可变列表），`POST /api/semantics/render` 是纯字符串渲染 + 白名单校验，都在当前线程算完。
> - **查询只有一条执行链路**：`SemanticController.query` → `QueryService.queryWithQuota(actor, sql, limit)`；`QueryService.query(...)` / `execute(...)` 都是包内可见，HTTP 入口不能绕配额。
> - **校验先于执行**：`/api/semantics/query` 先渲染 SQL（固定 `Dialect.TRINO`，忽略请求里的 `engine`）；校验失败在进入 `queryWithQuota` 之前就抛出 400 —— 不占配额、不发 Trino 查询，但**仍写 1 条 `semantic.query` 审计**。
> - **配额**在 `queryWithQuota` 里通过 `Mono.usingWhen(quotas.acquire(client), ...)` 完成，正常/失败/取消都会归还；并发名额抢不到（等待超过 `acquire-timeout-ms`，默认 3000ms）或每分钟超限返回 429 `QUOTA_EXCEEDED`。
> - **审计两条旁路**：`semantic.query` 不是高价值事件（`AuditEventWriter.isHighValue("semantic.query") == false`，走异步 `append`），与 `query.execute` 同队列；成功路径随后调用 `AuditTextStore.save(...)` 固化 SQL 原文（保险箱默认关闭 `lake.audit.sql-capture-enabled=false`，关闭时 `save` 直接 no-op）。
> - **指标来源固定**：`MetricDefinition.source` 拼接为 `PlatformConfig.catalogName() + "." + database() + "." + source`（默认 `iceberg.lake.gold_daily_revenue`），表名每一段再过标识符正则校验。

### 1.2 架构级约束（硬约束，评审/测试逐条对照）

> 「§9」列是本文档 §9 的验收条目编号（`I*` 接口与口径 / `P*` 页面级）。所有 PR 共同门禁：`mvn -B -ntp validate`（Checkstyle）、`bin/test.sh -pl lake-service`（ArchUnit + 单测）、`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest`、前端改动另跑 `npm --prefix lake-ui run lint && typecheck && test && build`。

| # | 约束 | 落地方式 | 怎么验证（测试/观测手段） | §9 |
|---|---|---|---|---|
| 1 | 口径单一事实源 | 5 个指标的 key / 中文名 / 描述 / 来源表 / 聚合表达式 / 允许维度只在 `SemanticCatalog.METRICS` 定义；服务、UI、报表都从它读取；`refund_rate` 与 `sql/adhoc/01_daily_revenue.sql` 口径一致（注释互相指向） | `SemanticCatalogTest` 锁死来源表 `gold_daily_revenue`、中文名与描述（含 `buyers` =「下单人次」）；`SemanticSqlRendererTest` 断言 `refund_rate` 用 `NULLIF` 防除零 | I14, I15 |
| 2 | 维度/过滤白名单只由渲染器校验 | 维度必须在 `metric.getDimensions()` 内并保序去重；过滤字段必须在同一白名单内（注意：指标名如 `gmv`、`refund_rate` 不在白名单内，不能当过滤字段）；操作符只认 `eq/neq/gt/gte/lt/lte`（大小写不敏感）；控制器把 `IllegalArgumentException` 统一翻译为 `InvalidSemanticQueryException`（400 `SEMANTIC_QUERY_INVALID`），不泄露 500 | `SemanticSqlRendererTest.非白名单维度过滤操作与表名都被拒绝`；`SemanticControllerTest.非法维度映射成语义请求异常`；真实服务 `render/query` 传非法维度/字段/操作符均 400 | I5, I6 |
| 3 | 值按类型渲染，不做字符串拼接入口 | 过滤值不能为空；`dt` 字段强制 `yyyy-MM-dd` 并渲染为 `DATE '...'`；其他字段先按 `BigDecimal` 数值字面量，否则单引号转义字符串（`'` → `''`）；表名每段过 `[A-Za-z_][A-Za-z0-9_]*` 正则 | `SemanticSqlRendererTest` 断言 `merchant_id = 'M''1'`、`dt >= DATE '2026-11-01'`、非法表名抛错 | I6 |
| 4 | 双方言只差标识符引号 | Trino 用 `"ident"`、Spark 用 `` `ident` ``；SELECT 列表、`measure AS 指标名`、WHERE、GROUP BY、ORDER BY、LIMIT 由同一段代码生成，口径完全一致 | `SemanticSqlRendererTest.spark方言只改标识符引号`：`spark.replace("`", "\"") == trino`；`SemanticControllerTest.同一口径渲染成两种方言` | I3 |
| 5 | render 不执行、不占配额、不写审计 | `SemanticController.render` 只做 `dialect()` + `sql()`；`engine` 空/空白/`trino`（不区分大小写）→ Trino，`spark` → Spark，其它 → 400 `SEMANTIC_QUERY_INVALID` | `SemanticControllerTest` + 真实服务实测（非法引擎 400）；render 不经过 `QueryService`（代码结构保证） | I3, I4 |
| 6 | 查询固定 Trino，唯一入口走配额 | `query` 忽略请求的 `engine`（总是 `sql(request, TRINO)`）；执行只走 `QueryService.queryWithQuota(actor, sql, request.limit())`；`query(...)`/`execute(...)` 包内可见，不对外暴露免配额入口 | 代码结构 + 真实服务 `query` 传 `engine=spark` 仍按 Trino 渲染；`QueryQuotaServiceTest` 覆盖并发名额/滑动窗口/租约回收/通知唤醒；`ApiAuthWebFilter` 只读守卫见约束 8 | I8, I9 |
| 7 | limit 双层封顶，结果双重截断 | 请求 `limit` 未传或 ≤0 → `lake.query.max-rows`（默认 1000）；渲染器 `LIMIT max(1, min(limit, 1000))`（**硬上限 1000，与配置无关**）；`QueryService.read` 再按 `min(maxRows, max-rows)` 截断行数，并叠加字符预算 `max-result-chars`（默认 16 MiB）截断；触顶时 `truncated=true` | `SemanticSqlRendererTest` 断言 `LIMIT 100` / `LIMIT 50`；`QueryServiceTest.同步与流式结果都受字符预算约束`；真实服务 `limit=5000` → SQL `LIMIT 1000`、`rowCount=1000`、`truncated=false`（SQL 已限 1000 行） | I7 |
| 8 | 角色与鉴权 | `ApiAuthWebFilter.requiredRoles`: `/api/semantics*` 落在只读路径分支 → `QUERY`；无 `QUERY` 403 `AUTH_INSUFFICIENT_ROLE`；未认证 401；`/api/audit/sql/{eventId}` 另需 `AUDITOR` | 真实服务实测：`auditor` 调 `/api/semantics` → 403、未认证 → 401、`viewer/operator` → 200；`ApiAuthWebFilterTest` 覆盖同分支的 `/api/query`、`/api/tables`（`/api/semantics` 走同一 `if` 分支，无独立断言，见 §13.3） | I13 |
| 9 | 命名/格式/ArchUnit 门禁 | Controller 请求体参数名统一 `request`；嵌套 DTO `SemanticRequest`（`*Request`）、`FilterItem`（`*Item`）；指标键 `gmv/orders/buyers/net_revenue/refund_rate` 保持 snake_case 兼容 | `mvn -B -ntp validate`；`bin/test.sh -pl lake-service`（含 `NamingArchitectureTest` 等 ArchUnit） | 共同门禁 |
| 10 | 阻塞 JDBC 不跑事件循环 | `queryWithQuota → query(...)` 内部 `Mono.fromCallable(...).subscribeOn(blocking)`；目录/渲染无 I/O 留在调用线程 | 代码评审 + 单测（控制器返回 `Mono`）；`bin/smoke.sh` 语义接口在事件循环上正常返回 | I8 |
| 11 | 审计 `semantic.query` 必留痕 | 成功：`metric`、`sql_fp`（SHA-256 前 16 hex）、`rows`；校验失败：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`（不存原文、不占配额）；执行失败：`metric`、`outcome=error`；公共上下文（`roles`/`client_ip`/`request_id`/`instance_id` 等）由 `AuditService` 自动注入；非高价值事件走异步队列 | `SemanticControllerTest`（校验失败留痕、指纹规范化、空字段归一）；真实服务 `/api/audit` 可见三类事件（见 §13.2）；`AuditServiceTest`/`AuditEventWriterTest` 覆盖队列丢弃与高价值判定 | I10, I11 |
| 12 | SQL 原文保险箱 | 成功路径 `AuditTextStore.save(eventId, actor, ip, sql)`：仅 `lake.audit.sql-capture-enabled=true` 时落库；AES-256-GCM（`LAKE_AUDIT_KEY`，base64 32 字节，`key_id` 支持轮换）、`redact=true` 时字符串字面量掩码；保留期 `query-text-retention-days`（0 回退 `retention-days`，默认 30 天）；读取 `GET /api/audit/sql/{eventId}` 需 `AUDITOR` 且再记一条 `audit.text_access`；保险箱关闭/记录过期返回 404 `AUDIT_SQL_TEXT_NOT_FOUND` | 真实服务实测：关闭时读 404；临时开启（`LAKE_AUDIT_SQLCAPTUREENABLED=true` + 临时 `LAKE_AUDIT_KEY`）后 `viewer` 查询成功 → `auditor` 读回原文（`redacted=true`、`key_id=v1`）→ 200；`AuditEventStoreTest` / `AuditTextStore` 相关用例 | I12 |

## 2. 页面入口与权限

| 项 | 约定 | 说明 |
|---|---|---|
| 页面路由 | `#/semantics` | 沿用现有 hash 路由；在 `lake-ui/src/router.js` 注册，`meta.title=指标语义`、`meta.subtitle=受控口径查询，可预览 Trino / Spark 两种方言 SQL` |
| 菜单 | 左侧导航第 4 项「指标」 | `lake-ui/src/components/AppShell.vue`：`{ key: '/semantics', label: '指标', index: '4' }` |
| 权限 | 需要 `QUERY` 角色 | 四个接口都在 `/api/semantics*`，`ApiAuthWebFilter.requiredRoles` 映射为 `QUERY`；无角色 403，未认证 401 |
| 写操作 | 无 | 页面只做受控只读查询与 SQL 预览；不提供任意 SQL 输入框 |
| 审计 | 只有 `/api/semantics/query` 写 `semantic.query` | 目录、单指标、`render` 不写审计、不占配额；`query` 成功与两类失败都写（见 §8.2） |
| 敏感数据 | 仅聚合数据 | 5 个指标来源均为 `gold_daily_revenue`（字段 `dt`/`merchant_id`/`category`/`order_cnt`/`buyer_cnt`/`gmv`/`refund_amount`/`net_revenue`），不含 `user_id`/`order_id`/`amount`；`merchant_id` 属于聚合表业务维度，按 §3.1 已确认决策保持 `QUERY` 可见。若未来引入明细来源指标，必须经 `MaskingCatalog` 按角色解析目标视图（见 §8.4） |

## 3. 页面结构与区块

```text
指标语义（#/semantics）
├── 指标定义卡片
│   ├── 指标下拉：5 个指标（label 展示中文名，value 为 key）
│   ├── 指标说明：description + measure（口径表达式）
│   ├── 维度复选：来自 metric.dimensions（dt / merchant_id / category）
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
| `order_cnt` | BIGINT | 有效订单数 |
| `buyer_cnt` | BIGINT | `(dt, merchant_id, category)` 粒度下的去重下单用户数；跨分组求和是**人次**，不是去重人数 |
| `gmv` | DECIMAL(18,2) | 成交总额 |
| `refund_amount` | DECIMAL(18,2) | 退款金额 |
| `net_revenue` | DECIMAL(18,2) | 净收入 = GMV − 退款 |

### 4.2 指标目录（5 个）

| key | 中文名（label） | 描述（description） | 来源表（source） | 聚合表达式（measure） | 允许维度 |
|---|---|---|---|---|---|
| `gmv` | 成交总额 | 有效订单的 GMV 之和 | `gold_daily_revenue` | `SUM(gmv)` | `dt`, `merchant_id`, `category` |
| `orders` | 有效订单数 | 计入口径的订单数之和 | `gold_daily_revenue` | `SUM(order_cnt)` | 同上 |
| `buyers` | 下单人次 | 按 (dt, merchant_id, category) 分组的下单用户数之和（跨分组为下单人次，非去重人数） | `gold_daily_revenue` | `SUM(buyer_cnt)` | 同上 |
| `net_revenue` | 净收入 | GMV 扣掉退款后的金额之和 | `gold_daily_revenue` | `SUM(net_revenue)` | 同上 |
| `refund_rate` | 退款率 | 退款金额 / GMV | `gold_daily_revenue` | `SUM(refund_amount) / NULLIF(SUM(gmv), 0)` | 同上 |

> - `refund_rate` 的口径与 `sql/adhoc/01_daily_revenue.sql` 保持一致（退款金额 / GMV、`NULLIF` 防除零、返回 0~1 比例），改任一处须同步另一处。
> - `buyers` key 保持兼容不改名；中文名/描述在经营报表迭代中已统一为「下单人次」。
> - 新增指标必须写明 `name`（key）、`label`、`description`、`source`、`measure`、`dimensions`，并同步 `SemanticCatalogTest`（锁死来源/中文名/描述）与必要的 `SemanticSqlRendererTest`。

### 4.3 维度与过滤白名单

- **维度白名单**：每个指标的 `dimensions`（当前 5 个指标都是 `dt`、`merchant_id`、`category`）。渲染器按请求顺序保序去重；`null` 或不在白名单的值抛 `IllegalArgumentException("指标 <name> 不支持维度: <dim>")` → 400 `SEMANTIC_QUERY_INVALID`。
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
  - `field = dt`：必须匹配 `\d{4}-\d{2}-\d{2}`，渲染为 `DATE '<value>'`（正则只校验格式，不校验日历合法性；非法日历值由 Trino 返回 SQL 错误）；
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
LIMIT <max(1, min(limit, 1000))>
```

- 无维度时没有 `GROUP BY` / `ORDER BY`，聚合返回 1 行。
- 有维度时 `ORDER BY` 固定取**第一个维度** `DESC`（不是所有维度）；`dims` 为空时不排序。
- `LIMIT` 由服务端写死为整数常量（`1..1000`），不是绑定参数；`limit<=0` 或未传时控制器先取 `lake.query.max-rows`（默认 1000），渲染器再夹到 `[1, 1000]`，因此**实际 SQL 行数上限永远是 1000**。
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

## 5. 接口方案

四个接口统一前缀 `/api/semantics`，均需要 `QUERY` 角色（`ApiAuthWebFilter.requiredRoles`）。错误响应统一为 `{code, status, message, hint, details, traceId}`（见 `docs/ERROR_CODES.md`）。

请求体公共结构（`SemanticController.SemanticRequest`）：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `metric` | string | 是 | 指标 key，见 §4.2 |
| `dimensions` | string[] | 否 | 维度列表，须在指标维度白名单内；保序去重；空/不传 = 不分组 |
| `filters` | FilterItem[] | 否 | `{field, op, value}` 列表，多条之间 `AND` |
| `limit` | int | 否 | 不传或 ≤0 用 `lake.query.max-rows`（默认 1000）；渲染器硬上限 1000 |
| `engine` | string | 否 | **仅 `render` 生效**：`trino`（默认/空白）或 `spark`（大小写不敏感）；`query` 固定 Trino、忽略该字段 |

### 5.1 指标目录接口

**`GET /api/semantics`** → 200，`List<MetricDefinition>`：

```json
[
  {
    "name": "buyers",
    "label": "下单人次",
    "description": "按 (dt, merchant_id, category) 分组的下单用户数之和（跨分组为下单人次，非去重人数）",
    "source": "gold_daily_revenue",
    "measure": "SUM(buyer_cnt)",
    "dimensions": ["dt", "merchant_id", "category"]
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

- 不执行 SQL、不占配额、不写审计；`limit` 规则与 `/query` 相同。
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

- 执行固定 Trino 方言（忽略请求 `engine`）；内部调用 `QueryService.queryWithQuota(actor, sql, request.limit())`，走 `SqlGuard.requireReadOnly`、配额、超时（`timeout-seconds` 默认 60）、行数/字符预算截断。
- 响应列值一律为字符串或 `null`；截断时 `truncated=true`。
- 执行参数 `limit` 为 `null` 或 ≤0 时 `queryWithQuota` 按 `max-rows` 取上限；SQL 本身已带 `LIMIT`，两层保护互不替代。

执行顺序（写死）：请求绑定 → `metric`/维度/filters/engine 校验与 SQL 渲染（失败 400 `SEMANTIC_QUERY_INVALID`，写校验失败审计，不占配额、不发 Trino）→ `queryWithQuota` 占配额（429 `QUOTA_EXCEEDED`）→ Trino 执行（503 `QUERY_ENGINE_UNAVAILABLE` / 400 `QUERY_SQL_FAILED`）→ 成功返回 + 审计/原文/指标。

### 5.4 错误场景

| 场景 | 期望行为 |
|---|---|
| `metric` 为空或不存在 | 400 `SEMANTIC_QUERY_INVALID`；写 `semantic.query` 校验失败审计（`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`、无 `sql_fp`），不占配额、不发 Trino。**消息细分**：`metric` 缺失或为 `null` → `metric 不能为空`（请求体整体为 `null` 同）；`metric` 非 `null` 但不在目录（含空串 `""`）→ `没有这个指标: <metric>`（空串时消息末尾为空） |
| 过滤条件列表含 `null` 元素（如 `filters: [null]`） | 400 `SEMANTIC_QUERY_INVALID`（`过滤条件不能为空`）；`render`/`query` 同拦；`query` 走校验失败审计（`metric`、`outcome=error`、`error_code`、`request_fp`），不占配额、不发 Trino，不出现 NPE/500 |
| 维度/过滤字段/操作符/过滤值/引擎非法 | 400 `SEMANTIC_QUERY_INVALID`（消息指明具体字段/操作/值），同上写校验失败审计 |
| 日期格式非法（`dt` 过滤值不是 `yyyy-MM-dd`） | 400 `SEMANTIC_QUERY_INVALID`（`dt 过滤值必须是 yyyy-MM-dd: <value>`）；在渲染阶段拒绝，不发 Trino |
| `dt` 值格式合法但日历非法（如 `2026-13-99`） | 渲染放行到 `query`，由 Trino 返回 SQL 错误 → 400 `QUERY_SQL_FAILED`（执行失败审计 `metric` + `outcome=error`，不保存原文） |
| 查询配额超限（并发等待超 `acquire-timeout-ms` 或每分钟超 `max-queries-per-minute`） | 429 `QUOTA_EXCEEDED`（带 `Retry-After`）；执行失败审计 `metric` + `outcome=error`；不保存原文 |
| Trino 不可用 / 连接池打满 / 语句超时 | 503 `QUERY_ENGINE_UNAVAILABLE`；执行失败审计同上；不保存原文 |
| SQL 只读守卫拒绝（理论上生成 SQL 永远是只读 SELECT，兜底） | 400 `QUERY_SQL_INVALID`；执行失败审计 |
| 通用查询返回行数/字符超限 | `truncated=true` 且行数不超 `max-rows`、字符不超 `max-result-chars` |
| 未认证 / 角色不足 | 401 `AUTH_MISSING_CREDENTIALS` / 403 `AUTH_INSUFFICIENT_ROLE`；不写 `semantic.query` 审计 |
| 读取 SQL 原文：保险箱未开启或过期 | 404 `AUDIT_SQL_TEXT_NOT_FOUND`（`没有这条查询原文，或保险箱未开启`） |
| 渲染器校验异常（`IllegalArgumentException`） | 控制器翻译为 400 `SEMANTIC_QUERY_INVALID`，不得落成 500 |

### 5.5 明确不采用的备选方案

- **允许调用方提交 SQL 表达式/任意列名**：会绕过指标口径单一事实源与白名单，直接否定语义层存在意义 —— 不采用。
- **语义层直接执行 Spark 方言**：服务层没有 Spark 会话资源规划与配额模型；本迭代只在 `render` 产出 Spark SQL 供外部调度/Spark 侧使用，执行只走 Trino —— 不采用。
- **让 `/api/semantics/query` 复用到 `/api/query` 的免配额执行**：会绕过并发/分钟配额与审计口径 —— 不采用；唯一执行入口为 `queryWithQuota`。

## 6. 交互与状态

### 6.1 默认值与行为

- 首次进入：`onMounted` 调 `GET /api/semantics`，默认选中列表第一个指标（`gmv`）；维度、过滤、SQL、结果均为空。
- 切换指标：清空已选维度、过滤条件、已预览 SQL 与上次结果（避免旧指标选项残留）。
- 维度：`el-checkbox-group` 按 `metric.dimensions` 渲染，可多选、可不选（不选＝不分组，聚合返回 1 行）。
- 过滤：`+ 加条件` 追加一行（字段默认取 `metric.dimensions[0]`，操作符默认 `eq`，值空）；值在发送前 `trim`，为空的行**不发送**；同字段多条过滤之间 `AND`。
- 执行指标查询：请求体 `{metric, dimensions, filters, limit: 500}`（页面固定 `limit=500`，**不带 `engine`**）；`running` 期间按钮 loading 且 `run()` 早返回，防重复提交；成功后展示结果卡片（行数、耗时、结果表），失败时清空旧结果并展示 `ErrorNotice`（重试按钮调用 `run`）。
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
| 无指标/目录请求失败 | 首次 `api.semantics()` 失败时设置 `error`，页面展示「指标目录加载失败」；`ErrorNotice @retry="retry"` 在无指标时**重新调用 `loadMetrics()` 拉取目录**（有指标时才重跑当前查询 `run()`），因此重试按钮有效 |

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
- **性能**：目录与渲染无 I/O 不切线程；`query` 阻塞 JDBC 在 blocking 调度器执行；结果行数/字符双重上限（默认 1000 行 / 16 MiB）。

## 8. 权限、审计与非功能要求

### 8.1 权限

- `/api/semantics`、`/api/semantics/{metric}`、`/api/semantics/render`、`/api/semantics/query` 全部要求 `QUERY` 角色（`ApiAuthWebFilter.requiredRoles` 只读分支）；无角色 403 `AUTH_INSUFFICIENT_ROLE`，未认证 401 `AUTH_MISSING_CREDENTIALS`。
- 不提供写接口；`AUDITOR` 不能访问语义接口（实测 403），但可读审计列表（`/api/audit` 同时放行 `QUERY`/`AUDITOR`）与 SQL 原文保险箱（`/api/audit/sql/{eventId}` 仅 `AUDITOR`，且每次读取再记 `audit.text_access`）。

### 8.2 审计口径（`semantic.query`）

- 事件来源：仅 `POST /api/semantics/query`；目录、单指标、`render` 不写审计。
- 非高价值事件（不在 `AuditEventWriter` 高价值清单），走异步 `AuditEventWriter.append` 队列，不阻塞响应；队列满时沿用现有丢弃计数 + `audit.dropped` 告警。

| 结局 | 事件字段（除 `AuditService` 自动注入的 `event_id`/`roles`/`client_ip`/`client_ip_source`/`request_id`/`gateway`/`instance_id`） | 原文保险箱 | 配额 |
|---|---|---|---|
| 校验失败（`InvalidSemanticQueryException`） | `metric`（顶层字段 `null` → 空串 `""`，与 `request_fp` 归一规则一致）、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp` | 不调用 `save` | 不占 |
| 执行成功 | `metric`、`sql_fp`（渲染后 SQL 的 SHA-256 前 16 hex）、`rows`（字符串化行数）；**无显式 `outcome` 字段**（与 `query.execute` 带 `outcome=success` 存在差异，见 §13.3） | 调用 `AuditTextStore.save(eventId, actor, ip, sql)`（保险箱开启才落库；`redact=true` 时字符串字面量掩码） | 占 1 个名额 |
| 执行失败（429/503/400 SQL 失败等） | `metric`、`outcome=error`（**不含 `error_code`/`request_fp`/`sql_fp`**，见 §13.3） | 不调用 `save` | 已尝试占名额，失败后归还 |

- `request_fp` 规范化规则（校验失败路径，`SemanticController.requestFingerprint`）：
  - 拼接串 = `metric + "\n" + dimensions + "\n" + filters + "\n" + limit + "\n" + engine`，`AuditService.fingerprint`（SHA-256 前 16 hex）。
  - `metric`/`engine`：`null` → `""`；**按原始入参归一，不套默认值**（`engine` 传 `spark` 或留空会得到不同指纹；`query` 实际用 Trino 执行但指纹仍按传入 `engine` 记录）。
  - `dimensions`：逐项 `null` → `""`，去重 + 字典序排序，`,` 连接；`null` 列表 → `""`。
  - `filters`：每项序列化为 `field=op:value`（三者 `null` → `""`；filter 项为 `null` → `""`），去重 + 字典序排序，`,` 连接；`null` 列表 → `""`。（注意：filter 项为 `null` 在指纹里归一为 `""` 只是指纹规则，校验仍拒绝并返回 400 `过滤条件不能为空`。）
  - `limit`：`null` → `""`，否则十进制字符串（不替换成默认 1000）。
  - 五个字段全 `null`（或请求对象本身为 `null`）时拼接串为 `"\n\n\n\n"`，指纹为 `AuditService.fingerprint("\n\n\n\n")`；这里说的是**请求对象为 `null` 或五个顶层字段全为 `null`**，不是「`limit` 为 `null`」这类单字段为空。
- 指标：`LakeMetrics.queryExecuted` 同时为语义查询记录 `lake.query.executed{outcome}`、`lake.query.duration`、`lake.query.rows`（与 `/api/query` 共用指标）。
- 原文保险箱细则与开关见 §1.2 #12；读取接口与保留期由 `AuditTextStore` / 审计保留期作业管理。

### 8.3 查询配额与资源

- 配额实现在 `QueryQuotaService`（包内可见实现细节）：并发上限 `lake.query.max-concurrent-queries`（默认 4，分片计数行锁）、单账号 60 秒滑动窗口 `max-queries-per-minute`（默认 60，按秒桶累加）、等待并发名额 `acquire-timeout-ms`（默认 3000ms，超时 429）；租约 TTL = `max(1, timeout-seconds)×1000 + 5000` ms，实例崩溃由下次 acquire 回收过期租约；Postgres 下用 `LISTEN/NOTIFY` 唤醒等待者，H2 退化为轮询。
- 执行使用现有 `trinoJdbc` 池（`pool-size` 默认 8）；超时 `timeout-seconds` 默认 60；只读守卫 `SqlGuard.requireReadOnly`（单条 `select/with/show/describe/explain`，`allow-writes=false` 时拒绝写语句）。
- 结果截断：`max-rows`（默认 1000）与 `max-result-chars`（默认 16 MiB）任一触顶即 `truncated=true` 并提前停止读取。

### 8.4 新增指标/维度流程（P0 扩展准备，未在本迭代新增）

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
- [x] **I6** 过滤白名单：`field` 必须在指标维度白名单内（`gmv` 等指标名不行）；`op` 仅 `eq/neq/gt/gte/lt/lte`（大小写不敏感）；`value` 不能为 null/空串；`filters` 列表内出现 `null` 项（如 `[null]`）→ 400 `过滤条件不能为空`（不 NPE/500，`query` 仍写校验失败审计）；`dt` 值必须 `yyyy-MM-dd` 渲染为 `DATE '...'`；数值渲染为裸字面量；其它字符串单引号转义（`M'1` → `'M''1'`）；任一不合法 400 `SEMANTIC_QUERY_INVALID`。
- [x] **I7** `limit` 规则：请求未传/≤0 → `lake.query.max-rows`（默认 1000）；渲染器 `LIMIT max(1, min(limit, 1000))`（硬上限 1000）；执行侧行数上限 `min(limit, max-rows)` + 字符预算（默认 16 MiB）双截断并正确输出 `truncated`。实测 `limit=5000` → SQL `LIMIT 1000`、`rowCount=1000`、`truncated=false`。
- [x] **I8** `POST /api/semantics/query` 固定 Trino 方言执行（忽略请求 `engine`），返回结构与 `POST /api/query` 一致：`{columns, rows, rowCount, truncated, elapsedMs, stats}`，列值为字符串或 `null`。
- [x] **I9** 语义查询走查询配额（并发名额 + 60s 滑动窗口，等待超时 3000ms）与只读守卫：超限 429 `QUOTA_EXCEEDED`，正常/异常/取消均归还名额；不暴露免配额入口（控制器只调 `queryWithQuota`）。
- [x] **I10** 语义查询成功/校验失败/执行失败都尽力写 `semantic.query` 审计：成功含 `metric`、`sql_fp`、`rows`；校验失败含 `metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp` 且无 `sql_fp`；执行失败含 `metric`、`outcome=error`。事件为非高价值异步队列（队列满丢弃计数告警）。
- [x] **I11** 校验失败 `request_fp` 按 §8.2 固定拼接规则归一（维度/过滤去重排序、`null` → 空串、`limit` 不套默认值）；请求对象为 `null` 或五个顶层字段全为 `null` 时为 `"\n\n\n\n"` 的指纹；校验失败事件的 `metric` 字段 `null` 归一为空串；同请求多次访问指纹稳定。
- [x] **I12** SQL 原文保险箱：成功查询在 `lake.audit.sql-capture-enabled=true` 且配好 `LAKE_AUDIT_KEY` 时按 `eventId` 保存加密原文（`redacted=true` 掩码字符串字面量），`AUDITOR` 通过 `GET /api/audit/sql/{eventId}` 可读且每次读取再记 `audit.text_access`；保险箱关闭或记录过期返回 404 `AUDIT_SQL_TEXT_NOT_FOUND`，校验失败/执行失败不保存原文。
- [x] **I13** 鉴权：四个 `/api/semantics*` 接口需要 `QUERY` 角色；`auditor`（无 `QUERY`）→ 403 `AUTH_INSUFFICIENT_ROLE`，未认证 → 401 `AUTH_MISSING_CREDENTIALS`；`viewer`/`operator` → 200。
- [x] **I14** 指标字典单一事实源由测试锁死：`SemanticCatalogTest` 断言 5 个指标来源均为 `gold_daily_revenue`、名称集合、中文名与描述（含 `buyers` 文案与维度）。
- [x] **I15** `refund_rate` 口径与 `sql/adhoc/01_daily_revenue.sql` 一致（`SUM(refund_amount) / NULLIF(SUM(gmv), 0)`，0~1 比例，防除零），口径注释互相指向（人工核对，无跨文件自动测试）。
- [x] **I16** 指标来源均为聚合表 `gold_daily_revenue`（无明细敏感列）；任何明细来源扩展须经 `MaskingCatalog` 按角色解析并补测试（当前由 `SemanticCatalogTest` + 代码结构保证）。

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
| `limit` 上限 | 未传/≤0 用 `max-rows`（默认 1000）；渲染器硬上限 1000；执行侧再按 `max-rows` 与字符预算截断（已知边界：即使配置 `max-rows > 1000`，渲染器仍夹到 1000） | 已确认（配置上限边界见 §13.3） |
| 审计事件 | 只有 `/api/semantics/query` 写 `semantic.query`（非高价值、异步）；校验失败也写（`outcome=error`/`error_code`/`request_fp`）；目录与 render 不写 | 已确认 |
| 原文保险箱 | 默认关闭（`lake.audit.sql-capture-enabled=false`）；开启需 `LAKE_AUDIT_KEY`；`AUDITOR` 可读且读取再记 `audit.text_access` | 已确认 |
| 角色 | `/api/semantics*` 需 `QUERY`；`AUDITOR` 不开放语义接口 | 已确认 |
| 指标/维度扩展（P0） | 流程见 §8.4；本迭代未新增，待口径评审后按流程排期 | 待排期（P0，未新增） |
| 批量指标查询（P1） | 一次请求多指标共享维度与过滤，避免多次往返；涉及配额口径与审计字段扩展 | 待排期（P1） |
| Excel 导出（P1） | 导出行为需独立审计事件与权限边界（PRD Q7） | 待排期（P1） |
| 敏感明细来源 | 若指标来源改为明细表，必须经 `MaskingCatalog` + 角色解析并补测试 | 约束已定（未触发） |

## 11. 参考文件

- PRD：`docs/应用场景产品需求文档.md` §3.2
- 指标目录（单一事实源）：`platform-common/src/main/java/com/demo/lake/common/semantic/SemanticCatalog.java`、`MetricDefinition.java`、`SemanticFilter.java`
- SQL 渲染器：`platform-common/src/main/java/com/demo/lake/common/semantic/SemanticSqlRenderer.java`
- 三层表定义：`platform-common/src/main/resources/sql/ddl/30_gold_daily_revenue.sql`
- 口径对齐脚本：`sql/adhoc/01_daily_revenue.sql`
- 语义接口：`lake-service/src/main/java/com/demo/lake/server/controller/SemanticController.java`
- 查询执行与配额：`lake-service/src/main/java/com/demo/lake/server/query/service/{QueryService,QueryQuotaService,SqlGuard,InvalidSemanticQueryException}.java`、`query/model/QueryResult.java`
- 鉴权与角色：`lake-service/src/main/java/com/demo/lake/server/security/ApiAuthWebFilter.java`、`lake-service/src/main/resources/application.yml`
- 审计与原文保险箱：`lake-service/src/main/java/com/demo/lake/server/observability/service/{AuditService,LakeMetrics}.java`、`observability/store/{AuditEventWriter,AuditTextStore}.java`、`observability/model/AuditContext.java`
- 错误码：`lake-service/src/main/java/com/demo/lake/server/exception/{ErrorCode,ApiExceptionHandler,ErrorMapper}.java`、`docs/ERROR_CODES.md`（由 `ErrorCodeDocsTest` 生成，不要手改）
- 脱敏目录：`platform-common/src/main/java/com/demo/lake/common/governance/MaskingCatalog.java`、`docs/SECURITY.md`
- 前端页面与路由：`lake-ui/src/views/SemanticView.vue`、`lake-ui/src/router.js`、`lake-ui/src/components/AppShell.vue`、`lake-ui/src/api.js`、`lake-ui/src/components/{ResultTable,ErrorNotice}.vue`
- 测试：`platform-common/src/test/java/com/demo/lake/common/semantic/{SemanticCatalogTest,SemanticSqlRendererTest}.java`、`lake-service/src/test/java/com/demo/lake/server/controller/SemanticControllerTest.java`、`query/service/{QueryQuotaServiceTest,QueryServiceTest,SqlGuardTest}.java`、`security/ApiAuthWebFilterTest.java`、`observability/**`
- 验收留档截图：`.freepi/screenshots/semantics-1280.png`（真实服务 1280×900）
- 相关交接说明：`docs/经营报表看板开发交接说明.md`（§3.1，T1/T3 与本文件衔接）
- 规范：`AGENTS.md`、`docs/CODING_STANDARDS.md`、`docs/NAMING.md`、`docs/TIME_SEMANTICS.md`、`docs/REACTIVE.md`

## 12. 开发任务拆分（供排期）

| 任务 | 范围 | 涉及文件/测试 | 门禁 | 状态 |
|---|---|---|---|---|
| T1 语义查询校验失败审计补齐（P0，已并入报表迭代） | `SemanticController.query()` 中 `sql(request, TRINO)` 同步抛 `InvalidSemanticQueryException` 时也要留痕：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`；不占配额、不发 Trino、不存原文；`request_fp = fingerprint(metric + "\n" + sorted(distinct dimensions, ",") + "\n" + sorted(distinct filters "field=op:value", ",") + "\n" + limit + "\n" + engine)`（`null` → `""`）；评审补丁：`filters` 含 `null` 项在 `sql()` 内判空抛 `InvalidSemanticQueryException`（`过滤条件不能为空`，避免 NPE/500 且保证留痕）、校验失败事件 `metric` 为 `null` 时归一为空串 | `SemanticController`、`SemanticControllerTest`（新增 5 例：失败留痕、指纹规范化、空字段归一、过滤条件含 `null`、校验失败 `metric` 空值归一） | `bin/test.sh -pl lake-service -Dtest=SemanticControllerTest` | **已完成** |
| T2 指标文案与来源锁死（P0，已并入报表迭代） | `buyers` 中文名改「下单人次」、描述改「按 (dt, merchant_id, category) 分组的下单用户数之和（跨分组为下单人次，非去重人数）」；新增 `SemanticCatalogTest` 锁死 5 个指标来源均为 `gold_daily_revenue`、中文名与描述 | `SemanticCatalog`、`SemanticCatalogTest` | `bin/test.sh -pl platform-common -Dtest=SemanticCatalogTest` | **已完成** |
| T3 指标目录与双方言渲染（既有基线） | `GET /api/semantics`、`GET /api/semantics/{metric}`、`POST /api/semantics/render`；白名单校验、Trino/Spark 引号差异、`limit` 夹取 | `SemanticController`、`SemanticSqlRenderer`、`SemanticSqlRendererTest`、`SemanticControllerTest` | 共同门禁 | **已完成（既有）** |
| T4 受控查询与配额/审计/保险箱（既有基线） | `POST /api/semantics/query` 固定 Trino，走 `queryWithQuota` + `SqlGuard` + 截断 + `semantic.query` 审计 + 原文保险箱 | `SemanticController`、`QueryService`、`QueryQuotaService`、`AuditService`、`AuditTextStore`、`QueryQuotaServiceTest`、`QueryServiceTest` | 共同门禁 + `bin/smoke.sh` | **已完成（既有）** |
| T5 控制台「指标」页（既有基线） | `#/semantics`：指标下拉/描述、维度复选、过滤行、执行查询、方言下拉 + 预览 SQL、结果表与错误态 | `lake-ui/src/views/SemanticView.vue`、`router.js`、`AppShell.vue`、`api.js` | `npm --prefix lake-ui run lint && typecheck && test && build` + 1280px 目视 | **已完成（既有）** |
| T6 交接说明核对与实测（本次） | 核对代码/接口/页面与 PRD §3.2，补真实服务联调、原文保险箱开关实测、1280px 目视与门禁记录（§13） | 本文件 | 评审 | **已完成（本文档）** |
| T7 指标/维度扩展（P0）；批量查询、Excel 导出（P1） | 按 §8.4 流程新增评审通过的指标/维度；批量指标返回、导出与独立审计事件需单独设计（配额口径、错误码、权限边界 PRD Q7） | 新增模型/接口/测试；`docs/ERROR_CODES.md` 若加错误码需重新生成 | 对应 PR 门禁 | **待排期** |

> 合并前总门禁（每个 PR 都跑）：`mvn -B -ntp validate`、`bin/test.sh -pl lake-service`、`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest`；前端任务另跑 `npm --prefix lake-ui run lint && typecheck && test && build`。

## 13. 交付记录（changelog）

### 13.1 交付结果（2026-12-22 核对）

| 项 | 交付结果 | 对应条目 |
|---|---|---|
| 语义查询校验失败审计（报表迭代 T1） | `SemanticController.query()` 同步校验失败也写 `semantic.query`：`metric`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、归一化 `request_fp`；不存原文、不占配额、不发 Trino。`SemanticControllerTest` 共 **8 个 `@Test`**（既有 3 个：非法维度映射、双方言、目录非空；本次新增 5 个：失败留痕、指纹规范化、空字段归一、过滤条件含 `null` → 400 + 审计、校验失败 `metric` 空值归一）。 | I10, I11 |
| 评审补丁（2026-12-22） | ① `filters` 含 `null` 元素 → 400 `过滤条件不能为空` + 校验失败审计（不再 NPE/500）；② 校验失败审计 `metric` 的 `null` 归一为空串，与 `request_fp` 一致；③ 前端 SQL 卡片标题改用预览时的方言快照（切换下拉不再与卡片内 SQL 不一致）；④ 目录加载失败时 `ErrorNotice` 重试重新拉取目录；新增 `SemanticView.test.js`（2 例）。 | I6, I10, I11, P5, P8 |
| 指标文案与来源锁死（报表迭代 T3） | `buyers` 中文名/描述统一「下单人次」口径；新增 `SemanticCatalogTest` 锁死 5 指标来源/中文名/描述/维度。 | I1, I14, I15 |
| 目录/渲染/查询/页面（既有基线） | 4 个 `/api/semantics*` 接口 + `#/semantics` 页面 + 配额/只读守卫/截断/审计/原文保险箱链路均已在库；本次核对无功能缺口需补代码（除经营报表迭代已完成的 T1/T3）。 | I2–I9, I12, I13, I16, P1–P8 |

### 13.2 本次核对与实测（2026-12-22）

- **自动化门禁**（本次会话复跑）：`mvn -B -ntp validate` 通过；`bin/test.sh -pl lake-service` 全量 **496/496** 通过（含 ArchUnit、`SemanticControllerTest`、`QueryQuotaServiceTest`、`QueryServiceTest`、`SqlGuardTest`；补丁前 494 + 评审补丁新增 2 个 `SemanticControllerTest` 用例 = 496）；`bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest,SemanticCatalogTest` 5/5 通过；`npm --prefix lake-ui run lint && typecheck && test`（36/36）与 `build` 通过。
- **评审补丁复跑**：`bin/test.sh -pl lake-service -Dtest=SemanticControllerTest` → 8/8 通过；`bin/test.sh -pl lake-service` 全量 → **496/496** 通过；`npm --prefix lake-ui run test` → 38/38 通过（含新增 `SemanticView.test.js` 2 例：目录加载失败重试重新拉目录、`limit=500` 无 `engine` 查询 + 预览方言快照标题）。
- **真实服务联调**（`bin/lake-service.sh start`，`/actuator/health` UP，Trino 在 `http://localhost:8080`，`iceberg.lake.gold_daily_revenue` 最大 `dt=2026-12-22`）：
  - `GET /api/semantics`（`viewer`）→ 200，5 个指标；`buyers` 为「下单人次」+ 跨分组人次描述，5 个指标 `source=gold_daily_revenue`、`measure` 与 `dimensions=[dt,merchant_id,category]` 与 §4.2 一致。
  - `GET /api/semantics/gmv` → 200；`GET /api/semantics/nope` → 400 `SEMANTIC_QUERY_INVALID`（`没有这个指标: nope`）。
  - `POST /api/semantics/render`：`gmv` + `dimensions=[dt,merchant_id]` + `dt>=2026-12-01` + `merchant_id=M001` + `limit=5` → 200，SQL 与 §4.4 示例一致；`refund_rate` + `engine=spark` + `limit=0` → Spark 反引号 SQL 且 `LIMIT 1000`；`engine=hive` → 400 `不支持的引擎: hive（可选 trino / spark）`；维度 `user_id` → 400 `指标 gmv 不支持维度: user_id`；过滤字段 `gmv` → 400 `过滤字段不在指标维度白名单里: gmv`；`op=like` → 400 `不支持的过滤操作: like`。
  - `POST /api/semantics/query`：`gmv` + `dt>=2026-12-16` + `limit=5` → 200，`columns=[dt(date), gmv(decimal(38,2))]`、`rows` 5 行（倒序 `2026-12-22` 起）、`rowCount=5`、`truncated=false`、`elapsedMs=67`、`stats=null`；非法维度 `secret_col` → 400 `SEMANTIC_QUERY_INVALID`；`limit=5000` → 200，`rowCount=1000`、`truncated=false`、4 列（`dt/merchant_id/category/gmv`）。
  - 鉴权：未认证 `POST /api/semantics/render` → 401；`auditor` 调 `GET /api/semantics` → 403 `AUTH_INSUFFICIENT_ROLE`；`operator` → 200。
  - 审计：`GET /api/audit`（`auditor`）可见 `semantic.query`：成功事件含 `metric=gmv`、`rows=5`/`1000`、`sql_fp`（无 `outcome` 字段）；校验失败事件含 `metric=gmv`、`outcome=error`、`error_code=SEMANTIC_QUERY_INVALID`、`request_fp`，无 `sql_fp`。
  - 原文保险箱：默认配置（未开）`GET /api/audit/sql/<成功事件 eventId>` → 404 `AUDIT_SQL_TEXT_NOT_FOUND`（预期）；以临时环境变量 `LAKE_AUDIT_SQLCAPTUREENABLED=true` + 临时 `LAKE_AUDIT_KEY`（base64 32 字节，未落入仓库）重启后，`viewer` 执行 `gmv` 聚合（`limit=2`）→ 成功事件 `sql_fp` 与新 `eventId`；`auditor` 读 `GET /api/audit/sql/<eventId>` → 200，返回 `{event_id, key_id:"v1", redacted:true, actor:"viewer", sql:"SELECT \"dt\", SUM(gmv) AS \"gmv\" FROM iceberg.lake.gold_daily_revenue WHERE \"dt\" >= DATE '2026-12-20' GROUP BY \"dt\" ORDER BY \"dt\" DESC LIMIT 2", ...}`（`dt` 日期字面量保留、字符串字面量按 `redact=true` 掩码）。验证后已停止服务并清理临时环境变量。
- **1280×900 目视（真实服务 + 无头 Chrome/CDP）**：登录 `operator` 打开 `#/semantics`，点击「执行指标查询」与「预览 SQL」后核对：`documentElement.scrollWidth == clientWidth == 1280`，无页面横向溢出；指标定义表单（指标下拉/描述 `有效订单的 GMV 之和 · SUM(gmv)`/维度复选/`+ 加条件`/执行按钮/方言下拉/预览按钮）、生成的 SQL 卡片（`SELECT SUM(gmv) AS "gmv" FROM iceberg.lake.gold_daily_revenue LIMIT 500`）、结果卡片（`1 行 · 48 ms`，`gmv decimal(38,2)`，值 `39664788.58`）均正常渲染。留档：`.freepi/screenshots/semantics-1280.png`。

### 13.3 已知残余与边界

- **`semantic.query` 审计字段不完全对称**（本次未改代码，留作后续对齐）：成功事件没有显式 `outcome=success`（`query.execute`、`report.query` 均有）；执行失败事件只有 `metric` + `outcome=error`，缺 `error_code`/`request_fp`/`sql_fp`（校验失败路径已有 `error_code`/`request_fp`）。如需统一查询/报表口径，可按 `report.query` 的字段约定补齐并补单测。
- **原文可能留孤儿**：`SemanticController` 成功路径用 `auditService.record(...)`（非 `recordIfEnqueued`），队列满时事件被丢弃但 `return eventId` 仍会调 `AuditTextStore.save`，保险箱开启时可能留下没有事件的原文；与 `query.execute` 同口径（`report.query` 已改用 `recordIfEnqueued`），第一版接受，后续建议对齐。
- **`limit` 硬上限 1000**：`SemanticSqlRenderer` 把 `limit` 夹在 `[1, 1000]`，不读 `lake.query.max-rows`；即使把 `max-rows` 调到 >1000，语义查询 SQL 仍最多 1000 行。若需支持更高上限需同步改渲染器与单测。
- **`dt` 只校验格式**：`yyyy-MM-dd` 正则不校验日历合法性（如 `2026-13-99` 会发到 Trino 报 400 `QUERY_SQL_FAILED`，而非语义层 400 `SEMANTIC_QUERY_INVALID`）；第一版接受。
- **测试覆盖缺口**：`SemanticControllerTest` 未覆盖查询成功路径（`queryWithQuota`/指标/原文保存）与执行失败审计；`ApiAuthWebFilterTest` 没有 `/api/semantics*` → `QUERY` 的独立断言（依赖与 `/api/query` 共用的 `if` 分支，已用真实服务 401/403 实测补证）；`SemanticView.vue` 目前有 `SemanticView.test.js` 2 例（目录加载失败重试、查询 payload + 预览方言快照），其余页面状态（错误码分支、切换指标清空等）仍以真实页面目视核对为主；`refund_rate` 与 `sql/adhoc/01_daily_revenue.sql` 的一致性靠注释与人工核对，无跨文件自动测试。
- **页面小瑕疵（共用组件，非本页专属）**：`ResultTable` 序号列 `width=52` 但表头内容宽 62，表头出现 10px 内部滚动；结果卡片头与 `ResultTable` 头部都显示「行数 · 耗时」（元信息重复）。属既有 `ResultTable` 共用样式，可在统一整表样式时一并处理。
- **页面行为细节**：页面请求固定 `limit=500`、不带 `engine`（`engine` 仅预览发送）；预览失败时 `ErrorNotice` 的重试按钮调用 `run()` 执行查询而非重新预览（200 后不补齐预览，需再点「预览 SQL」）；无 URL 持久化与自动轮询。
- **已修复（评审补丁，2026-12-22）**：`filters` 含 `null` 元素曾触发 NPE/500 且漏写校验失败审计（现 400 + 留痕）；校验失败审计 `metric=null` 曾存字符串 `"null"`（现归一空串）；切换方言下拉后 SQL 卡片标题曾跟下拉变化而与卡片内 SQL 不一致（现用预览时方言快照）；目录加载失败时重试按钮曾因 `metricName` 为空早返回而无效（现重新拉取目录）。
- **未实现的 PRD 项**：指标/维度扩展（P0，未新增任何指标维度）、批量指标查询（P1）、Excel 导出（P1）均待排期，见 §10。
