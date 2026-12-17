# QUERY_ENGINE_SELECTION — Trino / StarRocks / Doris 选型评估

> 结论先行：**当前阶段继续用 Trino**。StarRocks / Doris 不是 Trino 的替代品，而是出现「高并发、亚秒级 BI」需求后才值得引入的 **serving / 加速层**。
>
> 本文是选型评估，不是实施承诺；判断依据是仓库现状（`platform-common` / `spark-batch` / `lake-service` / `lake-adhoc` / `infra/`）与已知的引擎能力边界。真实数据、真实查询负载接入后应重新评估。

- 评估日期：2026-12-04
- 评估对象：查询引擎（即席查询 + 服务层查询 + 治理元数据查询）
- 相关文档：[ARCHITECTURE.md](ARCHITECTURE.md)、[PRODUCTION_GAP.md](gap/PRODUCTION_GAP.md)、[SECURITY.md](SECURITY.md)、[STORAGE.md](STORAGE.md)

---

## 1. 结论

| 场景 | 建议 |
|---|---|
| 内部 BI、即席查询、治理/审计元数据查询（当前形态） | **保持 Trino** |
| 出现稳定高并发 dashboard、亚秒级面向客户查询 | 加 **StarRocks** 作为 gold 层 serving，Trino 保留 |
| 需要分钟级实时导入 + serving，且偏好 ASF 治理 | 考虑 **Doris** |
| 只是想解决「Trino 偶尔慢」 | **先治数据布局和预聚合**，不要换引擎 |

一句话：**换引擎解决的是并发和延迟的“量级问题”，不是小文件、元数据膨胀、缺少预聚合的“工程问题”。**

---

## 2. 评估基线：当前架构对查询引擎的约束

### 2.1 读写分工

```
上游文件 ──Spark──▶ Iceberg（bronze → silver → gold，CoW）
                          │
                          ├── Trino：即席查询 / 服务层查询 / 治理 / 时间旅行 / 脱敏视图
                          └── lake-adhoc：trino-jdbc 薄封装
```

- **写入只由 Spark 完成**，查询引擎是只读的（`SqlGuard` 默认只放行 `select/with/show/describe/desc/explain`）。
- **Iceberg 是唯一事实源**，使用 copy-on-write，不依赖 merge-on-read 的 delete file 合并。
- 查询主要落在 **gold 预聚合表**；silver 用于明细/即席；`ops.*` 用于运行态与治理。

### 2.2 当前依赖的 Trino 能力

这些能力散落在服务层、治理层和安全层，换引擎不是「换个 JDBC URL」：

| 能力 | 代码 / 配置锚点 | 换引擎的影响 |
|---|---|---|
| Iceberg 原生读、CoW | Spark 写、Trino 只读 | 两边都能读，但 Trino 的 Iceberg 支持最完整 |
| `information_schema` 资产目录 | `QueryService` 的 `LIST_TABLES_SQL` | 列名、类型、注释行为有差异，要重写 |
| `$snapshots` / `$files` 元数据表 | 治理、时间旅行、表健康检查 | StarRocks 3.4.1+ 才有 Iceberg 元数据表；Doris 需逐项验证 |
| 时间旅行 | `sql/adhoc/04_time_travel.sql` | StarRocks 3.4.0+ 才支持 Iceberg time travel |
| 脱敏视图 `*_masked` / `*_restricted` | `LakeViewDdl` + Trino 视图 | 视图 SQL 与权限模型需要重做 |
| 表级授权 + 列掩码 | `infra/trino/auth/rules.json` | StarRocks / Doris 的 RBAC、列掩码是另一套 |
| 语义层 SQL 渲染 | `SemanticCatalog`（Trino / Spark 双方言） | 要加第三种方言并补口径测试 |
| 只读守卫 | `SqlGuard`（看穿 `EXPLAIN ANALYZE`） | 语义不同，需重写 |
| JDBC 集成 | `io.trino.jdbc.TrinoResultSet`、Hikari | 改用 MySQL 协议驱动，错误映射要重做 |
| 健康检查 / 指标 / 审计 | `TrinoHealthIndicator`、`LakeMetrics`、`AuditService` | 逐一适配 |

**这四层（服务、治理、安全、可观测）的适配成本，通常高于引擎本身的部署成本。**

---

## 3. 三种引擎的定位差异

| 维度 | Trino | StarRocks | Doris |
|---|---|---|---|
| 核心定位 | 湖上联邦 SQL / 即席查询 / 治理入口 | 湖上高性能 MPP + serving | 实时 OLAP + 湖仓一体 |
| Iceberg 读 | 最成熟，元数据表 / 时间旅行完整 | 强；时间旅行 3.4.0+，元数据表 3.4.1+ | 有，但成熟度与语法覆盖需逐项验证 |
| 低延迟高并发 | 一般，靠加节点、缓存、资源组 | 强项：向量化执行 + CBO + 数据缓存 | 强项：实时写入 + 主键模型 |
| 物化视图自动改写 | 无内置，需要自己做预聚合 | 强项：异步 MV 透明改写 | 有异步 MV，能力接近 |
| 写入能力 | 以只读为主（本项目也是只读） | 内部表写入强，Iceberg 写入能力有限 | 内部表写入强，实时导入强 |
| 联邦查询 | 强项，多 catalog | 多 catalog，以湖仓为主 | 多 catalog |
| 运维成本 | 单 coordinator 即可起步 | FE + BE，生产建议多节点 | FE + BE，生产建议多节点 |
| 与本项目的匹配度 | 完全匹配 | 适合做 dashboard serving 层 | 适合实时导入 + serving |

关键点：**本项目的写入全部由 Spark 完成，Trino 只读。** StarRocks / Doris 最大的优势——主键 upsert、高并发点查、本地存储、实时导入——当前一个都用不上；真正用到的「读 Iceberg」能力，恰好是 Trino 的强项。

---

## 4. 为什么当前不建议替换

1. **规模没到。** 仓库里 silver 约 1.4 万行，gold 已经是预聚合表；Trino 单机 768MB 堆即可运行（`infra/trino/etc/jvm.config`）。这个量级换 MPP 不会更快，只会多一套集群。
2. **性能瓶颈通常不在引擎。** Trino 慢的常见原因是对象存储 listing、小文件多、manifest 膨胀、缺少分区裁剪，而不是 Trino 本身。本仓库已经在做 `rewrite_data_files` / `rewrite_manifests` / `expire_snapshots`（见 [ARCHITECTURE.md](ARCHITECTURE.md) §3），[PRODUCTION_GAP.md](gap/PRODUCTION_GAP.md) 的 G09.2 也明确「高频聚合走 gold 预聚合或物化视图」。**先做数据布局和预聚合，比换引擎便宜一个数量级。**
3. **运维成本不匹配。** 开发机只有 15G 内存，Trino 只给了 768MB；StarRocks / Doris 生产可用至少要 FE + BE 多节点，BE 内存起步通常 16–32GB。单机跑一个「能演示」的 StarRocks 很容易，但它不代表真实性能，也证明不了换引擎的价值。
4. **厂商 benchmark 不能直接外推。** StarRocks 官方宣称 TPC-DS 1TB 比 Trino 快 5–7 倍，但那是 vendor benchmark、特定数据布局和缓存状态；gold 表只有几千行时跑不出这个差距。**要在自己的数据、自己的 SQL 上压测。**
5. **治理和安全要重做。** `rules.json`、列掩码、脱敏视图、审计、配额、`SqlGuard` 都是围绕 Trino 建的；换引擎等于把 [PRODUCTION_GAP.md](gap/PRODUCTION_GAP.md) 的 G04 安全闭环再实现一遍。
6. **一致性风险。** 如果为了让 StarRocks 快而把 gold 同步到它的内部表，就多了一份数据、一个刷新链路和一个一致性窗口，与「Iceberg 是唯一事实源」的架构决策冲突。

---

## 5. 引入 StarRocks / Doris 的触发条件

满足以下**任意两条**再考虑，不要因为「Trino 偶尔慢」就换：

- Gold 层 dashboard 的 **P95 > 2 秒**，且加 Trino 节点 / 加缓存后仍无改善；
- 稳定并发 **> 50**，或 dashboard QPS **> 20–30**，Trino 的 coordinator / 内存成为瓶颈；
- 有**面向客户**的查询 API，要求**亚秒级**，且不能靠预聚合覆盖；
- 有大量**明细点查 / 高基数维表 join**，且需要每秒数百次以上；
- 需要**自动物化视图改写**覆盖几十个变化频繁的 dashboard，维护预聚合链路成本过高；
- 需要**分钟级新鲜度**的 serving 表（此时 Doris 的 Routine Load / 主键模型更合适）。

如果只是「白天几个人查报表、晚上跑批」，上面一条都不成立——**继续用 Trino**。

---

## 6. 如果引入：选型与接入方式

### 6.1 StarRocks 还是 Doris

**优先 StarRocks。** 理由：

- 它是三者里最「Iceberg-first」的：外部 catalog、Iceberg 元数据表（3.4.1+）、时间旅行（3.4+）、异步 MV on Iceberg（3.0+，分区级刷新 3.1.7+ / 3.2.3+）、数据缓存和 CBO 都更贴近本项目。
- Doris 更偏「实时导入 + MySQL 生态 + ASF 治理」；如果未来要做分钟级导入，或团队强偏好 ASF，再选 Doris。

两者都使用 MySQL 协议，客户端接入成本接近；真正的差异在治理模式、湖仓 catalog 成熟度和商业支持。

### 6.2 推荐架构：双层，不替换

```
Spark ──▶ Iceberg（唯一事实源）
                ├── Trino：即席查询、治理、时间旅行、脱敏视图、语义层（保留）
                └── StarRocks：gold（必要时 silver 热数据）的 serving / 加速层
```

- 用 **External Catalog + 异步 MV** 读 Iceberg，避免复制数据；接受 MV 刷新延迟。
- 如果要求极致延迟，再把 gold 同步到 StarRocks 内部表，但必须明确 freshness SLA 和回退路径。
- 服务层按查询类型路由：dashboard / 固定报表走 StarRocks，ad hoc / 治理走 Trino；语义层仍是唯一指标口径，给 `SemanticSqlRenderer` 增加 StarRocks 方言。
- 保留 Trino 作为**降级路径**：StarRocks 故障时 dashboard 可回退，只是慢一点。

### 6.3 服务层改造清单

按仓库文件列出，便于估工作量：

| 改造点 | 文件 |
|---|---|
| JDBC 驱动与结果集类型 | `lake-service/.../query/service/QueryService.java`（`io.trino.jdbc.TrinoResultSet`） |
| 连接池与错误映射 | `LakeConfiguration`、`TrinoUnavailableException`、`ErrorMapper` |
| 只读守卫 | `query/service/SqlGuard.java` |
| 语义层方言 | `platform-common/.../semantic/SemanticCatalog.java`、`SemanticSqlRenderer` |
| 脱敏视图 | `observability/service/LakeViewDdl.java`、`platform-common/src/main/resources/sql/view/` |
| 表级授权 / 列掩码 | `infra/trino/auth/rules.json` → StarRocks RBAC / 网关策略 |
| 治理元数据查询 | `GovernanceService` 的 `information_schema`、`$snapshots` / `$files` |
| 健康检查 / 指标 | `health/TrinoHealthIndicator.java`、`observability/service/LakeMetrics.java` |
| 即席 CLI | `lake-adhoc`（trino-jdbc 封装） |
| 验收 | `bin/smoke.sh`、E2E、相关单测与文档 |

---

## 7. 快速决策表

回答三个问题即可收窄结论：

| # | 问题 | 若答案是… | 结论 |
|---|---|---|---|
| 1 | 数据量：silver / gold 现在多少行、多少 GB，一年后预计多少？ | 单表 < 1 亿行、总量 < 1TB | Trino 足够 |
| 2 | 峰值并发用户数、dashboard QPS、P95 延迟目标？ | 并发 < 50、P95 < 2s 可接受 | Trino 足够 |
| 3 | 是内部 BI / 即席为主，还是有面向客户 / API 的亚秒级查询？需要分钟级新鲜度吗？ | 内部 BI + 批处理 | 继续 Trino |

**综合判断：**

- 三问都落在左列 → **保持 Trino**，把预算投入小文件 / 元数据治理与 gold 预聚合。
- 第 2 或第 3 问进入右列 → **加 StarRocks serving 层**，Trino 保留。
- 需要分钟级导入 + serving → **评估 Doris**（或 StarRocks 主键模型 + 外部导入链路）。

---

## 8. 参考与说明

- 版本与能力事实（截至 2026-12）：
  - StarRocks 异步 MV on Iceberg：v3.0+（非分区表），分区级刷新 v3.1.7+ / v3.2.3+；
  - StarRocks Iceberg 时间旅行：v3.4.0+；
  - StarRocks Iceberg 元数据表：v3.4.1+；
  - Doris 的对应能力以其官方文档为准，接入前逐项验证。
- 厂商性能数据（如 StarRocks 宣称的 TPC-DS 1TB 对比 Trino 5–7 倍）只作为方向参考，不构成选型依据；必须用本项目真实数据和 SQL 做 POC。
- 本文不改变现有架构决策：Iceberg 仍是唯一事实源，Spark 仍是写入方，Trino 仍是默认查询引擎。
