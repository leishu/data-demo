# GLOSSARY — 领域术语

湖仓项目的核心词汇。读到规则里认不出一个词时，用它在这里找定义。定义以代码实现/DDL 为准，更细节的语义见 [docs/ARCHITECTURE.md](ARCHITECTURE.md)。

| 术语 | 定义 |
|---|---|
| **ODS** | 写入最贴源，稳定不改的数据；对应表 `bronze_orders` |
| **DWD** | 稳定基础分析层，去重后的事实表；对应表 `silver_orders` |
| **ADS** | 面向分析的汇总表，一般一个度量一张表；对应表 `gold_daily_revenue`（按 天×商户×品类 聚合的 GMV / 退款 / 净收入） |
| **bronze_orders** | ODS 层表：带 `run_id`（来源批次）与 `source_dt`（上游落地日）；`INSERT` 纯追加，同一批重投会叠重复行（由 silver 的 MERGE 收敛）；3% 重复 + 10% 迟到是夹具属性，不是表的保证 |
| **source_dt** | `bronze_orders.source_dt`：这一行来自上游哪个 `dt=YYYY-MM-DD` 目录，入湖时从 `source_file` 路径解析生成（`TRY_CAST`，解析不出即为 NULL）。它既是列、也是第二个分区字段：列回答「哪天的投递里进来的」，分区让"按投递日汇总入湖量"能裁到当天；`days(event_time)` 则回答「业务上属于哪天」，迟到数据会让两者不一致。`source_dt IS NULL` = 迁移前的历史行，不并进任何一天 |
| **入湖账** | 按 `source_dt` 汇总 bronze 的唯一口径（`IngestSql.bronzeSourceDtAccounting`）：`row_cnt` / `batch_cnt` / `distinct_orders` / `last_ingest` / `last_run_id`。`batch_cnt > 1` 即同一天重投过，此时行数不能直接当业务量读；CLI 收尾与链路视图共用这一份定义，不各自再拼 `count(*)` |
| **silver_orders** | DWD 层表：`MERGE bronze→silver` 去重，一行一个订单；`WHEN MATCHED AND s.event_time > t.event_time` 只更新变化行 |
| **gold_daily_revenue** | ADS 层表：`INSERT OVERWRITE` 生成（按 天/商户/品类），口径由语义层维护 |
| **run_id** | 批作业运行 ID（`ops.batch_runs` 落位），落到 `bronze_orders.run_id` 可直接定位数据来自哪次批次 |
| **逻辑日（logical_date）** | 业务日期（UTC），既是 `ops.batch_runs` 的归因字段，也是 transform / quality 的数据读写范围谓词；回填范围是半开区间 `[D, D+1)`，用 `LogicalDateRange` 表示。与 `--days`（最近 N 天的读取窗口）不是一回事，两者不能同时显式指定 |
| **回填隔离** | 回填只重算逻辑日 D：silver MERGE 按 `event_time ∈ [D, D+1)` 且 target 还要 `dt=D`；gold 按 `dt=D` 覆盖，空日显式删分区；quality 按日收窄并对空日阻断。迟到数据（`event_time≠D` 的修正）不在本期范围 |
| **管道租约** | `lake_batch.batch_pipeline_locks` 里一行一个管道键（当前 `orders`），覆盖 ingest/transform/quality/maintain/evolve/retention/init/all；有效性由 `batch_runs.heartbeat_ms` + `staleAfterSeconds` 推导，不设第二套 TTL。抢占前必须先终止旧执行器（先杀后抢）；CLI 直跑不参与 |
| **snapshot / 快照** | Iceberg 快照；`$snapshots` 是访问元数据的 Trino 表（要双引号）；时间旅行用 `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` |
| **TableRef / catalog.db.table** | 项目统一的表引用形式（platform-common `TableRef`） |
| **batch_runs** | 三张表：`lake_batch.batch_runs`（服务写的运行记录/终态）、`ops.batch_runs`（BatchApp 写终态，跨引擎归档）、`lake_batch.batch_log_lines`（每 run 尾部日志） |
| **DAG** | 作业依赖图的事实源是外部调度器，不是 lake-service（服务只做提交校验/幂等/状态机，不跑 cron 也不持有 DAG）。`scheduler/airflow/` 三条链：日常 `lakehouse_daily`（01:00，`readiness(PythonSensor，未就绪每轮重跑 readiness 刷新信号) → ingest → transform → quality → publish(=show)`，`max_active_runs=1`）、手动回填 `lakehouse_backfill`（`readiness → ingest → transform → quality`，独立 pool `lake_backfill`，与日常并行）、维护 `lakehouse_maintain`（周日 04:00，单独跑，不与写入作业抢资源）。改依赖只改 DAG |
| **依赖门 / 就绪门** | 依赖门：`lake.batch.dependencies`（`transform←ingest`、`quality←transform`）在提交时查同逻辑日、同 run-kind 的前置 `batch_runs` 是否 SUCCEEDED，否则 409 `BATCH_NOT_READY`；只防「绕过调度器直接 curl」，不替代 DAG。就绪门：`readiness` 作业把上游就绪信号写 `ops.data_readiness`，DAG 用 `PythonSensor` 轮询 `GET /api/batch/readiness/{job}` 等待（503 不立刻判死） |
| **quota** | 查询配额：全局并发上限用 Postgres `lake_batch.query_counters` 分片原子计数（`query_leases` 只做崩溃回收），单账号滑动窗口用 `query_windows` 一秒桶，超限返回 429 |
| **CoW（copy-on-write）** | 默认写入模式（`platform.write-mode=copy-on-write`）；Trino 读 MoR 表跨引擎静默出错风险下，CoW 是更安全默认 |
| **epoch 毫秒** | 时间的权威表示；`spark.sql.session.timeZone=UTC` 钉死，不依赖会话时区 |
| **隐藏分区（days(event_time)）** | ODS/DWD 分区按事件时间路由，上游 `dt=` 目录只影响读取范围 |
| **身份分区（source_dt / dt）** | 挂在 `days(event_time)` 之外的第二个分区字段：`bronze_orders.source_dt`（投递日，查"某天投进来的量"、KPI 按到达聚合）、`silver_orders.dt`（业务日，月历按月汇总、gold 重建按日过滤）。与 `days(event_time)` 一对一，分区数不增长；`ADD PARTITION FIELD` 只改元数据、不动历史文件（历史 spec 由 `maintain` 的 `rewrite_data_files` 逐步收敛） |
| **视图（MATRIX / CALENDAR）** | `POST /api/pipeline/calendar` 的渲染方式：矩阵（近 14 天逐日逐层）与月历（整月网格）。月历是同一份 `days[]` 的重排、不额外查库；省略时服务端按角色取默认（`BATCH`/`OPS` → 矩阵，`QUERY`/`ANALYST`/`AUDITOR` → 月历） |
| **语义层** | 指标口径单一源 `platform-common` 的 `SemanticCatalog`；调用方选指标 + 白名单维度，服务端生成 SQL（双方言） |
| **SSE / 流式推送** | 查询结果、作业跟踪长连接推送（`meta` → `rows` → `done`），不轮询 |
| **状态库** | Postgres（默认）承担运行状态、配额、审计原文保险箱；`BatchHistoryService` 兜底湖表归档 |
| **SqlGuard** | 只读守卫：默认放行 select/with/show/describe/desc/explain，看穿 EXPLAIN ANALYZE 内层，单语句白名单 |
| **小文件治理** | `rewrite_data_files` / `rewrite_manifests` / `expire_snapshots`（`maintain` job 用） |
| **资产目录** | `platform-common` 的 `GovernanceCatalog`：每张湖表的 owner / 业务域 / 分层 / 敏感级别 / 保留天数 / 新鲜度 SLA，Java 常量单一事实源，单测守卫 |
| **敏感级别** | L1 公开 → L4 受限（`Sensitivity` 枚举）；页面按级别给徽标着色 |
| **新鲜度 SLA** | 一张表允许的最大更新间隔（小时）；用 Iceberg 最近快照提交时间判定 OK / WARN(2×SLA 内) / BREACH / UNKNOWN |
| **治理资产** | `/api/governance/assets` 的一行：`GovernanceCatalog` ∪ `information_schema` ∪ Iceberg 指标；未登记的表也会显示出来 |
| **质量检查** | `quality` 作业的 12 项检查：bronze 重复率（WARN 观测）、银层唯一性/非空/金额范围、金层退款率/净收入一致性/相邻天行数波动，以及跨层对账（bronze↔silver 去重键行数、silver↔gold 金额）、域完整性（status / category+currency）、单商户占比突变；SQL 在 `sql/quality/`，阈值只在 `QualityChecks` |
| **检查口径范围（scope）** | `QualityScope`：`DAY` 逐日逐日检，`FULL_TABLE` 只跑一次（`logical_date=NULL`，如相邻天行数波动）；读侧（趋势/指标）也按它选区 |
| **检查级别** | ERROR 失败即作业 FAILED；WARN 只记录不阻断（行数波动、重复率、品类/币种值域、分布异常用 WARN） |
| **dq_results** | `ops.dq_results`：一行一次检查，`run_id` 与 `ops.batch_runs` 对齐，`snapshot_id` 定位被检查表的最近快照，observed > threshold 即失败 |
| **注入故障** | `--inject-faults`：quality 作业演示开关，往 silver 写两条重复订单号 + 一条负金额（`dt` 与 `event_time` 都落在昨天）；`--inject-missing-rows <n>` 按 `event_time` 删 silver 昨天的 n 行，验对账阻断 |
| **血缘声明** | 写在 `sql/transform/*.sql` 头部注释里的 `@lineage table/column`，由 `LineageParser` 解析，`LineageCatalogTest` 防漂移 |
| **写入级血缘** | `ops.lineage_runs`：每次作业写表后记 `run_id → table → snapshot_id`；靠快照映射拿版本级血缘，不动业务表结构 |
| **保留治理** | `retention` 作业按 `GovernanceCatalog.retentionDays` 删旧分区，默认 dry-run；`--execute` 才真删，`--retention-days` 可覆盖天数；同一作业按 `checked_ms` 清理 `ops.data_readiness` 的 `INVENTORY` 行（默认 30 天，`platform.pipeline.readiness-retention-days` 可改） |
| **保留审计** | `ops.retention_audit`：保留作业每表执行前后各一条 `retention.start/done`，dry-run 同样留痕 |

> 词条会迭代：新增设计决策的同时补充术语。
