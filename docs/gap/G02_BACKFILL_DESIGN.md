# G02_BACKFILL_DESIGN：回填与日常的数据层隔离

> 配套 [G02_DESIGN.md](G02_DESIGN.md) §3.6。状态：方案已实现（PR1–PR4，2026-12-11）；PR5 文档同步同日完成。
> 本文定义方案、参数契约和验收口径；代码按 §9 的 PR 拆分落地，实测结论回填到本文（如静态分区覆盖的 spike）。

## 1. 结论

把 `logical_date` 从「运行记录的归因字段」变成「数据读写的范围谓词」，再用一把管道级租约把同一批
表上的 daily 与 backfill 串行化。按依赖顺序是三件事：

1. `transform` 的 silver MERGE 与 gold 分区重算按逻辑日收窄；
2. `quality` 的检查按逻辑日收窄，并对「空日」显式失败；
3. 同一管道上的读写作业（`init` / `ingest` / `transform` / `quality` / `maintain` / `evolve` /
   `retention`）在服务端用租约互斥，daily 与 backfill 不能同时读写同一批表。

第 1、2 步让「重算一天」成为可表达的语义；第 3 步解决即使范围正确也会出现的丢更新。只做前两步时，
回填与日常仍可能互相覆盖，不能宣称隔离完成。

## 2. 现状：逻辑日只进了运行记录

服务端和 CLI 的管道其实已经通了，缺的是作业侧读取：

| 已有能力 | 代码锚点 |
|---|---|
| 运行记录带 `logical_date` / `run_kind` / `run_seq` | `JdbcRunStateStore.java:74` |
| 服务端把逻辑日/运行类型注入子进程环境变量 | `BatchJobService.java:82-85`、`LocalProcessJobExecutor.java:69-76`、`KubernetesJobExecutor.java:713-720` |
| 回填模式下 `BatchApp` 给**所有**作业补 `--logical-date`（日常模式只有 `readiness` 会拿到，条件是 `backfill \|\| readiness`） | `BatchApp.java:147-166`（判断在 `:157`） |
| `ingest` 只读 `dt=<逻辑日>/`，并用 `run_id` 先删后写 | `IngestJob.java:86-110`、`120-126`、`299-323` |
| `readiness` 强制要求逻辑日 | `ReadinessJob.java:68-72` |

没跟上的三处：

| 作业 | 现在 | 后果 |
|---|---|---|
| `transform` | 只读 `--days`（`TransformJob.java:38`）；silver MERGE 扫最近 N 天（`bronze_to_silver.sql:26-28`）；gold 是**全表**动态分区覆盖（`TransformJob.java:52`、`silver_to_gold.sql:19-33`） | 回填一天会重算最近 N 天的 silver，并重写 gold 全部分区；逻辑日只进运行记录，不进数据 |
| `quality` | 完全忽略 `--logical-date`（`QualityJob.java:42-83`） | 回填期间巡检看到的是混合口径，可能因别的日期的问题误判这一天 |
| 并发 | 只有 `max-concurrent-backfill` 资源闸门（`JdbcRunStateStore.java:685-694`） | daily 与 backfill 可同时写同一批 Iceberg 表 |

并发为什么是正确性问题，而不只是资源问题：

1. daily `transform` 读到 silver 快照 S0；
2. backfill `transform` 修正逻辑日 D 的 silver 并提交；
3. daily 继续用 S0 算出 gold 并提交全表覆盖，把 D 的修正又盖回旧值。

两次写入落在**不同表**（silver 与 gold），Iceberg 的乐观并发检测不到这次「读旧写新」，所以不会报
`CommitFailed`。必须由服务端串行化。

`--days` 是读取窗口，不是水位线，也不是逻辑日；这一点沿用 G01 的口径，回填不能复用它。

## 3. 语义：一个逻辑日指什么

### 3.1 定义

- `D` = `logical_date` = 落地区分区名 `dt=D` = 业务日期（UTC）。
- 时间窗口是半开区间 `[D 00:00:00, D+1 00:00:00)`，用 timestamp 字面量表达，不用 `BETWEEN`。
- `silver.dt = CAST(event_time AS DATE)`（`bronze_to_silver.sql:23`），`gold` 按 `dt` 分区
  （`30_gold_daily_revenue.sql:14`），`silver` 按 `days(event_time)` 分区（`20_silver_orders.sql:16`）。
- Spark 会话时区由 `platform.spark.timezone` 控制，默认 UTC（`PlatformConfig.java:183`）。本文的
  全部日期语义都建立在 UTC 上；改时区配置就等于改契约，必须同步改这里和 `../ARCHITECTURE.md`。

### 3.2 「只重算一天」逐层定义

| 层 | 范围键 | 读什么 | 写什么 | 幂等 |
|---|---|---|---|---|
| `ingest` | 落地区 `dt=D` | 只读该日目录 | bronze 追加；同 `run_id` 先删后写 | 是 |
| `transform` silver | `event_time ∈ [D, D+1)` | bronze 该日事件 | MERGE upsert 到 silver | 是 |
| `transform` gold | `dt=D` | silver 该日 | 覆盖 gold 的 `dt=D` 分区 | 是 |
| `quality` | 同上 | 该日（个别检查例外，见 4.4） | `ops.dq_results` 追加 | 追加，不要求幂等 |
| `readiness` | 落地区 `dt=D` | 该日目录 | `ops.data_readiness` 追加 | 时间序列 |

### 3.3 迟到数据：范围键选 `event_time` 而不是落地 `dt`

落地区 `dt=D` 里可能有 `event_time` 属于其他日期的迟到/早到事件（上游按到达批次落盘，我们按业务时间
分区）。两种范围键：

| 方案 | 做法 | 优点 | 代价 |
|---|---|---|---|
| A（本期采用） | silver/bronze 检查按 `event_time` 的日期收窄 | 与 silver 分区键一致，能分区裁剪；配合 §4.2 的 target 侧条件后不碰其他日期的 silver 行 | 落地区 D 里 `event_time≠D` 的修正不会在这次回填里进 silver；如果它还在日常 `--days` 窗口内，会被日常链路吸收 |
| B（后续可选） | transform 按「本次 ingest 回填批次写进 bronze 的 `run_id`」收窄 | 覆盖迟到数据的重述 | 需要把 ingest 的 `run_id` 传给下游作业（DAG 级共享回填键或 `--upstream-run-id`），是跨作业契约变更 |

本期选 A：回填的语义是「重算业务日 D」，不是「重放落地批次 D」。B 需要单独设计，不在本方案里偷偷做。

## 4. 逐层改法

### 4.1 `ingest`：不改

现有行为已经满足回填语义：`--backfill` 必须带 `--logical-date`（`IngestJob.java:86-100`），只读该日
目录，同一 `run_id` 先删后写，并校验回填键没有跨日复用（`IngestJob.java:299-323`）。

补一句文档口径：回填 `run_id` 是按作业编的（`lake-backfill-<job>-<date>`），所以 ingest 与 transform
拿不到同一个批次 ID；这也是 §3.3 方案 B 需要新参数的原因。

### 4.2 `transform`：silver

**参数**（`TransformJob.java:34-52`）：

- 解析 `--logical-date`，格式 `YYYY-MM-DD`，错误消息沿用 `IngestJob.java:94-97` 的风格；
- 逻辑日与显式 `--days` 互斥：同时出现直接报错（`args.has("days")` 能区分显式传入和默认值），不静默忽略；
- 逻辑日不存在时保持今天的行为（最近 N 天 MERGE + gold 全量重算）。

**SQL**（`TransformSql.java:25`、`bronze_to_silver.sql:26-28`）：

- 保留 `mergeBronzeIntoSilver(config, days)` 给日常；
- 新增 `mergeBronzeIntoSilver(config, LogicalDateRange)` 重载，模板加一个 `${event_time_filter}` 变量，
  日常渲染成原来的 `event_time >= CURRENT_DATE() - INTERVAL ${days} DAYS`，回填渲染成：

```sql
event_time >= TIMESTAMP '2026-12-01 00:00:00'
AND event_time <  TIMESTAMP '2026-12-02 00:00:00'
```

用 `event_time` 而不是 `dt = DATE '...'`：`dt` 是普通列、不参与分区（不是 generated column，MERGE 里还要
显式写它，`:40`），Iceberg 无法据此裁剪；`event_time` 是 `days(event_time)` 分区键，范围谓词能直接裁到当天分区。

**去重范围**：`ROW_NUMBER() ... PARTITION BY order_id`（`bronze_to_silver.sql:26`）仍留在过滤后的子查询里，
即只在当天事件内取最新。这是有意的取舍：收敛性稍弱（某订单最新事件在 D+1 时，回填 D 不会把它纠正到最新），
但回填的职责是重算 D，收敛交给日常的滚动窗口。

**目标侧还要加一道条件**。`ON t.order_id = s.order_id`（`bronze_to_silver.sql:31`）没有任何 target 分区条件，
所以只收窄 source 并不等于隔离：

- MATCHED 分支会把 silver 里 `dt=D-1` 的同一订单更新成 `dt=D`（`dt = s.dt`，`:40`），Iceberg 下等于把该行
  从旧分区搬到 D 分区，而 gold 的 D-1 不会重算；
- NOT MATCHED 分支不会插入 `dt≠D` 的行：`s.dt = CAST(event_time AS DATE)`（`:23`），source 已按
  `[D, D+1)` 过滤，插入的 dt 必然是 D。

回填模式的 MATCHED 条件因此写成：

```sql
WHEN MATCHED AND t.dt = DATE '2026-12-01' AND s.event_time > t.event_time THEN UPDATE ...
```

`t.dt` 不满足时该行不匹配任何 WHEN 分支，MERGE 保持原样。代价是：某订单的 silver 行在 D-1、而 D 有更新的
事件时，这次回填不应用它；日常滚动窗口下次会处理（前提是还在 N 天内），且日常会全量重算 gold。
替代方案是接受跨日搬行、同时重算「受影响 dt 集合」的 gold，并在日志里报出 `dt≠D` 的影响行数；本期不做，
因为它把回填范围又扩回去了。

已知限制（本次不改）：同一 `event_time` 的修正（金额改了、时间没变）不会被 MERGE 应用；这需要单独的
变更键/版本列，不在回填隔离范围内。

**日志**：`[transform] silver 逻辑日=D: x -> y 行`，方便与运行记录对照。

### 4.3 `transform`：gold

**SQL**（`TransformSql.rebuildGold`、`silver_to_gold.sql`）：

- 模板用 `${gold_partition}` / `${gold_columns}` / `${gold_select}` / `${gold_filter}` 四个变量；
- 日常：`${gold_partition}` 为空，保持原来的动态分区覆盖与过滤条件，行为逐字节不变；
- 回填：`INSERT OVERWRITE ${gold_table} PARTITION (dt = DATE 'D') ...`，目标分区写在语句里，
  不再依赖 `spark.sql.sources.partitionOverwriteMode=dynamic` 这个会话开关；静态覆盖时
  SELECT 与列清单都不能带分区列 `dt`，所以 `${gold_columns}` / `${gold_select}` 用不含 `dt` 的版本；
- 回填过滤只保留 `event_time >= TIMESTAMP 'D 00:00:00' AND event_time < TIMESTAMP 'D+1 00:00:00'
  AND status <> 'CANCELLED'`：`dt` 已由分区规格固定，无需再作为谓词。这也让
  `QualityJob.injectFaults` 造出的 `dt ≠ date(event_time)` 脏行按实际事件时间参与当日重算。

**分区覆盖语义**：`IcebergPartitionOverwriteSpikeTest`（Spark 4.1 + Iceberg 1.11）已实测锁定三点：
静态分区语法可用；非空结果只替换 D 分区，其他分区不动；**空结果不会删分区**。因此非空日走单条原子语句，
不需要 `DELETE`。

**空日**：如果 silver 在 D 没有有效行，静态覆盖也会保留旧的 gold 分区，必须显式删掉：

```text
if count(silver where event_time ∈ [D, D+1) AND status <> 'CANCELLED') == 0:
    DELETE FROM gold WHERE dt = DATE 'D'
else:
    INSERT OVERWRITE ... PARTITION (dt = DATE 'D') ...
```

两条语句不是原子的，但持有 §5 的管道租约、且失败会重跑；中间态不是「D 分区短暂为空」，而是外部读会看到
D 分区缺失，看板会有可见跳变。DELETE 放在**单独的模板** `delete_gold_day.sql` 并提供单独的
`TransformSql.deleteGoldDay` 方法：`TransformSql.one()` 要求模板切分后恰好一条语句，不能把 DELETE 塞进
`silver_to_gold.sql`；模板已登记进 `SqlResources` 与 `SqlResourcesTest`。

`buyer_cnt` 是 `(dt, 商户, 品类)` 粒度的去重用户数（`silver_to_gold.sql:24-25`），单日重算与全量重算
结果完全一致，不需要跨日状态。

`updated_at` 会被刷成 `CURRENT_TIMESTAMP()`（`silver_to_gold.sql:30`）：回填会给老日期写新时间戳，
下游如果拿 `updated_at` 当增量水位，会把回填误当成新数据。下游必须按 `dt` 抽取，这条要写进文档。

### 4.4 `quality`

**参数**（`QualityJob.java:42-83`）：解析 `--logical-date`，并新增 `--allow-empty-day`（默认关闭）。

**SQL**（`QualitySql.java`、`sql/quality/*.sql`）：`QualitySql.render(check, config)` 保留，新增带范围的重载；
范围为空时渲染结果与今天逐字节一致（由单测守住）。逐检查项的范围：

| 检查 | 级别 | 回填范围 | 理由 |
|---|---|---|---|
| `bronze_duplicate_rate` | WARN | `event_time ∈ [D, D+1)` | 与 silver 同范围键；bronze 按 `days(event_time)` 分区 |
| `silver_unique` | ERROR | `order_id` 被 D 触达（半连接） | **不能**只按 `dt=D` 过滤：跨日重复恰好是该检查要抓的错 |
| `silver_not_null` | ERROR | `event_time ∈ [D, D+1)` | 分区裁剪 |
| `silver_amount_range` | ERROR | `event_time ∈ [D, D+1)` | 同上 |
| `gold_refund_rate` | ERROR | `dt=D` | gold 按 dt 分区 |
| `gold_net_revenue` | ERROR | `dt=D` | 同上 |
| `gold_row_count` | WARN | 回填模式跳过（observed=0，detail 注明） | 原检查比较相邻天；单日回填时邻日可能还没写，改中位数又会引入「基线为 0」的新坑，WARN 项不值得 |

> 2026-12 补注（G07）：跳过证据行保留（`observed=0, logical_date=D`），但读侧按注册表的
> `QualityScope` 选区——FULL_TABLE 项只认 `logical_date IS NULL` 的行，所以它不会进 gauge、
> 不会进趋势，也不会被当成「那一天 PASS」。详见 [G07_DESIGN.md](G07_DESIGN.md) §3.2.2。

`bronze_duplicate_rate` 收窄后，指标语义从「整表累计重复率」变成「当日重复率」，0.2 的阈值没有重新标定，
PR3 要在注释里注明它仍是占位值。

**`detail` 子查询必须与 `observed` 同范围**：`02_silver_not_null.sql` / `03_silver_amount_range.sql` /
`04_gold_refund_rate.sql` / `05_gold_net_revenue.sql` 各自还带一个返回证据的 `detail` 子查询，只给
`observed` 加日期谓词会出现「数字是当日的、证据列的是其他日期的单号」。`silver_unique` 两处都要用同一个
半连接范围。单测除了断言谓词落在正确的表/列上，还要断言 `detail` 只包含范围内的行。

**空日守卫**：范围模式下，如果 silver 在 D 的行数为 0，所有检查都会「0 行 → 通过」，这是假绿。
除 `--allow-empty-day` 外，直接抛 `BlockingJobException("逻辑日 D 无数据")`。判空用与 silver 检查**相同的
`event_time` 半开区间**，不能用 `dt = D`——`injectFaults` 那种 `dt=D-1` 但 `event_time` 落在 D 的行会让守卫
误报「无数据」。另外：silver 有非 CANCELLED 行、但 gold 的 D 分区为空，说明 transform 没跑或失败，也判 BLOCKING。

**结果记录**：给 `ops.dq_results` 加 `logical_date DATE`（NULL = 全表口径）。它是追加表，没有历史回填压力，
现在加比事后补迁移便宜。要同步：`50_ops_dq_results.sql`、
`sql/migrate/V8__ops_dq_results_add_logical_date.sql`、`Migrations`、`SqlResources`、`SqlResourcesTest`、
`QualityJob.write` 的 schema。把日期塞进 `detail` 前缀无法索引/聚合，治理页还得解析字符串，不建议。
`snapshot_id` 仍是来源表的最近快照，它包含其他日期，属已知限制。

### 4.5 `show`（可选，低优先级）

只读巡检加可选 `--logical-date` 过滤抽样。它不影响隔离正确性，放在最后。

### 4.6 参数透传：服务端不用再改

- `BatchApp.applyRunContext` 已经给回填模式的所有作业补 `--logical-date`（`BatchApp.java:147-166`），
  只补一次、CLI 显式传值优先；
- 不要在 `application.yml:116` 的命令模板里再写 `--logical-date`，否则会和注入参数打架；
- `ingest` 在日常模式仍拒绝该参数（`IngestJob.java:98-100`）；`transform` / `quality` 两种模式都接受，
  便于人工重扫；
- `bin/scheduled-batch.sh --date` 已经通过 `X-Logical-Date` 头把日期传给服务端（`bin/scheduled-batch.sh:85-107`），
  不需要改。

## 5. 并发：管道级租约

### 5.1 为什么不能只靠 Iceberg 乐观并发

见 §2 的三步时间线。Iceberg 只能检测同一张表上的冲突提交，检测不到「A 表读旧、B 表写新」造成的
丢更新。互斥必须在服务端，且覆盖整个作业生命周期，而不是提交请求那一小段。

### 5.2 为什么现有的 `DbLocks` 不够

`DbLocks` 是**事务级**锁（`DbLocks.java`）：`SELECT ... FOR UPDATE` 拿到的行锁在事务 commit/rollback 时释放。
批作业是跑几十分钟的子进程，派发事务早就结束了，不能把作业生命周期挂在数据库事务上。需要的是跨进程、
按运行是否还活着判定、可在持有者失联后自愈接管的**租约**。

### 5.3 数据模型：锁表只记归属，不引入第二套 TTL

新增状态库 DDL `../../lake-service/src/main/resources/sql/state/46_batch_pipeline_locks.sql`，并在
`StateDbDdl` / `StateDbTables`（`PIPELINE_LOCKS = "lake_batch.batch_pipeline_locks"`）登记：

```sql
CREATE TABLE IF NOT EXISTS lake_batch.batch_pipeline_locks (
  lock_key     VARCHAR(64) PRIMARY KEY,
  owner_run_id VARCHAR(64),
  acquired_ms  BIGINT,
  updated_ms   BIGINT
);
```

表名带 `pipeline` 不带 `job`：键是管道（`orders`）而不是作业名（见 §5.6）。叫 `batch_job_locks` 会让后来人
照着名字加「每个作业一把锁」的用法，而那正好是本方案否决的粒度。

行按管道预置（`init` 时 `INSERT ... ON CONFLICT DO NOTHING`，H2 用 savepoint 包一次，做法同
`DbLocks.insert`）。`owner_run_id` 为空表示空闲。

**为什么不加 `expires_ms`**：运行记录本身已有 `heartbeat_ms`（`JdbcRunStateStore.java:74`），
再维护一套租约 TTL 就有两个时钟。心跳失败现在只 `log.warn`，状态库慢一轮就可能让租约在作业仍活着时过期、
被另一个运行接管，正好制造本方案要消灭的双写。因此**租约是否可获取只看一件事**：

```text
owner_run_id IS NULL
```

`batch_runs` 的 `heartbeat_ms` / 状态只用于 `stale()` 查询**发现待收割候选**，不能作为放锁依据：
终态（尤其是 `markLost` 写的 FAILED）并不证明子进程 / Pod 已停。不变式是
「`owner_run_id` 非空 = 尚未确认写者停止」，放锁只能由确认过停止的路径执行。

`stale-after-seconds=120`、心跳 15s（`application.yml:158-159`），启动守卫已经保证
`staleAfter > 2 × heartbeat`、`reconcile < staleAfter`（`BatchJobService.java:122-129`），直接复用。
续期就是原有心跳，没有新的续期路径。

谓词里的 `now` 用应用侧 `Instant.now()` 绑参数，与现有 `heartbeat` 一致（`JdbcRunStateStore.java:513-530`）；
不要在 SQL 里混用数据库 `CURRENT_TIMESTAMP`，两套时钟会让「同一条运行是否过期」在不同实例上判得不一样。
跨实例时钟漂移必须远小于 `staleAfter`（现 120s，按 NTP 同步即可），不为此再加一层守卫。

### 5.4 获取 / 校验 / 释放 / 接管

| 阶段 | 位置 | 做法 |
|---|---|---|
| 获取 | 认领事务内（`JdbcRunStateStore.claimNextIfSlotAvailable`） | 认领到候选 run 后，条件 `UPDATE ... SET owner_run_id=? WHERE lock_key=? AND owner_run_id IS NULL`；受影响行数为 0 就 `setRollbackOnly()` 并返回 null，沿现有「候选被别人抢走」的分支回滚名额计数，下一轮再试。补锁行用 savepoint 包住，重复键不能让整个认领事务失败 |
| 校验 | 服务端心跳/对账循环 | 对本实例持有的每个 RUNNING run 查 `owner_run_id`；不是自己就中止执行器（本地杀子进程 / k8s 删 Job），停不掉就至少标失败告警，不能只记审计 |
| 释放 | 只由**已确认写者停止**的路径执行：`finish`（作业自己写终态）、`adoptTerminal`（湖表终态）、收割器确认 `cancel` 成功后 | 与状态更新同一个 JDBC 事务：`UPDATE ... SET owner_run_id=NULL WHERE owner_run_id=?`。`markLost` / `requeue` 不释放——它们只说明状态库没收到终态，不证明执行器已停 |
| 接管 | 收割器 `cancel` 返回 true 后 | 记审计 `batch.lease_taken`（旧 owner）+ 指标；正常获取记 `batch.lease_acquired`。旧 owner 已是终态但 owner 仍非空时，说明停止未确认，必须先走下面的「先杀后抢」 |

**抢占前置（先杀后抢）**：上表「接管」一行的「旧 owner 已是终态」不构成保护——终态恰恰是允许接管的输入
条件，而旧执行器可能还在写（k8s Pod 不会因为状态库改了状态就停）。真正的顺序是：判定旧运行失联 →
用 `findHandle(runId)`（`JdbcRunStateStore.java:726`）拿到 handle → 终止执行器（本地杀子进程 / k8s 删 Job）→
确认停止 → 才允许条件 UPDATE 抢锁。只按 `heartbeat_ms` 过期就接管，等于把双写窗口从「无限」缩到「删 Pod
那几秒」，不是零。`cancel` 返回 false 或抛异常时**保持 owner 不放锁**，记 `batch.lease_quarantined`
等人工处理——这就是严格互斥的代价：停不掉就阻塞，而不是静默放锁。k8s `cancel` 返回 true 只代表删除请求已受理
（`KubernetesJobExecutor:525-540`），严格口径还要等 Job/Pod 真正消失；在做到之前，§10 明确写为秒级近似。

**人工放锁**：卡在 `quarantine` 的租约，审计 `batch.lease_quarantined` 对同一个 `(lock_key, owner)` 只记一次，
之后每轮只继续重试 `cancel`（秒级一轮，不刷审计表）。确认旧子进程 / Job 确实不存在后，执行一次条件 UPDATE：

```sql
UPDATE lake_batch.batch_pipeline_locks
   SET owner_run_id = NULL, updated_ms = :now
 WHERE lock_key = 'orders' AND owner_run_id = '<run_id>';
```

带 `owner_run_id` 条件是为了不误清别人刚抢到的锁。**不要无条件清空该列**——它是唯一挡住双写的判据。
同理，`markLost` 之后被 `requeue` 的那条记录会停在 QUEUED：租约还是它的，派发会跳过该管道，
必须先把上面这条 UPDATE 执行掉，重试才会被认领。

**原子性的来源要写对**：`claimNextIfSlotAvailable` 只调了 `DbLocks.setLockTimeout`
（`JdbcRunStateStore.java:665`），并没有 `DbLocks.lock(conn, DISPATCH)`；`DISPATCH` 常量只在
`DbLocks.ensure` 里建行（`:217`），全仓没有真正的加锁点。跨实例认领的串行来自 `TAKE_RUNNING` 的条件更新和
候选 SQL 的 `FOR UPDATE SKIP LOCKED`（`JdbcRunStateStore.java:156-172`、`:666-679`）。租约同理：保证只能
来自条件 UPDATE 的受影响行数，不能把「事务天然串行」当理由。

认领顺序已经有「日常优先、回填其次、同级先进先出」（`JdbcRunStateStore.java:155-159`），加租约不改变这一点。
回填可能被日常长期压后，这是可接受的资源策略；需要时再改权重。

### 5.5 冲突行为

- 提交仍然成功，返回 `QUEUED`，不返回 409：排队是正常状态，不该让调度器把「另一条链在跑」当成提交失败；
- 派发循环跳过被锁的管道，页面显示排队中；
- 幂等重复提交仍返回已有运行记录；
- `max-concurrent-backfill`（`JdbcRunStateStore.java:685-694`）继续是资源闸门，不是隔离手段；文档和
  README 不要把它当隔离卖。

### 5.6 锁粒度：按管道，不按作业名

`lock_key = 作业名` 挡不住「ingest 写 bronze D」×「daily transform 读 bronze D」：`IngestJob` 的回填是
`DELETE FROM bronze WHERE run_id=?` 再 `INSERT`（`IngestJob.java:120-131`），两次提交，删后写前有真实的
空窗；daily transform 此刻读到「空 D」，全量 gold 重算会把 D 算成 0 行/缺组。同理，日常 quality 在回填期间
也会读到混合口径。

所以锁键按**管道**：`orders`。映射放在 `LakeJobs.lockKeyOf(job)`（默认作业名，orders 链共用 `orders`）：

- 取 `orders` 锁：`init`、`ingest`、`transform`、`quality`、`maintain`、`evolve`、`retention`、`all`；
- 不取锁：`readiness`（只读落地区）、`show` / `verify-sql`（只读）、`fixture-source`（CLI 夹具，不写湖表）。

`quality` 也进锁：它不写业务表，但判据依赖业务表自洽，回填期间读混合口径会误判。orders 链本来就是串行
DAG，并发度损失几乎为零；`maintain` 建议继续放在与日常错开的时段。将来有第二条管道时，一个作业可以声明
多个键，`all` 按固定顺序获取避免死锁。

单管道时被锁的候选就是队头，认领失败返回 null 等价于跳过；多管道时认领要在同一事务里跳过被锁候选继续取
下一个（`FOR UPDATE SKIP LOCKED` + 循环），否则会队头阻塞。

管道的互斥解决了窗口，但 bronze 的删写仍是两次提交；后续可以把删除+写入合成单次 MERGE（或先写新行、
再按更早的 `ingest_time` 删旧行）进一步消除窗口。

**直接跑 CLI 绕过租约**：`../../bin/dev-batch.sh` 不经过服务端，租约只约束服务端派发的运行。写入作业只能在
确定没有服务实例调度时这样跑；这条要写进 §7 和 README。

### 5.7 被否决的方案

| 方案 | 否决理由 |
|---|---|
| Airflow pool 设成 1 | 只约束 Airflow；curl / DolphinScheduler / 另一套 DAG 都绕得过去，正确性不能放在调度器 |
| 只靠 Iceberg 乐观并发 | 跨表读旧写新检测不到（§5.1） |
| `pg_advisory_lock` | 单测跑 H2；会话锁要人工清理，也不能按运行是否还活着自动判定 |
| 复用 `DbLocks` 的事务锁 | 作业生命周期远长于事务，见 §5.2 |

## 6. 失败恢复与幂等

| 崩溃点 | 重跑同一逻辑日 D | 依据 |
|---|---|---|
| ingest 提交后、transform 前 | 安全：同 `run_id` 先删后写 | `IngestJob.java:120-126` |
| silver 提交后、gold 前 | 安全：MERGE 幂等；gold 由 silver 重算 | `bronze_to_silver.sql` upsert |
| gold 覆盖中途 | Iceberg 原子提交，看到旧分区或新分区，不会半写 | Iceberg snapshot |
| gold 后、quality 前 | 安全：重跑 quality；`dq_results` 会多一行同 `run_id` 的证据 | 追加写 |
| 服务崩溃、作业仍 RUNNING | 心跳超时 → 对账落终态；租约按 `heartbeat_ms` 判失效后可被接管 | `JdbcRunStateStore` 对账 + §5.3/5.4 |
| 租约丢失（owner 被改） | 校验循环中止执行器，运行记 `FAILED(MANUAL)`；不能继续双写 | §5.4 |

## 7. 参数契约

| 场景 | `--logical-date` | `--days` | 行为 |
|---|---|---|---|
| 日常 `transform`（服务/CLI） | 不传 | 默认 7 | 现状：近 N 天 MERGE + gold 全量重算 |
| 回填 `transform` | 必填（服务注入） | 禁止同时显式传（报错） | silver 只 MERGE D；gold 只覆盖 D |
| 手工重扫 `transform` | 可选 | 与逻辑日互斥（同时传报错） | 同回填的收窄行为 |
| 日常 `ingest` | 禁止（现有校验） | 读取窗口 | 现状 |
| 回填 `ingest` | 必填 | 忽略 | 只读 `dt=D` |
| 日常 `quality` | 不传 | — | 现状：全表 |
| 回填 `quality` | 必填 | — | 按日收窄 + 空日守卫 |
| `readiness` | 必填（现有校验） | — | 现状 |

校验规则：

- 只接受 `YYYY-MM-DD`，用 `LocalDate.parse`，错误消息中文；
- 已实现：拒绝晚于今天（UTC）的日期；真要预跑未来日期需单独评审放开；
- 不新增参数名：沿用 `--logical-date`；
- API 用 `LogicalDateRange(start, endExclusive)`（单日 = `[D, D+1)`），与 §3.1 的半开区间措辞对齐；
  **当前构造器强制单日**：silver 的 target 守卫与 gold 的静态分区覆盖都只支持一天，多日区间会被直接拒绝，
  避免「类型是区间、SQL 却是单日」的静默错。将来开放 `--dt-range START:END` 时，应在 CLI 层按日循环
  生成多个单日区间（gold 必须逐分区覆盖，一次 BETWEEN 不能正确处理空日），不能把一个多日区间传下来。
  `LogicalDateRange` 是领域名词，按 NAMING §1 的「都不是」分支不加后缀。

示例：

```bash
bin/dev-batch.sh --job transform --logical-date 2026-12-01

bin/scheduled-batch.sh --job transform --date 2026-12-01 --kind backfill --wait
```

> 直接跑 `../../bin/dev-batch.sh` 不经过服务端租约，写入作业只能在确定没有服务实例调度时使用（见 §5.6）。

## 8. 验收与测试

### 8.1 单测（`platform-common`）

- `TransformSql`：两种渲染都包含显式列清单与 lineage 注释；回填谓词是半开区间；非法日期报错；
- `QualitySql`：范围为空时与现状输出一致；每个检查项的日期谓词落在正确的表/列上；
- `SqlResourcesTest` 继续守住「不许 `*`、不许位置匹配」。

### 8.2 集成测试（`spark-batch`，扩展现有 `IcebergLocalRoundTripTest`）

现有可复用的用例锚点：回填幂等 `:238`、同一夹具重投 `:222`、回填键跨日 `:288`、入湖回填 `:186`。

新增：

1. 造 D 与 D+1 两天数据，跑一次全量 transform 作为基线；
2. 改 D 的 bronze（重投修正后的夹具或删掉重入），跑 `transform --logical-date D`；
3. 断言：gold 的 D+1 分区逐行不变；silver 中 `dt=D+1` 的行不变；gold 的 D 分区等于全量重算的 D 分区；
4. 造一个三层都为空的 D（连 bronze 的 D 一起清，否则 MERGE 会从 bronze 重新插回 silver），再跑范围
   transform，断言 gold 的 D 分区被删除；
5. 同一逻辑日重跑两次，silver/gold 行数一致（幂等）；
6. 回填 D 之后紧接着跑一次**不带逻辑日**的日常 transform，断言 gold 的 D 分区仍等于回填结果
   （日常不能把回填覆盖回去）——这是「隔离成立」的核心断言。

### 8.3 并发（`lake-service`，H2）

- 两个连接：一个获取租约、一个获取失败；释放后可获取；并发获取时恰好一个成功；
- 心跳过期只把租约放进 `stale()` 候选，**只把 `heartbeat_ms` 改旧、未确认执行器停止时不得抢占**；确认停止并释放后才可获取；
- 派发：被锁管道的 QUEUED 运行不被认领，**也不阻塞后面的只读作业**（候选查询取一批并跳过已锁管道）；解锁后下一轮被认领；
- backfill transform 与 daily transform 同时 QUEUED：断言只有一个进 RUNNING，另一个在租约释放后被认领；
- 接管顺序：fake executor 记录调用序列，断言 cancel 早于 release；cancel 返回 false 时既不 release 也不落假终态；
- `finish` / `adoptTerminal` 释放租约；`markLost` 与 `requeue` **不释放**（终态不等于写者已停）。

### 8.4 端到端（`../../bin/smoke.sh` / Airflow 手动）

回填 DAG 跑一天，同时触发日常链：断言同一时刻只有一个 `transform` 处于 RUNNING，且其他日期的 gold 行数/校验和在回填前后不变。

### 8.5 回归

- `bin/test.sh -pl platform-common`
- `bin/test.sh -pl spark-batch`
- `bin/test.sh -pl lake-service`（JDK 21）
- `mvn -B -ntp validate`（命名/格式门禁）
- `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties`

`platform-common/src/test/resources/golden/quality/*.sql` 是各检查项「日常渲染」的全文样本，用来保证
PR3 之后不传逻辑日时 SQL 逐字节不变。有意改模板时用
`GOLDEN_UPDATE=1 bin/test.sh -pl platform-common -Dtest=QualitySqlTest` 重新生成，并把 diff 一起 review。

## 9. PR 拆分

| PR | 范围 | 主要文件 | 测试 |
|---|---|---|---|
| PR1 | silver 按逻辑日收窄 + 区间参数 | `LogicalDateRange`、`TransformJob`、`TransformSql`、`bronze_to_silver.sql` | 单测 + 8.2 第 1/2/3/5/6 条 |
| PR2 | gold 按逻辑日覆盖 + 空日 | `TransformJob`、`TransformSql`、`silver_to_gold.sql`、`delete_gold_day.sql` | 单测 + 8.2 第 3/4 条 + 静态覆盖 spike |
| PR3 | quality 按逻辑日收窄 + 空日守卫 + 结果加日期列 | `QualityJob`、`QualitySql`、`sql/quality/*`、`50_ops_dq_results.sql`、V8 迁移 | 单测 + 范围渲染 |
| PR4 | 管道级租约 | `46_batch_pipeline_locks.sql`、`StateDbDdl`、`StateDbTables.PIPELINE_LOCKS`、`PipelineLeaseStore`、`LakeJobs.lockKeyOf`、`JdbcRunStateStore`、`BatchJobService`、`JobDispatcher` | 8.3 |
| PR5 | 文档与调度说明 | `G02_DESIGN.md`、`scheduler/README.md`、`GLOSSARY.md`、本文 | — |

顺序理由：PR1–3 先让语义正确，PR4 再补并发安全。**PR4 落地前**，回填与日常不要并行：Airflow 的
`lake_backfill` pool 设成 1，且不要与日常链重叠；这是临时操作约束，不是最终隔离方案。

每个 PR 都必须是「不传逻辑日时行为完全不变」，可以单独回滚。

## 10. 风险与未决

| 项 | 风险 | 打算怎么处理 |
|---|---|---|
| 迟到数据范围 | 方案 A 覆盖不到落地区 D 里 `event_time≠D` 的修正 | 文档写明；需要时再做方案 B（共享回填键/上游 run id） |
| 按日 gold 覆盖 | 动态分区覆盖的正确性依赖 `spark.sql.sources.partitionOverwriteMode=dynamic` 会话开关 | 回填已改成静态分区覆盖（`IcebergPartitionOverwriteSpikeTest` 锁住行为）；日常仍走动态覆盖，代码里固定该开关 |
| 租约与 k8s Pod | 服务崩溃后 Pod 可能还活着，心跳过期或被 `markLost` 落终态后仍可能在写 | 按 §5.4 的「先杀后抢」：取 handle → 终止执行器 → 确认停止 → 抢锁；`markLost` / `requeue` 不释放租约，收割器 `cancel` 失败则保持 owner 并记 `batch.lease_quarantined` 等人工处理。k8s `cancel` 返回 true 只是删除请求被受理，Pod 真正消失前仍有秒级双写窗口——这里是**秒级近似，不是严格互斥**；后续可等 Job 删除确认再放锁 |
| UTC 假设 | 非 UTC 业务日会错位 | 契约写明依赖 `platform.spark.timezone=UTC`；改时区必须同步改文档与测试 |
| 日常 gold 全量重算 | 每天重写全部 gold，表大了很贵 | 本方案不动日常；后续可把日常也收窄到最近 N 天，单独评审 |
| 行数波动基线 | 单日回填没有「相邻天」 | 回填模式跳过该 WARN 项；不再改中位数 |
| `all` + 回填 | `all` 在一个进程里跑多个写入作业 | orders 作业共用一把锁，`all` 只取一个键；将来多管道时按固定顺序获取 |
| 同时间戳修正 | MERGE 只认 `event_time` 严格变新 | 已知限制，需要版本列才能解，不在本期 |
| `updated_at` 被回填刷新 | 下游拿它当增量水位会把老日期当新数据 | 文档写明按 `dt` 抽取；不改表 |
| bronze 重复率阈值 | 收窄到当日后语义变了，0.2 没有重标定 | PR3 注明仍是占位值，接真实上游后再定 |
| ingest 删写空窗 | 回填 ingest 的 DELETE 与 INSERT 是两次提交 | 管道锁已覆盖；后续可合成单次 MERGE |
| quality 混合口径 | 回填期间日常 quality 读到半新半旧 | 已纳入同一把管道锁（§5.6） |

## 11. 文档同步

- `G02_DESIGN.md` §3.6：加本文指针，保留缺口表；
- `../../scheduler/README.md`：回填 DAG 的说明从「运行记录层隔离」改为「数据层也按日收窄」，并写清 PR4 前的并发约束；
- `../GLOSSARY.md`：补「逻辑日」「回填隔离」「管道租约」；
- `../NAMING.md`：新增类型按角色命名，例如 `PipelineLease`（领域名词，不加后缀）、`PipelineLeaseStore`
  （存储，实现在 `store/`）、`LogicalDateRange`（领域名词）；不发明 `Manager/Helper/Util/Impl`；
- `application.yml`：不改命令模板。
