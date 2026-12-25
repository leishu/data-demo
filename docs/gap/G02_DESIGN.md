# G02_DESIGN — 编排、依赖与失败恢复的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §3.1「G02」的配套设计稿，回答「怎么实现」。
> 状态：G02.4（运行记录 + 运行语义 + 依赖门）已实现；其余子项仍是设计稿。落地顺序见 §6。
> 2026-12 修订：3.1 的隔离口径从「日期唯一」改为「按作业运行语义决定次数」，见 3.1 与 3.6。
> 2026-12-11：3.6 的数据层隔离已实现（PR1–PR4），细节见 [G02_BACKFILL_DESIGN.md](G02_BACKFILL_DESIGN.md)。

## 1. 结论

G02 不是「在 lake-service 里再写一个调度器」。现有边界——调度器决定「何时跑、依赖谁、重试几次」，
lake-service 负责「一次运行的生命周期」——是正确的。缺口是这条契约没有显式化：

- 逻辑日与运行类型只存在于幂等键字符串 `lake-<job>-<date>` 里，运行记录本身不知道「算哪天」；
- 没有「上游是否到齐」的独立信号，`IngestJob` 把「没到」和「到了但坏」都表现为 FAILED；
- 失败只有 0/1 两档，调度器无法区分「重试有用」和「重试无用」；
- DAG 是线性 `ingest → transform`，没有就绪门、质量门和回填通道；
- 对账能收尸，但缺上限、指标和压测；
- 「一天能跑几次」被写成了日期维度的唯一约束，只读巡检想再看一眼也会被挡（见 3.1）。

### 1.1 职责边界（实现时不要越界）

| 层 | 负责 | 不负责 |
|---|---|---|
| 调度器（Airflow / DolphinScheduler / crontab） | 触发时机、DAG 依赖、重试次数、告警路由、回填编排 | 作业内部状态、并发名额 |
| lake-service | 提交校验、幂等、运行状态机、并发闸门、日志、对账、**发布就绪/依赖/失败分级信号** | 长驻 DAG、cron 循环 |
| 作业进程（spark-batch） | 单次数据处理、schema/质量校验、**用退出码表达失败类别** | 知道上下游是谁 |

服务端可以在提交时做「前置条件校验」（纵深防御），但 DAG 依赖的事实源仍然是调度器。
这样即使有人绕过 Airflow 直接 curl，也不会破坏数据。

## 2. 现状与缺口（代码锚点）

| 子任务 | 已有 | 缺口 |
|---|---|---|
| G02.1 DAG 化 | `../../scheduler/airflow/dag_lakehouse_daily.py`（线性 `ingest → transform`）；`scheduler/README.md` | 无就绪门/质量门；DS 只有串行两任务；回填没有独立 DAG |
| G02.2 就绪信号 | `IngestJob` 缺目录/无文件会失败；`../../bin/scheduled-batch.sh` 能等到终态 | 没有独立发布/查询的就绪信号；失败语义混在一起 |
| G02.3 失败分级 | `QualityJob` ERROR → 作业 FAILED；`../../bin/scheduled-batch.sh` 退出码 0/1/2 | 没有 `RETRYABLE/MANUAL/BLOCKING`；作业失败一律 exit 1（`BatchApp` 重抛异常，JVM 退出码恒为 1） |
| G02.4 回填隔离 | `lake-<job>-<date>` 幂等键；`IngestJob --backfill` + `RunIds.resolveBackfill`；`run_seq` + `RunSemantics`；transform/quality 按逻辑日收窄 + 管道租约 | ~~数据层没按逻辑日收窄~~ 已补（3.6） |
| G02.5 对账 | `RunningRunRegistry` + 心跳 + 60s 对账 + `markLost`/`adoptTerminal` | `reconcile()` 对每条 stale 都查一次 Trino（无上限）；缺指标/压测 |

## 3. 逐项设计

### 3.1 G02.4 回填隔离与「一天跑几次」（先做）

**结论**：把「同一逻辑日能跑几次」从**日期维度**挪到**作业维度**。

初版把 `(job, logical_date, run_kind)` 做成唯一约束，等价于「每类每天一条」。这带来两个问题：

1. **只读作业不能重跑**：`show` 第二次点击命中的是上一次的记录，接口 200、返回旧 runId，
   页面看起来像按钮坏了。用户想要的「上午看一眼、下午再看一眼」被当成重复提交。
2. **`run_kind` 不是独立维度**：backfill 约等于 `logical_date != 今天`，它唯一实际作用是
   给唯一索引多开一个槽位——于是 backfill 事实上变成了「重跑后门」，
   已经成功的一天想再算一遍只能改 kind。

正确的拆法是两个正交维度：

| 维度 | 载体 | 回答的问题 |
|---|---|---|
| 归因 | `logical_date` + `run_kind` | 这次运行算哪天的数、是当日调度还是补历史 |
| 次数 | `RunSemantics`（作业自己声明） | 同一逻辑日允许几条运行记录 |

#### 3.1.1 运行语义 `RunSemantics`

`platform-common` 新增枚举 `RunSemantics`，由 `LakeJobs.METAS` 逐作业声明（`JobMeta.semantics`），
`LakeJobs.semanticsOf(job)` 是唯一取用入口；未登记的作业名兜底成 `WRITE_BUSINESS`。

| 语义 | `allowsRepeatRuns` | 作业 | 判定理由 |
|---|---|---|---|
| `READ_ONLY` | 是 | `show`、`verify-sql` | 不写任何表，同一天看几次都不该被挡 |
| `AUDIT_WRITE` | 是 | `quality`、`readiness` | 只写 `ops.*` 结果表，多次运行的结果本身有价值 |
| `DDL_IDEMPOTENT` | 是 | `init` | 全部 `IF NOT EXISTS`，天然可重跑 |
| `WRITE_BUSINESS` | 否 | `ingest`、`transform`、`evolve`、`maintain`、`retention`、`all` | 会改 bronze/silver/gold |

判定按**作业最坏情况下能做什么**，不看当前命令模板里的参数：`retention` 页面触发时是 dry-run，
但它带 `--execute` 就能删分区，所以算 `WRITE_BUSINESS`——否则有人往命令模板里补一个 `--execute`
就绕过了「一天一次」。

#### 3.1.2 数据模型

`lake_batch.batch_runs` 新增 `run_seq`（沿 `ensureColumn` 模式）：

```sql
-- 43_batch_runs_add_run_seq.sql
run_seq INTEGER NOT NULL DEFAULT 1
```

唯一约束从三列换成四列，并显式删掉老索引：

```sql
-- 45_batch_runs_drop_legacy_index.sql：三列版本等价于「每类每天一条」，会挡住第二次只读运行
DROP INDEX IF EXISTS lake_batch.uq_batch_runs_logical;
-- 42_batch_runs_logical_index.sql
CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_runs_logical_seq
  ON lake_batch.batch_runs (job, logical_date, run_kind, run_seq);
```

- 业务写入作业恒为 `run_seq=1` → DB 层仍然是「一天一条」，兜底没有变弱。
- 可重复执行的作业在**提交锁内**取 `max(run_seq)+1`（`JdbcRunStateStore.nextRunSeq`），
  并发提交不会撞号。
- 老记录默认 1，与当时的唯一性一致；`logical_date` 为 NULL 的老记录不参与约束（Postgres/H2 都允许多个 NULL）。

> 为什么用「槽位列」而不是 `WHERE` 部分唯一索引：Postgres 支持 partial index，H2 不支持，
> 而单测跑在 H2 上。多一列换来两个数据库同一套 SQL。

#### 3.1.3 提交契约

`POST /api/batch/{job}` 的请求头不变：

| 头 | 必填 | 说明 |
|---|---|---|
| `X-Logical-Date` | 建议 | `YYYY-MM-DD`；daily 默认 UTC 今天 |
| `X-Run-Kind` | 否 | `daily`（默认）/ `backfill` |
| `Idempotency-Key` | 否 | 只在「同一个请求要跨客户端重放」时才传；控制台**不传** |

行为矩阵（`BatchJobService.submit`）：

| 语义 | 同日第二次提交 | 幂等键 | 失败后重提 |
|---|---|---|---|
| `READ_ONLY` / `AUDIT_WRITE` / `DDL_IDEMPOTENT` | **新增一条记录**，`run_seq` 递增 | 不派生；显式传了才按重放处理 | 直接新增一条（不 `requeue`，保留失败那次的历史） |
| `WRITE_BUSINESS` | 返回原记录（幂等命中） | 派生 `lake-<job>-<date>`（backfill 加 `backfill-` 前缀） | `requeue` 复用同一 run_id |

派生键的规则收窄成一句：**只有不能重跑的作业才派生键**。可重复执行的作业如果也派生，
第二次提交会被自己上一次的键当成重放——这正是老实现「点了没反应」的机制。

`JdbcRunStateStore.submitQueued` 里依次做：幂等键查重 →（仅独占语义）逻辑运行回查 →
分配 `run_seq` → 队列深度检查 → 插入 → 读回权威记录。全部在 `DbLocks.SUBMIT` 这个跨实例提交锁内完成，
所以「先查后插」不存在竞态，多实例同时刷接口也不会越过队列上限或撞序号。

#### 3.1.4 依赖门判据

前置校验（`BatchJobService.checkDependencies`）从「取最近一条运行看状态」改成
「这个逻辑日**成功过**没有」（`RunStateStore.hasSucceeded`，SQL 是 `EXISTS(... status='SUCCEEDED')`）：

```sql
SELECT 1 FROM lake_batch.batch_runs
WHERE job=? AND logical_date=? AND status='SUCCEEDED' LIMIT 1
```

判据同时**不限 `run_kind`**：上游产出按逻辑日分区，与触发方式（daily / backfill）无关，
回填跑成的 `transform` 已经把 D 日的 silver/gold 写好，之后再提交 daily 的 `quality` 不该被判前置未完成。

理由是只读作业放开重跑之后，「最新一条」会随重跑抖动：上午 `readiness` 成功、下游已经跑了，
下午有人手动再跑一次失败，按老判据下游就被 409 卡死。判据改成「曾成功」后，
重跑失败只影响它自己那条记录。

保留 `findByIdempotencyKey` 回退，只为兼容 G02 之前没有 `logical_date` 的老记录。

#### 3.1.5 认领优先级

`JdbcRunStateStore.claimOnConnection` 的候选 SQL 改为：

```sql
WHERE status=? ORDER BY CASE WHEN run_kind='BACKFILL' THEN 1 ELSE 0 END, started_ms
```

日常永远优先于回填；如需硬隔离，再加 `lake.batch.max-concurrent-backfill`
（默认等于全局上限），在 `TAKE_RUNNING` 之外单独检查。

#### 3.1.6 归档表

`ops.batch_runs` 同步加 `logical_date DATE`、`run_kind STRING`、`run_seq INT`，
走 `sql/migrate/V5__ops_batch_runs_add_run_meta.sql`、`V6`、`V7__ops_batch_runs_add_run_seq.sql`
+ `Migrations` 新方法，由 `InitJob` 按实际缺失列执行（`addColumnsIfMissing` 接收「渲染哪个模板」的函数，
不再按列名 if/else 猜）。
`RunRecordWriter` 必须显式列出新列（Iceberg 表加列后，`writeTo(...).append()` 不写列会挂，
参见根 [AGENTS.md](../../AGENTS.md) §5 的教训）；`run_seq` 由服务端通过 `BATCH_RUN_SEQ` 环境变量注入，
命令行直跑按 1 写。

> `ops.batch_runs` 是 Iceberg 表，加列只能用 `ADD COLUMNS`；不要用 `MERGE ... UPDATE SET *`。
> 老归档没有 `run_seq`（null），读取侧按「不知道第几次」处理——归档是「每次运行一行」的事件流，
> 定位一次运行靠 `run_id`，`run_seq` 只是给人看的。

#### 3.1.7 脚本

`../../bin/scheduled-batch.sh` 增加 `--kind daily|backfill`，并发送 `X-Logical-Date` / `X-Run-Kind`；
`--dry-run` 显示推导后的 key。`scheduler/dolphinscheduler/run_lake_job.sh` 透传第三个参数 `kind`。

**验收**（都能用手上这套单测直接验，见 `BatchJobServiceTest` / `JdbcRunStateStoreTest`）：

1. `show` 同一天提交两次 → 两条记录、`run_seq=1/2`，且 `lake_batch.idempotency` 里**没有**
   `lake-show-<date>`；
2. `ingest` 同一天提交两次 → 同一个 runId、只有一条记录；
3. `ingest` 失败（退出码 3）后重提 → 同一 runId 重新排队（不是新记录）；
4. 上游成功过一次、之后重跑失败 → 下游仍放行（不再 409）；
5. 老库升级：三列索引被删掉，`show` 第二次提交能落库；
6. `GET /api/batch/runs?date=` 仍然可过滤（多条同日记录都要出现）。

#### 3.1.8 边界与已知缺口

- **写业务作业暂不支持同日重跑**（本次刻意不放）：要再算一遍只能换 `run_kind=backfill`。
  正确的做法是把「重跑」做成一等公民（attempt/`run_seq` 递增 + 同 job 互斥），
  但那要先有 job 级互斥，否则两次 `transform` 会并行重写 gold。留作后续。
- **回填与日常的数据层隔离已实现**：transform / quality 按逻辑日收窄，读写作业共用一把 `orders` 管道租约；
  同一逻辑日重跑仍由 MERGE 幂等与分区覆盖收敛，见 3.6 与 G02_BACKFILL_DESIGN。
  已知边界：迟到数据（`event_time≠D`）不在本次回填范围内；CLI 直跑不参与租约。
- 老记录 `logical_date` 为 NULL，不参与唯一约束，也不需要回填。
- `RunIds.resolveBackfill` 的 `backfill-<key>` 命名空间保持不变；`run_kind` 是服务侧归因维度，两者不冲突。

### 3.2 G02.2 数据就绪信号

#### 3.2.1 为什么必须是独立信号

如果只靠 `IngestJob` 失败，调度器无法区分：

- 上游还没到 → **等**（延迟/重试）；
- 上游到了但 schema 坏/文件损坏 → **停**（人工）。

两者都表现为 FAILED 时，自动重试会把「数据坏了」也重试 N 次，既慢又掩盖问题。

#### 3.2.2 发布端：`ReadinessJob`

- 位置：`../../spark-batch/src/main/java/com/demo/lake/batch/job/ReadinessJob.java`，
  注册进 `LakeJobs.READINESS = "readiness"` 与 `BatchApp.JOBS`。
- 输入：`--logical-date`（必填）、`--ingest-source`，沿用 `IngestSourceGuard` 的模式/路径校验。
- 检查（全部只读，不写 lake 数据）：
  1. 落地分区 `dt=<logical-date>` 是否存在；
  2. `_SUCCESS` / manifest 是否存在（可配）；
  3. parquet 文件数 ≥ `platform.readiness.min-files`；
  4. 抽样 schema 能通过 `IngestSchemaGuard.validate(...)`（只校验不写入）。
- 输出：追加写 `ops.data_readiness`（时间序列，最新一条生效）。

新 DDL `sql/ddl/55_ops_data_readiness.sql`：

```sql
CREATE TABLE IF NOT EXISTS ${catalog}.${ops_schema}.data_readiness (
  source            STRING    COMMENT '逻辑源，如 orders',
  logical_date      DATE      COMMENT '逻辑日（UTC）',
  ready             BOOLEAN   COMMENT '是否就绪',
  reason            STRING    COMMENT 'NOT_READY 的原因；READY 时为 null',
  file_count        BIGINT    COMMENT '窗口内 parquet 文件数',
  latest_event_time TIMESTAMP COMMENT '能读到的最新事件时间（无数据时为 null）',
  checked_ms        BIGINT    COMMENT '检查时刻 epoch 毫秒',
  run_id            STRING    COMMENT '产生该信号的 readiness run_id'
)
USING iceberg
TBLPROPERTIES (
${table_properties}
);
```

登记录：`LakeTables.DATA_READINESS`、`SqlResources.DDL_DATA_READINESS`、
`LakeTables` 的 DDL 装配、`SqlResourcesTest` 守卫。

> 为什么放 `ops` 而不是 `lake_batch`：与 `dq_results`/`lineage_runs` 一致，都是跨引擎可查的作业产物；
> 服务侧读取复用 `DqResultService` 的模式。发布端是 Spark，不需要给 Spark 加 Postgres JDBC 依赖。

#### 3.2.3 读取端：`ReadinessService` + 接口

- `server/batch/service/ReadinessService.java`（`@Service`），仿 `DqResultService`：
  `QueryService.executeQuiet` 读最新一条，带短 TTL 缓存。
- `GET /api/batch/readiness/{job}?date=YYYY-MM-DD` →
  `ReadinessView { ready, reasons[], checkedAt, source }`（`*View` 后缀，符合 DTO 规则）。
- 查询必须用绑定参数：`WHERE source = ? AND logical_date = ?`。
  `date` 来自查询参数，禁止拼进 SQL；`source` 不能省，否则任何上游的信号都会放行所有 job。
- job → source 映射：`lake.batch.readiness-sources.<job>=<source>`，未配置时退回
  `ingest-source` 目录名（与 `ReadinessJob` 的 `deriveSource` 保持一致）。
  服务触发 readiness 时也自动追加同一个 `--ingest-source`。
- 语义：
  - 没有信号或信号过期（超过 `lake.batch.readiness-ttl-minutes`）→ `ready=false, reason=STALE`；
  - 查询失败 → `503`，**不返回 ready=true**；
  - 正常 → 200 + `ready`。

#### 3.2.4 提交前置校验（纵深防御）

`lake.batch.dependencies` 配置（示例；实际写在 `application.yml` 的 `lake.batch.dependencies` 下）：

```properties
lake.batch.dependencies.transform=ingest
lake.batch.dependencies.quality=transform
# 注意：键必须是湖仓作业名。Airflow 的 publish task 映射到作业 show，
# 写 publish 会被 BatchDependencyGuard 的白名单拒（见 G07_DESIGN §3.4.3）
lake.batch.dependencies.show=quality
lake.batch.readiness-jobs=ingest
```

`BatchJobService.submit` 在落 QUEUED 前依次检查：

1. **运行依赖**：同 `(job, logical_date, DAILY)` 的前置 job **成功过**（`hasSucceeded`，
   不是「最新一条是 SUCCEEDED」，理由见 3.1.4）（查 `lake_batch.batch_runs`，不依赖 Trino）。
2. **就绪依赖**：`readiness-jobs` 里的 job 要求同日期 `ops.data_readiness.ready=true`
   （按 source 过滤）。

幂等查找（显式 `Idempotency-Key`，或独占语义下的 `(job, logical_date, run_kind)`）在依赖校验之前：
同一逻辑运行的重放直接返回原记录，不能因为 readiness 过期/前置被重跑而变成 409。
可重复执行的作业没有「原记录」可回，每次提交都是一次新运行。

质量门不单独查 `ops.dq_results`：`quality` 作业在 ERROR 超标时抛
`BlockingJobException`（退出码 4），依赖它的 job 会因前置没有成功记录被阻断。

未满足返回 `409 BATCH_NOT_READY`，`details` 带未满足项；Trino 不可用返回 `503`（fail closed）。
回填运行只检查自己的前置，不阻塞日常。

**验收**：藏掉落地区文件 → readiness=false → transform 提交 409；
补回文件 → 下一轮 readiness=true → 提交成功。

#### 3.2.5 阈值来源

`platform.readiness.*` 全部是占位配置：`min-files`、`require-success-marker`、`max-lag-days`。
真实阈值等 G01.4 的到达规律确认后再定，**不要把 `--days 7` 当水位线**。

### 3.3 G02.3 失败分级与阻断

#### 3.3.1 退出码契约（推荐先做，确定性最高）

| 退出码 | 类别 | 触发 | 调度器 |
|---|---|---|---|
| 0 | SUCCESS | 正常结束 | 继续 |
| 1 | MANUAL | 数据异常、契约不符、未知错误 | 不重试 |
| 3 | RETRYABLE | S3/网络/Trino 瞬时、锁冲突 | 有上限重试 |
| 4 | BLOCKING | 质量 ERROR、口径破坏 | 不重试，阻断下游 |

实现：

- `platform-common` 新增 `RetryableJobException` / `BlockingJobException`
  （放 `com.demo.lake.common.batch` 或 `common.exception`）。
- `QualityJob` 的 ERROR 分支改抛 `BlockingJobException`。
- `BatchApp` 捕获映射：`BlockingJobException` → 4，`RetryableJobException` → 3，其它 → 1。
- **关键修复**：现在 `BatchApp` 失败后 `throw new RuntimeException(...)`，JVM 退出码恒为 1，
  `exit_code` 变量只进了 `ops.batch_runs`。改成在 `finally`（记账 + `spark.stop()`）之后
  `System.exit(exitCode)`，让 `LocalProcessJobExecutor` / `KubernetesJobExecutor` 拿到真实退出码。
- `../../bin/dev-batch.sh` 是 `java -cp` 薄封装，退出码会自然透传；补一条冒烟断言。

#### 3.3.2 服务侧落分类

- `lake_batch.batch_runs` 加 `failure_class VARCHAR(16)`
  （`41_batch_runs_add_failure_class.sql` + `ensureColumn`；40 已被 `batch_log_lines` 占用）。
- `BatchRun` 增加 `FailureClass failureClass`（`platform-common` 枚举：`RETRYABLE/MANUAL/BLOCKING`）。
- `JobCompletionService.completed` 按退出码映射（3→RETRYABLE，4→BLOCKING，其余非 0→MANUAL；
  ABORTED 默认 MANUAL），**同步、不查 Trino**。
- API 与 UI 展示 `failure_class`，便于排障与告警路由。

#### 3.3.3 脚本与调度器

- `../../bin/scheduled-batch.sh`：读到 `failure_class` 后映射退出码（RETRYABLE → 3，
  BLOCKING → 4），MANUAL/其它 → 1，并保留 2 表示参数错误。更新 `scheduler/README.md` 的退出码表。
- Airflow 的 `retries` 不能按退出码条件生效（`AirflowFailException` 的语义是不重试，
  不是「满足条件才不重试」）。DAG 改为在 bash 命令里做有上限的重试循环：只有退出码 3 重试，
  1/4 立即返回；Airflow 层统一 `retries=0`。
- `quality` 的 BLOCKING 退出码经运行依赖阻断下游 `publish`，不需要单独的质量检查任务。
- 告警路由复用 G07.4：`on_failure_callback` 按 `GovernanceCatalog` 的 owner 发通知。

#### 3.3.4 逻辑日与运行类型如何进入子进程

服务端只把 `logical_date` / `run_kind` 写进 `lake_batch.batch_runs` 不够：
`ReadinessJob` 必须拿到 `--logical-date`，回填 ingest 必须进入 `--backfill` 模式，
`RunRecordWriter` 的归档日期也要与之一致。

- local / K8s 执行器都注入环境变量 `BATCH_LOGICAL_DATE`、`BATCH_RUN_KIND`；
- `BatchApp` 只给 readiness 和 backfill 补 `--logical-date`（日常 ingest 会拒绝该参数），
  backfill 另补 `--backfill` 与 `--backfill-key=<job>-<date>`；
- `RunRecordWriter` 优先读 `--logical-date`，其次读 `BATCH_LOGICAL_DATE`；
  `BATCH_RUN_KIND` 优先于 `--backfill` 标志；
- 服务端拉起回填时 `BATCH_RUN_ID` 覆盖 `--backfill-key` 推导的 ID，保证状态库、日志、
  `ops.batch_runs` 指向同一次运行。

**验收**：`--job quality --inject-faults` → `exit=4`、`failure_class=BLOCKING`、下游 DAG 不运行；
模拟瞬时故障 → `exit=3`，重试次数用尽后告警。

### 3.4 G02.1 真正的 DAG

`dag_lakehouse_daily.py` 改为：

```
readiness(PythonSensor)  →  ingest  →  transform  →  quality  →  publish
```

- `readiness`：`PythonSensor` 先读 `/api/batch/readiness/ingest?date={{ ds }}`；
  未就绪时重新触发一次 `readiness` 作业，把落地区的最新状态追加成新信号。
  `ops.data_readiness` 是时间序列（最新一条生效），Sensor 只读旧信号的话，
  晚到的数据永远等不到 `ready=true`，只能在 `timeout` 后失败。
  `mode="reschedule"`、`poke_interval=300`、`timeout` 按 SLA；5xx/网络错误继续等，
  4xx 直接失败；同一时刻只保留一个在跑的 readiness（runId 记在 XCom，避免叠跑）。
- 作业任务：`BashOperator` 调
  `bin/scheduled-batch.sh --job X --date "{{ ds }}" --kind daily --wait`。
- `max_active_runs=1`；`quality` 无重试；`publish` 只在前置全成功时运行。
- 新增 `dag_lakehouse_backfill.py`：只声明 `logical_date` 参数（幂等键由服务端按
  `job + logical_date + run_kind` 派生，不需要调度侧再传 `backfill_key`），`--kind backfill`，
  独立 pool（如 `lake_backfill`），与日常并行。
- `maintain` 保持独立 DAG，不挂日常链。
- 同步更新 `../../scheduler/README.md`（Airflow / DolphinScheduler / crontab）与 `bin/README.md`。

**验收**：调换依赖只改 DAG；上游缺失时 `transform` 不运行；注入脏数据后 `publish` 不运行。

### 3.5 G02.5 僵死/失联对账硬化

现状已具备：心跳只续 `RunningRunRegistry` 里的 run；对账先查 `ops.batch_runs` 终态，
拿不到才 `markLost`。补三点：

1. **对账上限**：当前 `BatchJobService.reconcile()` 对每条 `staleRunning` 都调用
   `history.find()`（Trino）。改为：
   - 每轮最多处理 `lake.batch.state.stale-batch`（默认 50）条；
   - Trino 不可用时本周期只告警、不 `markLost`；连续 `stale-cycles`（默认 3）个周期
     仍失联才落「实例失联」，避免 Trino 抖动误杀。
2. **指标**：`batch_lost_total`、`batch_reconcile_duration_seconds`、`batch_running_stale`，
   接现有 SLO 规则。
3. **配置守卫**：启动时校验 `staleAfterSeconds > 2 × heartbeatSeconds`、
   `reconcileSeconds < staleAfterSeconds`，不满足直接 fail fast。

测试：`BatchJobServiceTest` 用内存 `RunStateStore` 覆盖「无归档 → FAILED」
「有归档 → 采纳」「连续失联才落终态」，并额外覆盖「重排后旧尝试的归档终态不能秒杀当前 RUNNING」
（判据见 `BatchJobService.isArchivedForCurrentAttempt`）。压测插入 N 条过期 RUNNING，断言一个周期内收敛。

**验收**：`kill -9` 执行实例 → RUNNING 在一个对账周期内收敛为终态；大批失联时对账时长有界。

### 3.6 G02.6 回填与日常的数据层隔离（已实现 2026-12-11）

> 完整方案、参数契约与验收口径见 [G02_BACKFILL_DESIGN.md](G02_BACKFILL_DESIGN.md)。

3.1 解决的是**运行记录层**的隔离：谁跑过、跑了几次、归到哪个逻辑日。现在数据层也按日收窄，并由管道租约串行化：

| 作业 | 逻辑日语义 | 证据 |
|---|---|---|
| `ingest` | 只读 `dt=<logical-date>/`，同 `run_id` 先删后写 | 原已实现 |
| `transform` | silver 按 `event_time ∈ [D, D+1)` MERGE，target 额外要求 `t.dt = D`；gold 同时按 `dt=D` 与 event_time 区间覆盖，空日显式删分区 | `LogicalDateRange`、`bronze_to_silver.sql`、`silver_to_gold.sql`、`delete_gold_day.sql` |
| `quality` | 检查项按日收窄（`silver_unique` 用被 D 触达订单的半连接，保留跨日重复检测），空日默认阻断，`gold_row_count` 回填跳过 | `QualitySql`、`quality/*.sql`、`ops.dq_results.logical_date`（V8） |
| 并发 | `lake_batch.batch_pipeline_locks` 按管道 `orders` 互斥；有效性由 `batch_runs.heartbeat_ms` 推导，不维护第二套 TTL；抢占前先终止旧执行器 | `JdbcPipelineLeaseStore`、`LakeJobs.lockKeyOf`、`JobDispatcher` |

`--logical-date` 由 `BatchApp.applyRunContext` 从 `BATCH_LOGICAL_DATE` 注入，与显式 `--days` 互斥；
服务的命令模板里不再写这个参数。`lake.batch.max-concurrent-backfill` 仍只是资源闸门，不是隔离手段。

直接跑 `../../bin/dev-batch.sh` 不经过服务端租约：写入作业只能在确定没有服务实例调度时这样跑。

## 4. 变更清单汇总

### 4.1 状态库（`../../lake-service/src/main/resources/sql/state`）

| 文件 | 内容 |
|---|---|
| `38_batch_runs_add_logical_date.sql` | `logical_date DATE` |
| `39_batch_runs_add_run_kind.sql` | `run_kind VARCHAR(16)` |
| `41_batch_runs_add_failure_class.sql` | `failure_class VARCHAR(16)`（40 已是 `batch_log_lines`） |
| `42_batch_runs_logical_index.sql` | `uq_batch_runs_logical_seq`（四列，含 `run_seq`） |
| `43_batch_runs_add_run_seq.sql` | `run_seq INTEGER NOT NULL DEFAULT 1` |
| `45_batch_runs_drop_legacy_index.sql` | 删掉三列版本 `uq_batch_runs_logical` |

同步：`StateDbDdl`、`StateDbDdlTest`；`StateDbTables` 如新增表名再登记。

### 4.2 湖表 `ops`

| 文件 | 内容 |
|---|---|
| `sql/ddl/55_ops_data_readiness.sql` | 就绪信号表 |
| `sql/migrate/V5__ops_batch_runs_add_run_meta.sql` | archive 加 `logical_date/run_kind` |
| `sql/migrate/V6__ops_batch_runs_add_failure_class.sql` | archive 加 `failure_class` |
| `sql/migrate/V7__ops_batch_runs_add_run_seq.sql` | archive 加 `run_seq` |
| `sql/migrate/_col_logical_date.sql` 等 | 列定义片段 |

同步：`LakeTables`、`Migrations`、`SqlResources`、`SqlResourcesTest`、`InitJob`；
`RunRecordWriter` 显式列清单。

### 4.3 Java

| 类型 | 位置 | 角色 |
|---|---|---|
| `ReadinessJob` | `spark-batch/.../job/` | 批作业 |
| `ReadinessService` | `server/batch/service/` | `@Service` |
| `ReadinessView` | `server/batch/model/` | 对外模型 |
| `RunKind` / `RunSemantics` / `FailureClass` | `platform-common/.../batch/` | 枚举（归因 / 次数语义 / 失败分级） |
| `JobMeta` / `LakeJobs` | `platform-common/.../batch/` | 作业注册表：名字、文案、运行语义 |
| `RetryableJobException` / `BlockingJobException` | `platform-common/.../batch/` | 领域异常 |
| `BatchRun` / `BatchController` / `BatchJobService` / `JobCompletionService` | 现有 | 扩展 |

> 命名遵守 [NAMING.md](../NAMING.md)：不新增 `Manager/Helper/Util/Impl`；字段不用
> `cfg/props/req/resp` 等缩写；`@Service` 必须以 `Service` 结尾。

### 4.4 脚本与调度器

`../../bin/scheduled-batch.sh`、`scheduler/dolphinscheduler/run_lake_job.sh`、
`scheduler/airflow/dag_lakehouse_daily.py`、新增 `dag_lakehouse_backfill.py`、
`scheduler/README.md`、`bin/README.md`。

## 5. 配置新增（`LakeProperties.Batch`）

```properties
# 回填隔离
lake.batch.max-concurrent-backfill=2
# 依赖门（job -> 前置 job，逗号分隔）
lake.batch.dependencies.transform=ingest
lake.batch.dependencies.quality=transform
lake.batch.dependencies.publish=quality
# 需要就绪信号的 job
lake.batch.readiness-jobs=ingest
# job -> 数据源（多上游时显式绑定；未配置退回 ingest-source 目录名）
lake.batch.readiness-sources.ingest=orders
# 就绪信号有效期（分钟）
lake.batch.readiness-ttl-minutes=180
# 对账上限
lake.batch.state.stale-batch=50
lake.batch.state.stale-cycles=3
```

`PlatformConfig` 侧新增 `platform.readiness.*`（`min-files` / `require-success-marker` /
`max-lag-days`），阈值全部标「占位，等 G01.4」。

## 6. PR 拆分与顺序

| PR | 内容 | 依赖 | 独立验收 |
|---|---|---|---|
| A | G02.4 运行记录 + 运行语义 + 提交契约 + 脚本 | — | `show` 同日两次两条记录、`ingest` 同日两次一条记录 |
| B | G02.2 readiness 表 + `ReadinessJob` + `ReadinessService` + 接口 | A（日期语义） | 缺文件 → false；补齐 → true |
| C | G02.3 退出码 + `failure_class` + 脚本/DAG 重试策略 | B | 注入脏数据 → BLOCKING、下游不跑 |
| D | G02.1 DAG 重写 + 回填 DAG + 文档 | A/B/C | 依赖只改 DAG；就绪门生效 |
| E | G02.5 对账上限 + 指标 + 测试 | A | kill 实例后一个周期收敛 |

> 如果只能做一条：先 A。它不依赖真实上游、不碰 Spark 逻辑，却决定了 B/C 能不能正确按逻辑日关联。

## 7. 回归与验收命令

```bash
mvn -B -ntp validate
bin/test.sh -pl platform-common
bin/test.sh -pl lake-service                # JDK 21；自动补 -am，不吃 ~/.m2 的旧快照
bin/build.sh
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties
bin/smoke.sh

# 隔离：同日两条记录 vs 同一条记录
bin/scheduled-batch.sh --job ingest --date 2026-12-08 --kind daily --dry-run
bin/scheduled-batch.sh --job ingest --date 2026-12-08 --kind backfill --dry-run
# 只读作业同日可重复：两次 show → 两条运行记录（seq 1/2）
curl -u operator:operator -X POST "http://localhost:8088/api/batch/show"
curl -u operator:operator -X POST "http://localhost:8088/api/batch/show"
# 就绪
curl -u operator:operator "http://localhost:8088/api/batch/readiness/ingest?date=2026-12-08"
# 质量阻断
bin/scheduled-batch.sh --job quality --date 2026-12-08 --wait   # 预期 failure_class=BLOCKING
```

## 8. 明确不做

- 不在 lake-service 内做 cron/DAG；不重造「调度器 → `/api/batch/{job}`」协议。
- 不用 `--days` 冒充水位线；G01.4 阈值未确认前只放占位。
- 不让 readiness 默认 `true`；没有信号就是 `NOT_READY`。
- 不把「造数夹具」接进生产 DAG；`fixture` 仍只用于 `fixture-source` 测试替身。
- 不改 `ops.batch_runs` 只落终态的语义；RUNNING 仍只存在状态库。

## 9. 待确认

1. 调度器选型：继续用 Airflow 作为唯一示例，还是同时维护 DolphinScheduler 工作流定义文件？
   （建议 Airflow 为事实源，DS 只保留脚本示例。）
2. G01.4 的真实到达规律（分区 `_SUCCESS`？CDC checkpoint？）决定 `ReadinessJob` 的检查项；
   未确认前按「分区 + 文件数 + schema」实现。
3. 质量门的作用域：只阻断 `publish`，还是也阻断 `show/maintain`？
   （建议只阻断对外发布链路。）
4. 回填是否需要独立并发池：先用优先级排序，压测后再决定是否拆 pool。
