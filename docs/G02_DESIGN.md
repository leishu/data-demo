# G02_DESIGN — 编排、依赖与失败恢复的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §3.1「G02」的配套设计稿，回答「怎么实现」，
> 不改变 PRODUCTION_GAP 的验收口径；验收信号仍以那张表为准。
> 状态：设计稿（2026-12），未实现。落地顺序见 §6。

## 1. 结论

G02 不是「在 lake-service 里再写一个调度器」。现有边界——调度器决定「何时跑、依赖谁、重试几次」，
lake-service 负责「一次运行的生命周期」——是正确的。缺口是这条契约没有显式化：

- 逻辑日与运行类型只存在于幂等键字符串 `lake-<job>-<date>` 里；
- 没有「上游是否到齐」的独立信号，`IngestJob` 把「没到」和「到了但坏」都表现为 FAILED；
- 失败只有 0/1 两档，调度器无法区分「重试有用」和「重试无用」；
- DAG 是线性 `ingest → transform`，没有就绪门、质量门和回填通道；
- 对账能收尸，但缺上限、指标和压测。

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
| G02.1 DAG 化 | `scheduler/airflow/dag_lakehouse_daily.py`（线性 `ingest → transform`）；`scheduler/README.md` | 无就绪门/质量门；DS 只有串行两任务；回填没有独立 DAG |
| G02.2 就绪信号 | `IngestJob` 缺目录/无文件会失败；`bin/scheduled-batch.sh` 能等到终态 | 没有独立发布/查询的就绪信号；失败语义混在一起 |
| G02.3 失败分级 | `QualityJob` ERROR → 作业 FAILED；`bin/scheduled-batch.sh` 退出码 0/1/2 | 没有 `RETRYABLE/MANUAL/BLOCKING`；作业失败一律 exit 1（`BatchApp` 重抛异常，JVM 退出码恒为 1） |
| G02.4 回填隔离 | `lake-<job>-<date>` 幂等键；`IngestJob --backfill` + `RunIds.resolveBackfill` | `batch_runs` 无 `logical_date/run_kind`；DB 无唯一约束；没有认领优先级 |
| G02.5 对账 | `RunningRunRegistry` + 心跳 + 60s 对账 + `markLost`/`adoptTerminal` | `reconcile()` 对每条 stale 都查一次 Trino（无上限）；缺指标/压测 |

## 3. 逐项设计

### 3.1 G02.4 回填与日常隔离（先做）

**目标**：同一逻辑日重复触发只得到一条运行记录；同一逻辑日的 daily 与 backfill 可以并行且互不覆盖。

#### 3.1.1 数据模型

`lake_batch.batch_runs` 新增两列，沿用现有迁移模式（`ensureColumn`）：

```sql
-- 38_batch_runs_add_logical_date.sql
logical_date DATE
-- 39_batch_runs_add_run_kind.sql
run_kind VARCHAR(16)
```

- `StateDbDdl` 加 `batchRunsAddLogicalDate()` / `batchRunsAddRunKind()`，
  `JdbcRunStateStore.init()` 用现有 `ensureColumn(...)` 补列（与 `handle/queued_ms/recoverable` 同模式）。
- `platform-common` 新增 `RunKind { DAILY, BACKFILL }`（`com.demo.lake.common.batch`）。
- `BatchRun` 增加 `LocalDate logicalDate`、`RunKind runKind`；保留旧 10 参构造，避免一次改穿所有测试与历史读取。
- 唯一约束（数据库兜底）：

```sql
CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_runs_logical
  ON lake_batch.batch_runs (job, logical_date, run_kind);
```

> Postgres 与 H2 都允许多个 NULL，老记录/命令行直跑不受影响。

#### 3.1.2 提交契约

`POST /api/batch/{job}` 增加头：

| 头 | 必填 | 说明 |
|---|---|---|
| `X-Logical-Date` | 建议 | `YYYY-MM-DD`；daily 默认 UTC 今天 |
| `X-Run-Kind` | 否 | `daily`（默认）/ `backfill` |
| `Idempotency-Key` | 否 | 服务端按 `(job, date, kind)` 重新推导并校验；控制台**不传**该头，只有脚本/调度器需要跨客户端复用时才显式传 |

推导规则：

```
daily    -> lake-<job>-<date>
backfill -> lake-backfill-<job>-<date>
```

客户端传入的 key 与推导值不一致 → `400 BATCH_KEY_INVALID`（对齐 `IngestJob` 已有的
「同一把 key 不跨逻辑日」语义）。`backfill` 必须带日期；日期格式非法同样 400。

#### 3.1.3 认领优先级

`JdbcRunStateStore.claimOnConnection` 的候选 SQL 改为：

```sql
WHERE status=? ORDER BY CASE WHEN run_kind='BACKFILL' THEN 1 ELSE 0 END, started_ms
```

日常永远优先于回填；如需硬隔离，再加 `lake.batch.max-concurrent-backfill`
（默认等于全局上限），在 `TAKE_RUNNING` 之外单独检查。

#### 3.1.4 归档表

`ops.batch_runs` 同步加 `logical_date DATE`、`run_kind STRING`，
走 `sql/migrate/V5__ops_batch_runs_add_run_meta.sql` + `Migrations` 新方法，由 `InitJob` 执行。
`RunRecordWriter` 必须显式列出新列（Iceberg 表加列后，`writeTo(...).append()` 不写列会挂，
参见根 [AGENTS.md](../AGENTS.md) §5 的教训）。

> `ops.batch_runs` 是 Iceberg 表，加列只能用 `ADD COLUMNS`；不要用 `MERGE ... UPDATE SET *`。

#### 3.1.5 脚本

`bin/scheduled-batch.sh` 增加 `--kind daily|backfill`，并发送 `X-Logical-Date` / `X-Run-Kind`；
`--dry-run` 显示推导后的 key。`scheduler/dolphinscheduler/run_lake_job.sh` 透传第三个参数 `kind`。

**验收**：同 `(job,date,daily)` 两次 → 同一 runId；同日期 daily + backfill → 两条记录；
不传 key 重复提交 → 唯一约束幂等；`GET /api/batch/runs?date=` 可过滤。

#### 3.1.6 边界

- 老记录 `logical_date` 为 NULL，不参与唯一约束，也不需要回填。
- `RunIds.resolveBackfill` 的 `backfill-<key>` 命名空间保持不变；`run_kind` 是服务侧维度，两者不冲突。
- 唯一约束命中时返回已有记录（不要抛 500），复用 `submitQueued` 的幂等分支。

### 3.2 G02.2 数据就绪信号

#### 3.2.1 为什么必须是独立信号

如果只靠 `IngestJob` 失败，调度器无法区分：

- 上游还没到 → **等**（延迟/重试）；
- 上游到了但 schema 坏/文件损坏 → **停**（人工）。

两者都表现为 FAILED 时，自动重试会把「数据坏了」也重试 N 次，既慢又掩盖问题。

#### 3.2.2 发布端：`ReadinessJob`

- 位置：`spark-batch/src/main/java/com/demo/lake/batch/job/ReadinessJob.java`，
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

`lake.batch.dependencies` 配置（示例）：

```properties
lake.batch.dependencies.transform=ingest
lake.batch.dependencies.quality=transform
lake.batch.dependencies.publish=quality
lake.batch.readiness-jobs=ingest
```

`BatchJobService.submit` 在落 QUEUED 前依次检查：

1. **运行依赖**：同 `(job, logical_date, DAILY)` 的前置 job 有 `SUCCEEDED`
   （查 `lake_batch.batch_runs`，不依赖 Trino）。
2. **就绪依赖**：`readiness-jobs` 里的 job 要求同日期 `ops.data_readiness.ready=true`
   （按 source 过滤）。

幂等查找（`Idempotency-Key` 或 `(job, logical_date, run_kind)`）在依赖校验之前：
同一逻辑运行的重放直接返回原记录，不能因为 readiness 过期/前置被重跑而变成 409。

质量门不单独查 `ops.dq_results`：`quality` 作业在 ERROR 超标时抛
`BlockingJobException`（退出码 4），依赖它的 job 会因前置非 `SUCCEEDED` 被阻断。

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
- `bin/dev-batch.sh` 是 `java -cp` 薄封装，退出码会自然透传；补一条冒烟断言。

#### 3.3.2 服务侧落分类

- `lake_batch.batch_runs` 加 `failure_class VARCHAR(16)`
  （`41_batch_runs_add_failure_class.sql` + `ensureColumn`；40 已被 `batch_log_lines` 占用）。
- `BatchRun` 增加 `FailureClass failureClass`（`platform-common` 枚举：`RETRYABLE/MANUAL/BLOCKING`）。
- `JobCompletionService.completed` 按退出码映射（3→RETRYABLE，4→BLOCKING，其余非 0→MANUAL；
  ABORTED 默认 MANUAL），**同步、不查 Trino**。
- API 与 UI 展示 `failure_class`，便于排障与告警路由。

#### 3.3.3 脚本与调度器

- `bin/scheduled-batch.sh`：读到 `failure_class` 后映射退出码（RETRYABLE → 3，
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
readiness_publish  →  readiness(PythonSensor)  →  ingest  →  transform  →  quality  →  publish
```

- `readiness_publish`：先跑一次 `--job readiness` 产出 `ops.data_readiness`；
  没有生产者时 Sensor 永远等不到信号。
- `readiness`：`PythonSensor` 轮询 `/api/batch/readiness/ingest?date={{ ds }}`，
  `mode="reschedule"`、`poke_interval=300`、`timeout` 按 SLA；未就绪继续等，
  503 不立即判死；超时走 `on_failure_callback`。
- 作业任务：`BashOperator` 调
  `bin/scheduled-batch.sh --job X --date "{{ ds }}" --kind daily --wait`。
- `max_active_runs=1`；`quality` 无重试；`publish` 只在前置全成功时运行。
- 新增 `dag_lakehouse_backfill.py`：参数 `logical_date`/`backfill_key`，`--kind backfill`，
  独立 pool（如 `lake_backfill`），与日常并行。
- `maintain` 保持独立 DAG，不挂日常链。
- 同步更新 `scheduler/README.md`（Airflow / DolphinScheduler / crontab）与 `bin/README.md`。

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

测试：`BatchJobServiceReconcileTest` 用内存 `RunStateStore` 覆盖「无归档 → FAILED」
「有归档 → 采纳」「连续失联才落终态」。压测插入 N 条过期 RUNNING，断言一个周期内收敛。

**验收**：`kill -9` 执行实例 → RUNNING 在一个对账周期内收敛为终态；大批失联时对账时长有界。

## 4. 变更清单汇总

### 4.1 状态库（`lake-service/src/main/resources/sql/state/`）

| 文件 | 内容 |
|---|---|
| `38_batch_runs_add_logical_date.sql` | `logical_date DATE` |
| `39_batch_runs_add_run_kind.sql` | `run_kind VARCHAR(16)` |
| `41_batch_runs_add_failure_class.sql` | `failure_class VARCHAR(16)`（40 已是 `batch_log_lines`） |
| `42_batch_runs_logical_index.sql` | `uq_batch_runs_logical` |

同步：`StateDbDdl`、`StateDbDdlTest`；`StateDbTables` 如新增表名再登记。

### 4.2 湖表 `ops`

| 文件 | 内容 |
|---|---|
| `sql/ddl/55_ops_data_readiness.sql` | 就绪信号表 |
| `sql/migrate/V5__ops_batch_runs_add_run_meta.sql` | archive 加 `logical_date/run_kind` |
| `sql/migrate/V6__ops_batch_runs_add_failure_class.sql` | archive 加 `failure_class` |
| `sql/migrate/_col_logical_date.sql` 等 | 列定义片段 |

同步：`LakeTables`、`Migrations`、`SqlResources`、`SqlResourcesTest`、`InitJob`；
`RunRecordWriter` 显式列清单。

### 4.3 Java

| 类型 | 位置 | 角色 |
|---|---|---|
| `ReadinessJob` | `spark-batch/.../job/` | 批作业 |
| `ReadinessService` | `server/batch/service/` | `@Service` |
| `ReadinessView` | `server/batch/model/` | 对外模型 |
| `RunKind` / `FailureClass` | `platform-common/.../batch/` | 枚举 |
| `RetryableJobException` / `BlockingJobException` | `platform-common/.../batch/` | 领域异常 |
| `BatchRun` / `BatchController` / `BatchJobService` / `JobCompletionService` | 现有 | 扩展 |

> 命名遵守 [NAMING.md](NAMING.md)：不新增 `Manager/Helper/Util/Impl`；字段不用
> `cfg/props/req/resp` 等缩写；`@Service` 必须以 `Service` 结尾。

### 4.4 脚本与调度器

`bin/scheduled-batch.sh`、`scheduler/dolphinscheduler/run_lake_job.sh`、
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
| A | G02.4 运行记录 + 提交契约 + 脚本 | — | 同日 daily/backfill 隔离、唯一约束 |
| B | G02.2 readiness 表 + `ReadinessJob` + `ReadinessService` + 接口 | A（日期语义） | 缺文件 → false；补齐 → true |
| C | G02.3 退出码 + `failure_class` + 脚本/DAG 重试策略 | B | 注入脏数据 → BLOCKING、下游不跑 |
| D | G02.1 DAG 重写 + 回填 DAG + 文档 | A/B/C | 依赖只改 DAG；就绪门生效 |
| E | G02.5 对账上限 + 指标 + 测试 | A | kill 实例后一个周期收敛 |

> 如果只能做一条：先 A。它不依赖真实上游、不碰 Spark 逻辑，却决定了 B/C 能不能正确按逻辑日关联。

## 7. 回归与验收命令

```bash
mvn -B -ntp validate
mvn -pl platform-common test
mvn -pl lake-service -am package            # JDK 21
bin/build.sh
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties
bin/smoke.sh

# 隔离
bin/scheduled-batch.sh --job ingest --date 2026-12-08 --kind daily --dry-run
bin/scheduled-batch.sh --job ingest --date 2026-12-08 --kind backfill --dry-run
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
