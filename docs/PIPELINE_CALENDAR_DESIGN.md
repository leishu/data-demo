# PIPELINE_CALENDAR_DESIGN：日期 × 层的链路分布视图

> 状态：**设计待评审，未实现**（2026-12-11）。
> 前置已落地：`bronze_orders.source_dt`（V9 / V9b）与 `sql/ingest/bronze_source_dt_accounting.sql`
> 入湖账——没有这两样，本设计的 ODS 行只能靠猜。
> 本文只定义要做什么、口径是什么、接口长什么样；不含实现，评审通过后按 §10 分期落地。

## 1. 结论

现在这套系统对「数据」的认知粒度是**表**，对「时间」的认知粒度是**一个被显式传入的日期**，
两者之间的「天 × 层」是空的。补这一维不需要新表，只需要把已有事实按日期拼起来：

1. **不建第四份进度表。** 进度表一旦重跑、回填、`maintain` 压缩就会撒谎；Iceberg 元数据与
   `ops` 下的运行/质量记录永远不会。日历是**派生视图**，短 TTL 缓存，不落库。
2. **日期轴用业务日 `dt`，投递日 `source_dt` 只做旁注。** 三层能被同一个 `dt` 对齐；
   上游按投递批次落盘、我们按业务时间分区，把两个口径混在一个轴上一定会误判（§2.2）。
3. **`ops.data_readiness` 增加 `check_kind`，让「上游分布」由 `ReadinessJob --scan-all` 物化。**
   服务侧仍然只读 Trino，不引入「服务直接扫 HDFS/本地目录」的第二条链路。
4. **每格的状态由数据自己说，运行记录只做旁证。** 日更作业的 `logical_date` 是「运行日」，
   不是「被写的那一天」；拿它当存在性判据会把「日常窗口顺带写好的一天」判成没跑（§2.2 陷阱 3）。
5. **对账要能落到恒等式，不是"感觉差了几行"。** `gold.order_cnt` 之和 = `silver` 非取消行数，
   `gold.gmv` 之和 = `silver.amount` 之和；差额必须能拆成「重复事件 / 取消单 / 跨日搬迁 /
   窗口外未处理」四类，否则页面上的红黄格子无法行动（§4.4）。

交付物是三样：`ReadinessJob --scan-all`、`GET /api/pipeline/calendar`（+ 单日详情）、
一个日历热力图页面。

## 2. 现状：事实源齐了，缺的是聚合

### 2.1 三处事实源分别在回答什么

| 想回答的问题 | 现在的事实源 | 粒度 | 缺口 |
|---|---|---|---|
| 表还在不在、多久没更新 | `GovernanceService.assets` + `IcebergTableMetrics` | 表级 | 不知道「哪几天有」 |
| 某一天能不能开跑 | `ReadinessService.check(job, date)` ← `ops.data_readiness` | 点查 `(source, 单日)` | 要先告诉它日期；没人跑 `ReadinessJob` 就只有 STALE |
| 跑过什么、成没成 | `ops.batch_runs.logical_date` + `status` | 一次运行 | 一次运行可能写多天；也可能一天被写多次 |
| 质量过没过 | `ops.dq_results.logical_date` | 一次检查 | 全表口径的检查 `logical_date` 为 NULL，归不到任何一天 |
| 上游投了什么 | 落地区 `dt=` 目录 + `ops.data_readiness` | 单日 | 没有跨天清单；只有被点查过的那天才留下记录 |
| 入了湖多少、重投几次 | `ops.batch_runs` + `bronze.source_dt` / 入湖账 | 投递日 | 没有和下游对齐的轴 |

结论：不是没有事实，是**没有一个按天展开的入口**。`ReadinessJob` 的注释写得很清楚——它是
「发布一条信号」，不是「生成一张地图」；`--days 7` 的注释也写明它是「读取窗口，不是水位线」。
这两处都不是缺陷，只是它们不负责回答「有哪些天」。

### 2.2 三个会把页面做错的语义陷阱

**陷阱 1：重投会让行数翻倍，"业务量增长"是假的。**
bronze 是 `INSERT` 纯追加，同一批日期重投会整批再叠一份。任何按行数着色的热力图都会把一次重投
显示成一次业务高峰。→ 每个 ODS 格必须同时给 `ingestRows` 与 `batches`（`count(DISTINCT run_id)`），
`batches > 1` 打角标；行数不参与配色（§7.2）。

**陷阱 2：分区键 ≠ 落地日，迟到数据无法反推。**
bronze/silver 分区是 `days(event_time)`，落地区是 `dt=YYYY-MM-DD`。同一个 `dt=11-12` 目录里可能有
`event_time` 属于 11-11 的迟到事件。所以「上游这一天是否已入库」不能用 bronze 有没有这个分区来推，
只能用 `source_dt`（已经补上了）。反过来，「业务日 D 处理到哪一层」也不能看 `source_dt`。

**陷阱 3：`ops.batch_runs.logical_date` 是运行日，不是被写日。**
日常 `transform --days 7` 一次写入 7 天的 silver/gold，但运行记录只有一行、`logical_date` 是今天。
如果页面用「这一天有没有成功的 transform run」判断 DWD/ADS 是否存在，会把过去 6 天全判成「没跑」。
→ 存在性只看数据（§4.2），run 只显示「谁在什么时候写过」。
同理，`quality` 日常只检查今天，历史日期没有 `dq_results` 是正常的，不能显示成"质量缺失"。

## 3. 设计原则

1. **派生而不落表。** 日历任何一格都必须能追到一条 SQL / 一张表；不引入需要"同步"的第四份状态。
2. **守住「服务只连 Trino」的边界。** 上游目录扫描留在 Spark 作业侧（它本来就持有 Hadoop 配置），
   服务不新增文件系统客户端。代价是上游分布有延迟，用 `checked_ms` + `STALE` 把延迟暴露出来。
3. **不可解释的数字不上页面。** 每格除了行数，还要给得出差额的分解；给不出就标 `UNKNOWN`。
4. **未知必须是未知。** 「没扫过」「读不到」「确实没有」是三种状态，不能都画成灰色空格。
5. **配色表达状态，不表达数量。** 数量用文字；颜色只回答"这一步好了没有"。

## 4. 口径定义

### 4.1 两个日期

| 名称 | 取值 | 用在哪 |
|---|---|---|
| 业务日 `dt` | `CAST(event_time AS DATE)`；silver 有 `dt` 列，gold 按 `dt` 分区 | 日历的横轴、DWD/ADS 的格子 |
| 投递日 `source_dt` | 落地区 `dt=` 目录名，入湖时解析进 bronze | ODS 格的数量与批次；落地库存 |

横轴只用 `dt`。ODS 格同时给 `ingestRows`（按 `source_dt`）和 `bizRows`（按 `event_time`），
并显式标注二者差值是迟到/早到——不把两个口径压成一个数字。

### 4.2 逐层事实与判据

| 层 | 存在性（数据） | 数量 | 批次/归属 | 新鲜度 |
|---|---|---|---|---|
| LANDING 上游落地 | `ops.data_readiness` 中 `check_kind='INVENTORY'` 的最新一行 | `file_count` | `run_id` | `checked_ms` |
| ODS bronze | `source_dt = D` 的行，或 `event_time ∈ [D, D+1)` 的行 | `ingestRows` / `bizRows` / `distinctOrders` | `batches`、`lastRunId`、`lastIngest` | `max(ingest_time)` |
| DWD silver | `silver.dt = D` | `rows` | 最近写入的 run（按 `batch_runs` 关联 `logical_date`，仅旁证） | `max(updated_at)` |
| ADS gold | `gold.dt = D` | `rows`、`sum(order_cnt)`、`sum(gmv)` | 同上 | `max(updated_at)` |
| DQ | `ops.dq_results.logical_date = D` | 检查项数、失败数 | `run_id` | `checked_ms` |
| RUN | `ops.batch_runs.logical_date = D` | 运行数 | `status` / `failure_class` | `finished_ms` |

注意 `silver.dt` 是派生列、不是分区键：按它聚合**不会**触发分区裁剪（分区是 `days(event_time)`）。
当前规模可接受；数据量上来后要么改用 `event_time` 半开区间谓词先裁剪，要么给 silver 加 `dt` 分区
（属于存储变更，不在本期）。gold 按 `dt` 分区，聚合是裁剪的。

### 4.3 状态枚举与判定优先级

每格状态只取一个值，判定自上而下，先命中先返回：

| 优先级 | 状态 | 条件 | 含义 |
|---|---|---|---|
| 1 | `UNKNOWN` | 该层查询失败；或 LANDING 没有任何 INVENTORY 行 | 不知道，不等于没有 |
| 2 | `NO_DATA` | 本层 0 行，且上游也没有量（落地无文件 / 上一层 0 行） | 这天本来就没数据，不是故障 |
| 3 | `MISSING` | 本层 0 行，但上游有量（落地有文件 / 上一层有行） | 断链，要处理 |
| 4 | `PARTIAL` | 有行，但对账有残差（§4.4），或 LANDING 的 `ready=false` | 处理过但没对齐，要解释 |
| 5 | `OK` | 其余 | — |

`STALE` 不作为格子状态，而是 LANDING 格的一个标记：最新 INVENTORY 的 `checked_ms` 超过
`2 × readiness-ttl-minutes`（默认 180 分钟 → 6 小时）时，数量照显示、颜色降饱和并标「库存过期」。
运行失败同理，是角标（`run.failed=true`），不覆盖数据状态：一次失败的日常运行不代表这一天没数据，
但读者必须看得见。

### 4.4 跨层对账：把差额拆到能行动

对业务日 `D` 定义：

- `B_in(D)` = bronze 中 `source_dt = D` 的行数（投递量，重投会放大）
- `B_biz(D)` = bronze 中 `event_time ∈ [D, D+1)` 的行数
- `B_ord(D)` = 上述行去重后的 `order_id` 数
- `S(D)` = silver 中 `dt = D` 的行数；`S_cancel(D)` = 其中 `status = 'CANCELLED'`
- `G_cnt(D)` = `sum(gold.order_cnt) where dt = D`；`G_gmv(D)` = `sum(gold.gmv) where dt = D`
- `S_gmv(D)` = `sum(silver.amount) where dt = D and status <> 'CANCELLED'`

期望恒等式（都能从 `silver_to_gold.sql` 直接读出来：gold 的过滤条件是 `status <> 'CANCELLED'`）：

1. `G_cnt(D) = S(D) - S_cancel(D)`
2. `G_gmv(D) = S_gmv(D)`（decimal 比较留 0.01 容差）
3. `S(D) = B_ord(D)`，残差拆成三类：
   - `dupEvents = B_biz(D) - B_ord(D)`：同一订单多条事件（正常，MERGE 取最新）
   - `awaitingWindow = B_ord(D) - S(D)` 中「bronze 事件时间早于日常 `--days` 窗口」的部分：
     数据在 ODS、但从未进入 DWD，只能靠回填补（**这正是"有没有一步步处理"的答案**）
   - `moved = B_ord(D) - S(D)` 的其余部分：跨日搬迁/失败残留（红）

页面口径：恒等式 1、2 的残差为红；`awaitingWindow` 为黄并给"需回填"提示；`dupEvents` 为灰（正常）。
`sum(buyer_cnt)` 不参与对账——它是 `(dt, 商户, 品类)` 粒度去重，跨行相加得到的是人次。

## 5. 上游落地分布的物化：`ReadinessJob --scan-all`

### 5.1 为什么在作业侧扫

服务里塞一个 `LandingScanner` 能让上游分布实时，代价是服务第一次拥有"直接读落地目录"的能力：
权限、路径校验、`fixture` 白名单、HDFS 客户端生命周期全要重做一遍，而且一旦它和 `IngestSourceGuard`
的口径不一致，页面会展示一个 `ingest` 根本读不到的目录。这份实时性不值得。
`ReadinessJob` 已经持有 Hadoop 配置、`IngestSourceGuard` 校验和写入 `ops.data_readiness` 的代码，
扩一个模式是最小改动。

### 5.2 参数契约

| 参数 | 语义 |
|---|---|
| `--logical-date D` | 现状：只检查 `dt=D`，做 schema 抽样，写一条 `check_kind='GATE'` |
| `--scan-all` | 扫落地区全部 `dt=` 目录，每个目录一条 `check_kind='INVENTORY'`，不做 schema 抽样 |
| `--scan-depth files \| sample` | 默认 `files`；`sample` 时对每个目录抽样读 schema 与 `max(event_time)`（慢，按需） |

`--scan-all` 与 `--logical-date` 互斥，同时出现直接报错（沿用 `--days` 与逻辑日互斥的风格）。
`--scan-all` 下 `run_id` 仍由 `RunIds.resolve` 生成，**同一批扫描共用一个 run_id**，便于回看"这批库存是什么时候扫的"。

### 5.3 `check_kind`：不加这一列，闸门会被库存行污染

`ReadinessService.check()` 取的是 `(source, logical_date)` 按 `checked_ms DESC` 的第一条。如果
INVENTORY 行和 GATE 行混在一张表里不加区分，一次扫描会让闸门**跳过 schema 校验**直接放行：
库存行只数了文件、`ready=true`，但它比 GATE 行新，于是闸门读到它。这不是理论风险，是必然发生。

所以本设计包含一次 DDL 变更（`V10`）：

```sql
ALTER TABLE ${catalog}.ops.data_readiness ADD COLUMNS (
  check_kind STRING COMMENT 'GATE=调度闸门（含 schema 校验）；INVENTORY=落地库存扫描'
);
```

- 老行为 `check_kind IS NULL`，读取侧按 `GATE` 处理（迁移不猜也不回填）。
- `ReadinessService.check()` 的 SQL 增加 `AND (check_kind = 'GATE' OR check_kind IS NULL)`，
  这是**行为不变的兼容条件**，必须与迁移同一个 PR，且补一条单测（库存行更晚也不能改变闸门结论）。
- 库存读取一律 `check_kind = 'INVENTORY'`。

备选方案是新建 `ops.landing_days` 表。否决理由：它是同一事实的第二份存放，两处口径迟早不一致；
而"库存"和"闸门"本来就共享 `(source, logical_date, file_count, checked_ms)` 这几个字段，
差别只在**生产者意图**，用一列表达比拆表便宜。

### 5.4 扫什么、写什么

- 列目录：`sourceUri/*/dt=YYYY-MM-DD/`，只认严格日期格式的目录名；其它目录忽略并打一行日志
  （不静默，避免"目录名写错就永远看不见"）。
- 每个目录一行：`file_count` = 非 `_` 开头的 `.parquet` 文件数；`ready` = 目录存在
  且 `file_count >= platform.readiness.min-files`；`reason` 只在 `ready=false` 时写。
- `--scan-depth files` 时 `latest_event_time` 写 NULL 并在 `reason` 之外单独记日志说明：
  它在 GATE 行里的语义是"抽样读到的最新事件时间"，库存模式不读文件就没有这个事实，
  填一个当前时间会污染"迟到多久"的判断。
- `--scan-depth sample` 时才复用现有的 schema 抽样与 `max(event_time)`，代价是每目录一次读。
- 目录为空（0 个 parquet）也要写一行 `ready=false`：**"上游建了目录但没落文件"本身就是要看的信息**。

### 5.5 读侧：每个日期取最新一次

库存是时间序列（每次扫描追加 N 行），读取必须收敛到"每天最新"：

```sql
WITH ranked AS (
  SELECT logical_date, ready, reason, file_count, latest_event_time, checked_ms, run_id,
         row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC) AS rn
  FROM ${catalog}.ops.data_readiness
  WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date BETWEEN ? AND ?
)
SELECT logical_date, ready, reason, file_count, latest_event_time, checked_ms, run_id
FROM ranked WHERE rn = 1
```

不用 `GROUP BY + max(checked_ms)` 再 join 回原表：`checked_ms` 是毫秒，同一批扫描理论上有并列，
`row_number()` 的排序键可以再加 `run_id` 兜底，语义明确。

### 5.6 失败与量级

- 表不存在 / 写入失败 → 保持现在的 `RetryableJobException`（退出码 3）。库存写不进去，页面只会
  显示 `UNKNOWN`，不能让作业假装成功。
- 单个目录读失败（权限、损坏）→ 该目录写 `ready=false` + `reason`，不整体失败：一次扫描不应
  因为一天的数据坏了就丢掉其余 364 天。
- 量级：`源数 × 天数`，与 `data_readiness` 现有量级一致（注释里已写"很小"）。按 30 个源 × 3 年
  ≈ 3 万行/次扫描，仍在"小表"范围；若担心膨胀，P2 再加按 `checked_ms` 的 retention。

## 6. 接口契约

### 6.1 `GET /api/pipeline/calendar`

| 参数 | 必填 | 说明 |
|---|---|---|
| `from` | 否 | `YYYY-MM-DD`，缺省 = `to - 29 天` |
| `to` | 否 | `YYYY-MM-DD`，缺省 = 今天（UTC） |
| `source` | 否 | 缺省取 `lake.batch.ingest-source` 的目录名（与 `ReadinessService.sourceFor` 同一推导） |

校验：格式错误 → `400 CLIENT_BAD_REQUEST`；`from > to` 同上；跨度 > 92 天 → 400 并提示分批
（不是截断，截断会让人以为看全了）。未来日期允许查，返回 `NO_DATA` + `future=true`，由前端灰掉。

响应（只列关键字段，`cells` 按 LANDING→ODS→DWD→ADS 顺序，前端按序渲染）：

```json
{
  "source": "orders",
  "from": "2026-11-12",
  "to": "2026-12-11",
  "generatedAt": "2026-12-11T05:10:00Z",
  "warnings": [
    {"layer": "DWD", "code": "QUERY_FAILED", "message": "读 silver_orders 失败: ..."}
  ],
  "days": [
    {
      "date": "2026-12-07",
      "future": false,
      "cells": [
        {"layer": "LANDING", "status": "OK", "files": 12, "ready": true,
         "checkedAt": "2026-12-11T04:00:00Z", "stale": false},
        {"layer": "ODS", "status": "OK", "ingestRows": 1200, "batches": 1,
         "bizRows": 1180, "distinctOrders": 1170, "lastRunId": "run-...", "lastIngestMs": 0},
        {"layer": "DWD", "status": "OK", "rows": 1170, "lastUpdatedMs": 0},
        {"layer": "ADS", "status": "OK", "rows": 42, "orderCnt": 1162, "gmv": 128000.00,
         "lastUpdatedMs": 0}
      ],
      "run": {"count": 2, "failed": false, "lastStatus": "SUCCEEDED", "lastFinishedMs": 0},
      "dq": {"status": "PASS", "checks": 5, "failed": 0},
      "reconcile": {"dupEvents": 10, "cancelled": 8, "awaitingWindow": 0, "moved": 0,
                    "goldOrderCntDelta": 0, "goldGmvDelta": 0.00}
    }
  ]
}
```

字段语义补充：

- `cells[].status` 见 §4.3；`landing.status` 的 `UNKNOWN` 表示"没扫过"，前端文案必须写成
  「未扫描」而不是「无数据」。
- `run` / `dq` 是信号，不是层；前端渲染成两行细条（§7.1），不参与四层矩阵。
- `dq.status`：`PASS` / `WARN`（有失败项但全是 WARN）/ `ERROR`（有 ERROR 失败项）/ `NOT_CHECKED`
  （该日没有 `logical_date=D` 的检查行）。全表口径（`logical_date IS NULL`）的检查不并入任何一天。

### 6.2 `GET /api/pipeline/days/{date}`

抽屉用。返回 `date`、`source`、四层格子的完整字段，外加：

- `runs[]`：该 `logical_date` 的运行（`run_id/job/status/exitCode/failureClass/startedMs/finishedMs/message`），
  用于回答"这天到底跑过什么"；
- `dq[]`：该日的检查明细（`check/severity/observed/threshold/passed/detail/runId`）；
- `bronzeBatches[]`：按 `run_id` 分组的入湖明细（`runId/rows/firstIngest/lastIngest`），
  回答"重投了几次、每次多少"；
- `nextAction`：一句话 + 可复制的命令文本（如 `bin/dev-batch.sh --job ingest --backfill --logical-date 2026-12-01`）。
  只给文本，**不在页面触发作业**（触发是 `BATCH` 角色 + 队列/租约的既有路径，P2 再评估按钮）。

### 6.3 降级与错误

日历是只读观测面，**单层失败不应让整页打不开**：

- 某一层查询抛错 → 该层所有格子 `UNKNOWN`，`warnings` 加一条，HTTP 仍是 200；
- 四层全部失败 → 503 `QUERY_ENGINE_UNAVAILABLE`（这时页面没有任何可用信息，200 会误导）；
- `ops` 表还没建（没跑过 `init`）→ 按"该层无记录"处理：LANDING/ODS 等能查的先查，
  `batch_runs`/`dq_results` 缺失只影响信号行，`warnings` 说明原因。这沿用 `DqResultService`
  的旁路降级风格，但比它多一个 `warnings` 出口（否则用户分不清"全绿"和"没读到"）。

### 6.4 缓存、并发与成本

- 缓存：`(source, from, to)` → 结果，TTL 30s，`ConcurrentHashMap` + 单飞刷新。页面轮询 60s，
  代价可忽略；不用 `BatchHistoryService` 那套后台刷新 + 陈旧兜底，日历没有"作业刚结束要立刻可见"
  的强需求，30s 内的一致性足够。
- 线程：所有 Trino 调用走 `Mono.fromCallable(...).subscribeOn(blocking)`（与 `DqResultService` 一致），
  不阻塞事件循环。
- 成本：5 条查询/次（LANDING、ODS×2、DWD、ADS、RUNS、DQ，实际 6 条，ODS 两条）。
  其中只有「按 `source_dt` 汇总 bronze」和「按 `dt` 汇总 silver」是全表扫描，
  其余都能裁剪。92 天窗口下对 demo 规模无压力；真实规模下这两条是首个要优化的点（§12）。

### 6.5 SQL 口径草案

表名一律 `%s` 注入 + 标识符白名单校验（`[A-Za-z_][A-Za-z0-9_]*`，与 `ReadinessService` 同款），
日期一律 `?` 绑定：

```sql
-- DWD：按业务日（不裁剪，见 §4.2）
SELECT dt, count(*) AS row_cnt, max(updated_at) AS last_updated
FROM %s WHERE dt BETWEEN ? AND ? GROUP BY dt;

-- ADS：按分区（裁剪）
SELECT dt, count(*) AS row_cnt, sum(order_cnt) AS order_cnt,
       sum(gmv) AS gmv, max(updated_at) AS last_updated
FROM %s WHERE dt BETWEEN ? AND ? GROUP BY dt;

-- ODS-1：投递日口径（全表扫描；batch_cnt>1 即重投）
SELECT source_dt, count(*) AS ingest_rows, count(DISTINCT run_id) AS batches,
       count(DISTINCT order_id) AS distinct_orders,
       max(ingest_time) AS last_ingest, max_by(run_id, ingest_time) AS last_run_id
FROM %s WHERE source_dt BETWEEN ? AND ? GROUP BY source_dt;

-- ODS-2：业务日口径（event_time 半开区间，可裁剪）
SELECT CAST(event_time AS DATE) AS dt, count(*) AS biz_rows,
       count(DISTINCT order_id) AS distinct_orders
FROM %s
WHERE event_time >= CAST(? AS TIMESTAMP) AND event_time < CAST(? AS TIMESTAMP)
GROUP BY 1;

-- RUN / DQ：一次取区间，服务侧按 (date, job) 聚合
SELECT logical_date, run_id, job, status, exit_code, failure_class, started_ms, finished_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY started_ms;
SELECT logical_date, run_id, "check", severity, observed, threshold, detail, checked_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY checked_ms;
```

`dq_results.check` 是 SQL 关键字：Spark 侧写反引号、Trino 侧必须双引号（DDL 注释里已有约定，
`DqResultService` 也是这么写的），不要在这里退化成不加引号。

## 7. 页面

### 7.1 布局

新页面「链路日历」（`/pipeline`），主体是一张**行=阶段、列=日期**的热力图：

```
             11-12 11-13 11-14 ... 12-10 12-11
上游落地      ■     ■     □         ■     ■
ODS 入湖      ■     ■     □         ■!    ■
DWD 明细      ■     ■     □         ■     ■
ADS 汇总      ■     ■     □         ■     ■
运行          ·     ✓     ·         ✓     ✗
质量          ·     ·     ·         ✓     ·
```

- 一行一层，从上到下就是数据流的顺序；**缺口是一列空的格子**，一眼能数出来。
- 表格要读 30 行才看得出缺哪天，热力图不用——这是选热力图而不是表格的唯一理由。
- 点格子 → 右侧抽屉（`GET /api/pipeline/days/{date}`）：该日运行、入湖批次、对账差额、DQ 明细、
  `nextAction` 命令。
- 顶部：日期范围选择（快捷项 7/30/92 天）、源选择、图例、以及"库存扫描于 …（过期）"提示。
- 底部：一段固定说明，写清 `dt` 与 `source_dt` 的区别和"ODS 行数含重复"——否则这张图迟早被当成
  业务量报表。

### 7.2 配色（dark 主题）

| 状态 | 颜色 | 说明 |
|---|---|---|
| `OK` | 青绿 | — |
| `PARTIAL` | 琥珀 | 有数据但对账有残差 |
| `MISSING` | 红 | 上游有、本层无 |
| `NO_DATA` | 深灰 | 这天本来没有 |
| `UNKNOWN` | 斜纹灰 | 未扫描/读不到，鼠标悬停说明原因 |
| `future` | 虚线框 | 未来日期 |

数量不参与配色；`batches > 1` 用右上角小三角标记，`run.failed` 用红点，`dq.status=ERROR` 用红点。
所有颜色必须同时有文字/图标冗余（色盲可用），tooltip 里给完整数字。

## 8. 代码落点与命名

| 新增 | 说明 |
|---|---|
| `lake-service/.../pipeline/service/PipelineCalendarService.java` | 用例编排：取数、拼装、缓存、降级 |
| `.../pipeline/model/PipelineCalendarView.java` | 日历响应（嵌套 `Day` / `Cell` / `RunSignal` / `DqSignal` / `Reconciliation`） |
| `.../pipeline/model/PipelineDayView.java` | 单日详情 |
| `.../pipeline/model/PipelineStatus.java` | 状态枚举 + 判定（纯函数，单测主战场） |
| `.../controller/PipelineController.java` | 两个 GET，参数校验，`Mono.fromCallable` 包 blocking |
| `platform-common/.../sql/migrate/V10__ops_readiness_add_check_kind.sql` | §5.3 |
| `lake-ui/src/views/PipelineView.vue` | 热力图 + 抽屉 |
| `lake-ui/src/api.js` | `pipelineCalendar()` / `pipelineDay()` |
| `lake-ui/src/router.js` + `AppShell.vue` NAV | 新路由「链路日历」 |

配套改动（不改会出错的地方）：

1. `Migrations` 增加 `addReadinessCheckKind`；`InitJob` / `EvolveJob` 的补列路径带上前提判断
   （列已存在则跳过），与 V9 同模式。
2. `ReadinessService.check()` 的 SQL 加 `GATE` 过滤 + 单测（§5.3）。
3. `ReadinessJob` 增加 `--scan-all` 分支；`LakeJobs` 里该作业的运行语义/文案若按"单日闸门"描述，
   需补一句扫描模式说明（`LakeJobs` 是页面文案的单一事实源）。
4. `ApiAuthWebFilter.requiredRoles`：`/api/pipeline` 归入 `QUERY`（与 `/api/governance` 同级）。
5. `docs/ARCHITECTURE.md` §2 与 `AGENTS.md` 目录树补 `pipeline/` 包与文档链接。

## 9. 测试与验收

**单测（platform-common / lake-service）**

- `PipelineStatusTest`：§4.3 的优先级逐条覆盖，特别是
  「LANDING 无库存行 → UNKNOWN 而不是 NO_DATA」与「库存行更新但闸门结论不变」；
- 对账拆分：构造 `B_biz/B_ord/S/S_cancel/G_cnt` 的用例，断言 `dupEvents/cancelled/awaitingWindow/moved`
  四类分解与恒等式 1、2 的残差；
- 参数校验：`from > to`、跨度 93 天、非法日期 → 400。

**集成（spark-batch）**

- 复用 `IcebergLocalRoundTripTest` 的夹具：写入两天数据、重投一天、制造一条迟到事件，
  然后断言 `--scan-all` 写入的库存行数 = 目录数、重投那天的 `batches = 2`；
- `ReadinessService` 的兼容测试可在 `lake-service` 用假 `QueryResult` 直接喂两行（GATE 旧、INVENTORY 新），
  断言仍返回 GATE 的结论。

**手工验收清单**

1. 落地区删掉中间某天 → 该天 LANDING `NO_DATA`、下游 `NO_DATA`，不出现红格；
2. 有目录但 bronze 没入 → LANDING `OK`、ODS `MISSING`，抽屉给出 `ingest --backfill` 命令；
3. 同一夹具重投两次 → ODS 格 `batches=2`，行数翻倍但颜色不变；
4. 制造一条 `event_time` 早于窗口的迟到数据 → DWD 黄格 + `awaitingWindow>0`；
5. 跑一次失败的回填 → 该日 run 红点，但已有数据的状态不被改写；
6. 停掉 Trino → 页面 503，不是"全绿"；
7. `ops.data_readiness` 清空 → LANDING 全 `UNKNOWN`（文案"未扫描"），ODS 仍可判定。

## 10. 分期

| 期 | 内容 | 完成标志 |
|---|---|---|
| **P0** | `V10 check_kind` + `ReadinessJob --scan-all` + `GET /api/pipeline/calendar` | 用 curl 能拿到正确的 `date × layer` 矩阵，口径单测全绿 |
| **P0** | `PipelineView.vue` 热力图 + 抽屉（详情接口） | 缺口一眼可见，点格子能看到 run/DQ/对账 |
| **P1** | `--days 7` 改为读水位线（`max(source_dt)`）；`nextAction` 命令文案 | 窗口从"猜"变成"定义" |
| **P1** | `dq_results` 的逐日覆盖：日常 quality 顺便给 `--days` 窗口内每天都写一条 | 历史日的 DQ 不再是空白 |
| **P2** | bronze 增加 `source_dt` 分区或日汇总，消掉全表扫描；retention 清理旧库存行 | 92 天窗口的查询成本可控 |

P1 第一条依赖本设计的口径：水位线本身就是"上游最新一天"，与日历读的是同一个事实。

## 11. 非目标

- 不做实时（分钟级）刷新，不做推送；日历的 SLA 是"分钟级延迟可接受"。
- 不替代 `readiness` 闸门：闸门仍然是 fail-closed 的调度前置检查，日历是观测面，两者共用一张表但
  `check_kind` 分开。
- 不做多源自动发现：`source` 参数先只支持配置里的那一个，接口留参数是为了以后多上游，不是为了现在
  扫全盘。
- 不做"从页面修复数据"：只给命令文本，不触发作业。
- 不把 Iceberg 快照当日级事实：快照是表级，`GovernanceService` 的 `freshness` 继续只在资产页出现。

## 12. 风险与已知限制

1. **全表扫描**：`GROUP BY source_dt`（bronze）与 `GROUP BY dt`（silver）都不裁剪。demo 规模无感，
   真实规模下是最先撞墙的地方；缓解是 30s 缓存 + 限制跨度，根治要动存储（§10 P2）。
2. **库存延迟**：`--scan-all` 不跑，LANDING 行就是 `UNKNOWN`。这是刻意的取舍，页面必须把"未扫描"
   写得足够显眼，否则会被读成"上游没数据"。
3. **`data_readiness` 膨胀**：每次扫描追加 N 行。量级小，但没有 retention；P2 补按 `checked_ms` 的
   清理（并注意别把 GATE 行一起删了）。
4. **跨作业 `run_id` 不能对齐**：回填的 `run_id` 是按作业编的（`lake-backfill-<job>-<date>`），
   `ingest` 与 `transform` 拿不到同一个批次 ID（`G02_BACKFILL_DESIGN.md` §4.1 已记录）。
   所以日历只能按 `logical_date` 关联运行，不能按 `run_id` 串成 DAG；抽屉里要把这一点写成说明，
   免得有人拿 `run_id` 去 join 然后发现对不上。
5. **`source_dt IS NULL` 的历史行**：迁移前无法归属的数据单独一行，`ingestRows` 里不含它们；
   抽屉里单列"未归属 N 行"，不并进任何一天。
6. **DST / 时区**：全部按 UTC（`platform.spark.timezone` 默认 UTC）。改时区等于改契约，必须同步
   本文与 `ARCHITECTURE.md`（与 G02 §3.1 同一约定）。

## 13. 待拍板

1. **横轴确认**：业务日 `dt` 为主轴、`source_dt` 只做 ODS 旁注（§4.1）——如果更关心"上游投递履约"，
   可以加一个切换开关，但默认不该是它。
2. **页面位置**：独立页「链路日历」，还是并进「数据治理」当一个 tab？我倾向独立页——治理页已经有
   质量/资产/血缘/保留四块，再加一张矩阵会把它变成杂物间。
3. **默认窗口**：30 天是否够；跨度上限 92 天是否合适。
4. **`nextAction` 是否要按钮**：先只给文本（§6.2）。如果确实需要一键回填，得先解决"谁能点"
   （`BATCH` 角色）和"点了会不会和日常抢租约"（`PipelineLease` 已能串行化，但 UI 要能表达排队）。
