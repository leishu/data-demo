# PIPELINE_CALENDAR_DESIGN：源数据到达与处理监控（日期 × 层）

> 状态：**设计已定稿，未实现**（2026-12-11）。v2 同日修订：页面从"日历热力图"改为
> 「到达与处理监控」（KPI + 时间轴 + 明细表），并补 `bytes` / `arrived_ms` / 到期规则。
> v3 同日定稿：四项待拍板已落（主轴 `dt`、独立页、默认 14 日、`bytes`/`arrived_ms` 进 V10），
> 见 §13；仅"到期期限"一项仍需业务确认，且不阻塞 P0 开发（默认值可配）。
> 前置已落地：`bronze_orders.source_dt`（V9 / V9b）与 `sql/ingest/bronze_source_dt_accounting.sql`
> 入湖账——没有这两样，本设计的 ODS 行只能靠猜。
> 本文只定义要做什么、口径是什么、接口长什么样；不含实现，决策已定（§13），按 §10 分期落地。

## 1. 结论

现在这套系统对「数据」的认知粒度是**表**，对「时间」的认知粒度是**一个被显式传入的日期**，
两者之间的「天 × 层」是空的。补这一维不需要新表，只需要把已有事实按日期拼起来：

1. **不建第四份进度表。** 进度表一旦重跑、回填、`maintain` 压缩就会撒谎；Iceberg 元数据与
   `ops` 下的运行/质量记录永远不会。看板是**派生视图**，短 TTL 缓存，不落库。
2. **日期轴用业务日 `dt`，投递日 `source_dt` 只做旁注。** 三层能被同一个 `dt` 对齐；
   上游按投递批次落盘、我们按业务时间分区，把两个口径混在一个轴上一定会误判（§2.2）。
3. **`ops.data_readiness` 增加 `check_kind`，让「上游分布」由 `ReadinessJob --scan-all` 物化。**
   服务侧仍然只读 Trino，不引入「服务直接扫 HDFS/本地目录」的第二条链路。
4. **每格的状态由数据自己说，运行记录只做旁证。** 日更作业的 `logical_date` 是「运行日」，
   不是「被写的那一天」；拿它当存在性判据会把「日常窗口顺带写好的一天」判成没跑（§2.2 陷阱 3）。
5. **对账要能落到恒等式，不是"感觉差了几行"。** `gold.order_cnt` 之和 = `silver` 非取消行数，
   `gold.gmv` 之和 = `silver.amount` 之和；差额必须能拆成「重复事件 / 取消单 / 跨日搬迁 /
   窗口外未处理」四类，否则页面上的红黄格子无法行动（§4.4）。
6. **到达量用字节，不用行数。** 落地区 `FileStatus` 免费给出文件大小，重投也不改；bronze 行数在重投时
   翻倍。KPI 的环比、到达时间、端到端延迟全部走「到达」侧，入湖量只用来判断"处理到哪了"。
7. **页面顶部只放四个数字，且每个都标作用域。** 今日到达（按 `arrived_ms`）、覆盖业务日、未完成
   （处理中/失败/未开始）、应到未到（§4.5 的成文期限）。区间聚合与今日聚合是两个作用域，
   不许互相引用。

交付物是三样：`ReadinessJob --scan-all`、`GET /api/pipeline/calendar`（+ 单日详情）、
一个监控页（顶部 KPI + 一条时间轴 + 明细表，§7）。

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
`batches > 1` 打角标；行数不参与配色（§7.3）。

**陷阱 2：分区键 ≠ 落地日，迟到数据无法反推。**
bronze/silver 分区是 `days(event_time)`，落地区是 `dt=YYYY-MM-DD`。同一个 `dt=11-12` 目录里可能有
`event_time` 属于 11-11 的迟到事件。所以「上游这一天是否已入库」不能用 bronze 有没有这个分区来推，
只能用 `source_dt`（已经补上了）。反过来，「业务日 D 处理到哪一层」也不能看 `source_dt`。

**陷阱 3：`ops.batch_runs.logical_date` 是运行日，不是被写日。**
日常 `transform --days 7` 一次写入 7 天的 silver/gold，但运行记录只有一行、`logical_date` 是今天。
如果页面用「这一天有没有成功的 transform run」判断 DWD/ADS 是否存在，会把过去 6 天全判成「没跑」。
→ 存在性只看数据（§4.2），run 只显示「谁在什么时候写过」。
同理，`quality` 日常只检查今天，历史日期没有 `dq_results` 是正常的，不能显示成"质量缺失"。

**陷阱 4：到达量和到达时间，现在两处都没有出处。**
落地区只有"文件有多大、什么时候写的"，湖表里只有"多少行"。想要 KPI 上的"今日到达 70MB / 08:12"，
必须把 `bytes` 与 `arrived_ms` 从 `FileStatus` 抓下来存进库存（§5.3）；否则只能拿 bronze 行数冒充到达量，
而它一次重投就翻倍，环比会显示 +100%。

## 3. 设计原则

1. **派生而不落表。** 看板任何一格都必须能追到一条 SQL / 一张表；不引入需要"同步"的第四份状态。
2. **守住「服务只连 Trino」的边界。** 上游目录扫描留在 Spark 作业侧（它本来就持有 Hadoop 配置），
   服务不新增文件系统客户端。代价是上游分布有延迟，用 `checked_ms` + `STALE` 把延迟暴露出来。
3. **不可解释的数字不上页面。** 每格除了行数，还要给得出差额的分解；给不出就标 `UNKNOWN`。
4. **未知必须是未知。** 「没扫过」「读不到」「确实没有」是三种状态，不能都画成灰色空格。
5. **配色表达状态，不表达数量。** 数量用文字；颜色只回答"这一步好了没有"。

## 4. 口径定义

### 4.1 三个时间与两种量

看板最容易出错的地方是把「到达」和「处理」混成一个时间轴。这里明确四个概念，缺一个都会读错：

| 名称 | 取值 | 用在哪 |
|---|---|---|
| **业务日 `dt`** | `CAST(event_time AS DATE)`；silver 有 `dt` 列，gold 按 `dt` 分区 | 时间轴默认横轴；DWD/ADS 的格子 |
| **投递日 `source_dt`** | 落地区 `dt=` 目录名，入湖时解析进 bronze | ODS 的数量与批次 |
| **到达时间 `arrived_ms`** | 落地区的文件时间：有 `_SUCCESS` 取它的 mtime，否则取该目录内最新 parquet 的 mtime | 「到达日期」轴的归集键；端到端延迟的起点 |
| **处理完成时间 `done_ms`** | `max(gold.updated_at) where dt = D`（未到 ADS 时退回 silver 的 `max(updated_at)`） | 端到端延迟的终点 |

**两种量，绝不能混用：**

| 量 | 来源 | 性质 |
|---|---|---|
| **到达量 `bytes` / `files`** | 落地区 `FileStatus.getLen()` 求和 | 上游投递了多少。**重投不改它**（同一 `dt=` 目录不会因为再入湖一次而变大），所以可以做环比 |
| **入湖量 `ingestRows`** | bronze 按 `source_dt` 分组 | 入湖了多少行。**重投会翻倍**，不能做环比、不能当业务量 |

时间轴默认用 `dt`；切到「按到达日期」时，柱状图按 `arrived_ms` 的日期归集，阶段行仍按 `dt`——
这个切换的意义就是让人看见「今天到的那一批，覆盖了哪几个业务日」，两个轴不能同时按到达日归集，
否则迟到数据会从图上消失。

ODS 同时给 `ingestRows`（按 `source_dt`）和 `bizRows`（按 `event_time`），并显式标注二者差值是
迟到/早到——不把两个口径压成一个数字。

### 4.2 逐层事实与判据

| 层 | 存在性（数据） | 数量 | 批次/归属 | 新鲜度 |
|---|---|---|---|---|
| LANDING 上游落地 | `ops.data_readiness` 中 `check_kind='INVENTORY'` 的最新一行 | `file_count`、`bytes` | `run_id`（这批扫描） | `arrived_ms`（到达）、`checked_ms`（扫描） |
| ODS bronze | `source_dt = D` 的行，或 `event_time ∈ [D, D+1)` 的行 | `ingestRows` / `bizRows` / `distinctOrders` | `batches`、`lastRunId`、`lastIngest` | `max(ingest_time)` |
| DWD silver | `silver.dt = D` | `rows` | 最近写入的 run（按 `batch_runs` 关联 `logical_date`，仅旁证） | `max(updated_at)` |
| ADS gold | `gold.dt = D` | `rows`、`sum(order_cnt)`、`sum(gmv)` | 同上 | `max(updated_at)` |
| DQ | `ops.dq_results.logical_date = D` | 检查项数、失败数 | `run_id` | `checked_ms` |
| RUN | `ops.batch_runs.logical_date = D` | 运行数 | `status` / `failure_class` | `finished_ms` |

**「处理中」不在湖表里。** `ops.batch_runs` 只落终态（DDL 注释写明：进程被 kill 后没人收尾，
留 RUNNING 行会变永久脏数据），运行中的作业只存在于服务自己的状态库（`JdbcRunStateStore`）。
所以看板的「处理中」只能来自状态库，且只在作业运行期间出现；作业崩溃后它会回到「未处理」，
这是正确的语义，不是缺陷。这也是为什么「失败」不是一个漏斗阶段——它和「处理中」是互斥状态。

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

### 4.5 「应到未到」需要一个成文的期限，否则不要做红点

运维最关心的是"该到没到"，但"该到"不是数据事实，是**约定**。没有约定就做红点，等于把猜测当告警。
本设计的规则只有一条，且可配：

> 业务日 `D` 的落地目录应在 `D+1` 的 `platform.pipeline.arrival-deadline-hour`（UTC，默认 `6`）之前
> 出现且 `ready=true`；超过期限仍不满足 → `OVERDUE`。

选择理由：`GovernanceCatalog` 里三张表的新鲜度 SLA 都是 26 小时，`D+1 06:00 UTC` 正好落在 SLA 内；
现有夹具也是 D+1 上午落盘。**周末与节假日不特殊处理**（demo 数据每天都有）——真实业务要按日历排期，
那是排期系统的事，不该在页面里硬编码，写进 §12 风险。

配置语义：`arrival-deadline-hour` 取 `0–23` 表示"业务日 +1 天的该 UTC 小时"，取 **`-1` 表示不判到期**
（`expected` 恒为 false，顶部不出现红点，KPI 的 `overdue` 恒为 0）。之所以留这个开关：期限是业务约定，
业务还没认可时不配比配个猜的值安全——猜的期限会把"配置错误"变成"上游违约"，运维第一天就会去催一个
本来不该催的批次（§13.1）。

`OVERDUE` 不是格子状态（格子仍然只有 §4.3 那五种），而是**某一天的一个标记**：
`overdue = expected(now) && (cell[LANDING].status ∈ {NO_DATA, MISSING} || !ready)`。
只有 LANDING 参与判定：DWD/ADS 没跑完是"处理慢"，不该和"上游没到"混成一个红点，
否则运维会去催上游，而实际上是自己的作业挂了。

**库存过期时不判 `overdue`。** 判据是 `checked_ms` 落在 `2 × readiness-ttl-minutes` 内；过期就只显示
「库存未更新」，不报红点。否则 `--scan-all` 的调度一停，页面会把所有历史日期一起标红，
第一天就会被运维当成狼来了。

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

所以本设计包含一次 DDL 变更（`V10`），并且顺带补三列——它们都是 `FileStatus` 已经免费给出的字段，
不读文件内容：

```sql
ALTER TABLE ${catalog}.ops.data_readiness ADD COLUMNS (
  check_kind STRING COMMENT 'GATE=调度闸门（含 schema 校验）；INVENTORY=落地库存扫描',
  bytes      BIGINT COMMENT '落地区该目录下 parquet 字节数（到达量，重投不变）',
  arrived_ms BIGINT COMMENT '到达时刻：_SUCCESS 的 mtime，缺失时取最新 parquet 的 mtime'
);
```

- 老行为 `check_kind IS NULL`，读取侧按 `GATE` 处理（迁移不猜也不回填）。
- `ReadinessService.check()` 的 SQL 增加 `AND (check_kind = 'GATE' OR check_kind IS NULL)`，
  这是**行为不变的兼容条件**，必须与迁移同一个 PR，且补一条单测（库存行更晚也不能改变闸门结论）。
- 库存读取一律 `check_kind = 'INVENTORY'`。
- `bytes` / `arrived_ms` 为什么放在作业侧写而不是服务侧算：服务没有文件系统访问权（§3 原则 2），
  而 `listFiles` 的 `FileStatus` 本来就带 `getLen()` 和 `getModificationTime()`，不额外读一个字节。

`arrived_ms` 的可靠性取决于上游怎么写落地区：本地拷文件时 mtime 是生成时间，可能与实际投递时刻无关。
生产环境要求上游把 `_SUCCESS` 写在最后（现有 `platform.readiness.require-success-marker` 就是为此），
此时 `_SUCCESS` 的 mtime 就是可信的到达时刻。这条要写进入湖契约（`INGEST_CONTRACT.md`），
不能只在代码里默认。

备选方案是新建 `ops.landing_days` 表。否决理由：它是同一事实的第二份存放，两处口径迟早不一致；
而"库存"和"闸门"本来就共享 `(source, logical_date, file_count, checked_ms)` 这几个字段，
差别只在**生产者意图**，用一列表达比拆表便宜。

### 5.4 扫什么、写什么

- 列目录：`sourceUri/*/dt=YYYY-MM-DD/`，只认严格日期格式的目录名；其它目录忽略并打一行日志
  （不静默，避免"目录名写错就永远看不见"）。
- 每个目录一行：`file_count` = 非 `_` 开头的 `.parquet` 文件数；`bytes` = 这些文件的 `getLen()` 之和；
  `ready` = 目录存在且 `file_count >= platform.readiness.min-files`；`reason` 只在 `ready=false` 时写。
- `arrived_ms`：目录下有 `_SUCCESS` 取它的 mtime，否则取目录内最新 parquet 的 mtime；
  两者都没有（空目录）写 NULL，此时 `ready=false` 已经说明了问题。
- `_SUCCESS` 是否存在也写进 `reason`（即使没配 `require-success-marker`）：它决定了 `arrived_ms`
  是否可信，读侧需要这个信息才能判断"这天的到达时间能当真吗"。
- `--scan-depth files` 时 `latest_event_time` 写 NULL 并在日志里说明：
  它在 GATE 行里的语义是"抽样读到的最新事件时间"，库存模式不读文件就没有这个事实，
  填一个当前时间会污染"迟到多久"的判断。
- `--scan-depth sample` 时才复用现有的 schema 抽样与 `max(event_time)`，代价是每目录一次读。
- 目录为空（0 个 parquet）也要写一行 `ready=false`：**"上游建了目录但没落文件"本身就是要看的信息**。

### 5.5 读侧：每个日期取最新一次

库存是时间序列（每次扫描追加 N 行），读取必须收敛到"每天最新"：

```sql
WITH ranked AS (
  SELECT logical_date, ready, reason, file_count, bytes, arrived_ms,
         latest_event_time, checked_ms, run_id,
         row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
  FROM ${catalog}.ops.data_readiness
  WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date BETWEEN ? AND ?
)
SELECT logical_date, ready, reason, file_count, bytes, arrived_ms,
       latest_event_time, checked_ms, run_id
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
| `from` | 否 | `YYYY-MM-DD`，缺省 = `to - 13 天`（默认窗口 14 个业务日，§13） |
| `to` | 否 | `YYYY-MM-DD`，缺省 = 今天（UTC） |
| `source` | 否 | 缺省取 `lake.batch.ingest-source` 的目录名（与 `ReadinessService.sourceFor` 同一推导） |
| `axis` | 否 | `BIZ_DATE`（默认，固定）\| `ARRIVAL_DATE`：只影响服务端算 `kpi` 的归集口径，`days[]` 始终按业务日返回，切换由前端重排 |

校验：格式错误 → `400 CLIENT_BAD_REQUEST`；`from > to` 同上；跨度 > 92 天 → 400 并提示分批
（不是截断，截断会让人以为看全了）。未来日期允许查，返回 `NO_DATA` + `future=true`，由前端灰掉。

默认窗口取 14 个业务日（不是 30）：`dt` 相对到达日天然滞后一天，14 天够看清"最近两周有没有缺口"；
30 天留给快捷切换，92 天是硬上限。默认值只影响首屏，不影响口径——三档读的是同一条 SQL。

响应（只列关键字段，`cells` 按 LANDING→ODS→DWD→ADS 顺序，前端按序渲染）：

```json
{
  "source": "orders",
  "from": "2026-11-28",
  "to": "2026-12-11",
  "generatedAt": "2026-12-11T05:10:00Z",
  "warnings": [
    {"layer": "DWD", "code": "QUERY_FAILED", "message": "读 silver_orders 失败: ..."}
  ],
  "kpi": {
    "today": {"arrivedBytes": 73400320, "arrivedFiles": 96, "coveredBizDates": 1,
              "deltaPctVsYesterday": 12.4, "deltaBasis": "BYTES"},
    "range": {"bizDates": 14, "done": 11, "partial": 1, "missing": 1, "noData": 1,
              "failedRunDays": 2, "overdue": 1},
    "scan": {"lastScannedAt": "2026-12-11T04:00:00Z", "stale": false}
  },
  "days": [
    {
      "date": "2026-12-07",
      "future": false,
      "expected": true,
      "overdue": false,
      "cells": [
        {"layer": "LANDING", "status": "OK", "files": 12, "bytes": 9175040,
         "ready": true, "arrivedMs": 1796960400000, "arrivalBasis": "SUCCESS_MARKER",
         "checkedAt": "2026-12-11T04:00:00Z", "stale": false},
        {"layer": "ODS", "status": "OK", "ingestRows": 1200, "batches": 1,
         "bizRows": 1180, "distinctOrders": 1170, "lastRunId": "run-...", "lastIngestMs": 0},
        {"layer": "DWD", "status": "OK", "rows": 1170, "lastUpdatedMs": 0},
        {"layer": "ADS", "status": "OK", "rows": 42, "orderCnt": 1162, "gmv": 128000.00,
         "lastUpdatedMs": 0}
      ],
      "latency": {"arriveToDwdMs": 1440000, "arriveToAdsMs": 1560000},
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
- `arrivalBasis`：`SUCCESS_MARKER`（`_SUCCESS` 的 mtime，可信）/ `FILE_MTIME`（退回文件时间，可能不准）。
  前端在 `FILE_MTIME` 时给"到达时间仅供参考"，不要让人拿它做考核。
- `latency` 用**数据派生**的完成时刻算（silver/gold 的 `max(updated_at) − arrived_ms`），不用运行记录：
  一次日常 `transform` 覆盖 7 天，`batch_runs` 的 `logical_date` 只有一个，按它算延迟必然张冠李戴。
- `kpi.today` 与 `kpi.range` **作用域不同，字段不能互相引用**：前者按"到达日期 = 今天"归集（用
  `arrived_ms`），后者按"业务日落在区间内"归集（用 `dt`）。页面上每个数字的标题必须写明作用域，
  这是这类看板最常见的读错来源。
- `deltaPctVsYesterday` 只对 `bytes` 算：`ingestRows` 在重投时翻倍，拿它做环比会把重投读成增长。
- `run` / `dq` 是信号，不是层；前端渲染成时间轴下沿的两条细条（§7.1），不参与四层阶段。
- `dq.status`：`PASS` / `WARN`（有失败项但全是 WARN）/ `ERROR`（有 ERROR 失败项）/ `NOT_CHECKED`
  （该日没有 `logical_date=D` 的检查行）。全表口径（`logical_date IS NULL`）的检查不并入任何一天。

### 6.2 `GET /api/pipeline/days/{date}`

抽屉用。返回 `date`、`source`、四层格子的完整字段（含 `bytes` / `arrivedMs` / `arrivalBasis` / `latency`），外加：

- `runs[]`：该 `logical_date` 的运行（`run_id/job/status/exitCode/failureClass/durationMs/startedMs/finishedMs/message`），
  用于回答"这天到底跑过什么"；**作业耗时 `durationMs` 只在这里出现**，不要上主表（一次运行覆盖多天）；
- `dq[]`：该日的检查明细（`check/severity/observed/threshold/passed/detail/runId`）；
- `bronzeBatches[]`：按 `run_id` 分组的入湖明细（`runId/rows/firstIngest/lastIngest`），
  回答"重投了几次、每次多少"；
- `files[]`：该日落地区的文件清单（`name/bytes/modifiedMs`），单源单分区下这才是"可展开的明细"；
- `nextAction`：一句话 + 可复制的命令文本（如 `bin/dev-batch.sh --job ingest --backfill --logical-date 2026-12-01`）。
  只给文本，**不在页面触发作业**（触发是 `BATCH` 角色 + 队列/租约的既有路径，P2 再评估按钮）。

### 6.3 降级与错误

看板是只读观测面，**单层失败不应让整页打不开**：

- 某一层查询抛错 → 该层所有格子 `UNKNOWN`，`warnings` 加一条，HTTP 仍是 200；
- 四层全部失败 → 503 `QUERY_ENGINE_UNAVAILABLE`（这时页面没有任何可用信息，200 会误导）；
- `ops` 表还没建（没跑过 `init`）→ 按"该层无记录"处理：LANDING/ODS 等能查的先查，
  `batch_runs`/`dq_results` 缺失只影响信号行，`warnings` 说明原因。这沿用 `DqResultService`
  的旁路降级风格，但比它多一个 `warnings` 出口（否则用户分不清"全绿"和"没读到"）。

### 6.4 缓存、并发与成本

- 缓存：`(source, from, to)` → 结果，TTL 30s，`ConcurrentHashMap` + 单飞刷新。页面轮询 60s，
  代价可忽略；不用 `BatchHistoryService` 那套后台刷新 + 陈旧兜底，看板没有"作业刚结束要立刻可见"
  的强需求，30s 内的一致性足够。
- 线程：所有 Trino 调用走 `Mono.fromCallable(...).subscribeOn(blocking)`（与 `DqResultService` 一致），
  不阻塞事件循环。
- 成本：每次 6 条查询（LANDING 库存、ODS×2、DWD、ADS、RUNS、DQ；KPI 从同一份库存结果算，不额外查）。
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

-- KPI 今日到达：按到达时刻归集，**不按 dt**（§4.1 的作用域区分）
-- ranked_stock 就是 §5.5 的那个「每个日期最新一行」的 CTE，KPI 在服务里从同一份结果算，不额外查一次
SELECT coalesce(sum(bytes), 0) AS arrived_bytes, coalesce(sum(file_count), 0) AS arrived_files,
       count(DISTINCT logical_date) AS covered_biz_dates
FROM ranked_stock
WHERE arrived_ms >= ? AND arrived_ms < ?;

-- RUN / DQ：一次取区间，服务侧按 (date, job) 聚合
SELECT logical_date, run_id, job, status, exit_code, failure_class, started_ms, finished_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY started_ms;
SELECT logical_date, run_id, "check", severity, observed, threshold, detail, checked_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY checked_ms;
```

`dq_results.check` 是 SQL 关键字：Spark 侧写反引号、Trino 侧必须双引号（DDL 注释里已有约定，
`DqResultService` 也是这么写的），不要在这里退化成不加引号。

## 7. 页面

页面名「数据到达与处理监控」（`/pipeline`）。**独立页，不并进「数据治理」当 tab**（§13）：
治理页已有质量/资产/血缘/保留四块，再塞一张矩阵会把它变成杂物间；而这个页面的读法是
"先看缺口、再动手"，与治理页的"逐表体检"是两种任务。信息架构三层，每层只回答一个问题：

| 层 | 位置 | 回答 | 数据 |
|---|---|---|---|
| 状态条 + KPI | 顶部 | **今天到了多少、有没有该到没到** | `kpi.today` / `kpi.range` |
| 时间轴 | 左 | **是哪天的、处理到哪了** | `days[].cells` + 到达量 |
| 明细表 | 下 | **具体哪一行要动手** | `days[]` 全字段 + 抽屉 |

### 7.1 布局

```
┌ 状态条： 数据日期 12-10 · 08:12 到达 70MB/96 文件 · 已处理 ✓ 12:26 · 库存 13:00 · 最后更新 13:05 [刷新]
├ KPI ────────────────────────────────────────────────────────────────────────
│ 今日到达 70MB  ↑12%（按字节） │ 覆盖业务日 1 │ 未完成 3（处理中1/失败1/未开始1） │ 应到未到 1 ●
├ 左：一条时间轴（默认近 14 个业务日，可切 7/14/30/92）──────┬ 右：状态面板 ──────
│  到达量   ▁ ▂ ▃ ▅ ▇ ▅ ▃ ▂                              │ 已处理 27   90%    │
│  LANDING  ■ ■ ■ ■ ■ □ ■ ■                              │ 处理中  1    3%    │
│  ODS      ■ ■ ■ ■ ■ □ ■ ■                              │ 未开始  1    3%    │
│  DWD      ■ ■ ■ ■ ■ □ ■ ■                              │ 失败    1    3%    │
│  ADS      ■ ■ ■ ■ ■ □ ■ ■                              │ ─ 失败明细 ─────── │
│  RUN      · ✓ · ✓ · ✗ · ✓                              │ run-x transform    │
│  DQ       · · · · · · ✓ ·                              │ 点击 → 表格筛选     │
├ 明细表（一行一个业务日，可排序/筛选；行点击 → 抽屉）──────────────────────────
│ 数据日期 │ 到达时间 │ 到达量 │ 文件/批次 │ 状态 │ 完成时间 │ 耗时 │ 操作        │
└──────────────────────────────────────────────────────────────────────────────
```

与你给的方案的差异，逐条说明理由：

1. **「漏斗」改成堆叠条。** 未处理 / 处理中 / 已处理 / 失败是**互斥状态**，不是层层收窄的阶段，
   画成漏斗会暗示"失败是处理中的子集"，读者会去算一个不存在的转化率。堆叠条 + 百分比足够。
2. **左侧不是"柱状图 + 独立图表"，是一条共享 x 轴的时间轴。** 单源、一天一个 `dt` 分区时，
   柱状图和明细表是同一份窗口内的数字；再画一张独立图等于给同一批数据配两处口径。
   把"到达量"做成时间轴顶部的一排细柱、阶段格放在下面，同一个 x 轴，读法只有一条。
3. **右侧只放聚合 + 失败明细，不做"卡中卡"。** 状态面板的价值是"哪里出问题"，不是再展示一遍数量。
4. **明细表是主视图而不是附录。** 运维真正动手是在表里（看耗时、复制回填命令、跳日志）；
   时间轴负责"哪几天有问题"，表负责"这一行怎么办"。
5. **只保留四个 KPI，其中"覆盖业务日"允许长期是 1。** 单源单分区下它平时就是 1，只有发生迟到批次
   才会跳到 2 以上——它不是日常指标，是**迟到探测器**。如果上线两周后发现它从没变过，就把它降级
   成状态条上的一行文字，别占一张卡。

### 7.2 明细表：每一列都必须有来源

你给的列里有三处不能照抄：`分区数`、`处理完成时间`、`耗时`——前者的真实值恒为 1，后两者如果取
`batch_runs` 会张冠李戴（一次运行写多天）。换成下面这张表里的口径：

| 列 | 来源 | 说明 |
|---|---|---|
| 数据日期 | `dt` | 主键；`source_dt` 作为副标题（对不齐时标黄） |
| 到达时间 | `LANDING.arrivedMs` | `_SUCCESS` 的 mtime；`arrivalBasis=FILE_MTIME` 时标"参考" |
| 到达量 | `LANDING.bytes` / `files` | **不是行数**。行数只有入湖后才有，那是 `ingestRows`，重投会翻倍 |
| ~~分区数~~ → **文件/批次** | `files` / `batches` | 单源单分区下"分区数"恒为 1，没有信息量；批次数才有（>1 = 重投过） |
| 状态 | `cells` 归约 | 取"最靠后的非 OK 层"，并显示该层名（如 `ADS 有残差`） |
| 处理完成时间 | `gold.max(updated_at)`，未到 ADS 退回 `silver.max(updated_at)` | 数据派生，不用 `batch_runs.finished_ms`（一次运行覆盖多天） |
| 耗时 | `完成时间 − 到达时间` | 端到端延迟，不是作业耗时；作业耗时在抽屉里按 run 给 |
| 操作 | — | 查看详情 / 复制回填命令 / 跳日志；**不在此处触发作业** |

「可展开看分区级明细」→ 单源单分区下展开的是**文件清单 + 该日 run + DQ 明细**，
不是分区列表。文件名、字节、行数（若 `--scan-depth sample` 采过）就够定位问题了。

### 7.3 配色（dark 主题）

| 状态 | 颜色 | 说明 |
|---|---|---|
| `OK` | 青绿 | — |
| `PARTIAL` | 琥珀 | 有数据但对账有残差 |
| `MISSING` | 红 | 上游有、本层无 |
| `NO_DATA` | 深灰 | 这天本来没有 |
| `UNKNOWN` | 斜纹灰 | 未扫描/读不到，悬停说明原因 |
| `future` | 虚线框 | 未来日期 |
| `overdue` | 红点角标 | 只打在 LANDING 上（§4.5） |

数量不参与配色；`batches > 1` 用小三角，`run.failed` 用红点，`dq.status=ERROR` 用红点。
所有颜色都要有文字/图标冗余（色觉障碍可用），tooltip 给完整数字。

### 7.4 角色：现在不做双 Tab

你提的「运维/业务双视角」在真实组织里是对的，但这个仓库的现状不支持它：

- 权限只有 `QUERY / BATCH / AUDITOR / OPS`（`ApiAuthWebFilter.requiredRoles`），**没有"业务"这个角色**；
  默认 Tab 无从判断，只能让用户自己切，等于多一个开关而没有收益。
- 业务要的是"这天能不能用"，运维要的是"哪步坏了"——两者其实是**同一份数据的两种渲染**。
  现在拆两套页面，等于把口径复制两份，迟早漂移。

所以：**先做单页（运维向）**，把日历/月历作为同一个接口的第二种渲染（`view=matrix|calendar`），
P2 再按角色给默认视图。订阅通知（邮件/IM）不在本期范围：服务里没有通知设施，
`ops` 下也没有"告警事件"表，硬做只能靠前端定时轮询，那是假的订阅。

### 7.5 交互与刷新

- **筛选条件写进 URL**（`#/pipeline?from=&to=&axis=&status=&date=`），与现有 `#/jobs?run=` 一致：
  链接可分享、刷新不丢状态、下钻可回退。
- **联动**：点 KPI「未完成」→ 表格 `status!=OK`；点时间轴某格 → 抽屉 `date=D`；点失败明细 →
  表格 `status=FAILED`；所有联动只维护一份筛选状态（URL），组件不各自持有。
- **刷新**：默认 60s 轮询 + 手动刷新，顶部显示「最后更新 hh:mm」与「库存扫描于 hh:mm」。
  两者要分开显示——数据是新的不代表上游扫描是新的。
- **告警入口**：顶部红条由 `kpi.range.overdue` 计算（含日期列表），**不做告警历史**：
  系统里没有告警存储，历史记录要靠审计/日志另做，页面只回答"现在有没有"。
- **空态**：`warnings` 非空时在顶部显式列出（哪一层没读到），不要只在 console 里。

## 8. 代码落点与命名

| 新增 | 说明 |
|---|---|
| `lake-service/.../pipeline/service/PipelineCalendarService.java` | 用例编排：取数、拼装、KPI、缓存、降级 |
| `.../pipeline/model/PipelineCalendarView.java` | 响应（嵌套 `Kpi` / `Day` / `Cell` / `Latency` / `RunSignal` / `DqSignal` / `Reconciliation`） |
| `.../pipeline/model/PipelineDayView.java` | 单日详情 |
| `.../pipeline/model/PipelineStatus.java` | 状态枚举 + 判定（纯函数，单测主战场） |
| `.../controller/PipelineController.java` | 两个 GET，参数校验，`Mono.fromCallable` 包 blocking |
| `platform-common/.../sql/migrate/V10__ops_readiness_add_scan_columns.sql` | §5.3（`check_kind` / `bytes` / `arrived_ms`） |
| `lake-ui/src/views/PipelineView.vue` | 状态条 + KPI + 时间轴 + 明细表 + 抽屉 |
| `lake-ui/src/api.js` | `pipelineCalendar()` / `pipelineDay()` |
| `lake-ui/src/router.js` + `AppShell.vue` NAV | 新路由「到达与处理」 |

配套改动（不改会出错的地方）：

1. `Migrations` 增加 `addReadinessScanColumns`；`InitJob` / `EvolveJob` 的补列路径带上前提判断
   （列已存在则跳过），与 V9 同模式。
2. `ReadinessService.check()` 的 SQL 加 `GATE` 过滤 + 单测（§5.3）。
3. `ReadinessJob` 增加 `--scan-all` / `--scan-depth` 分支；`LakeJobs` 里该作业的运行语义/文案若按
   "单日闸门"描述，需补一句扫描模式说明（`LakeJobs` 是页面文案的单一事实源）。
4. `ApiAuthWebFilter.requiredRoles`：`/api/pipeline` 归入 `QUERY`（与 `/api/governance` 同级）。
5. 新配置项进 `conf/platform.properties` 与 `LakeProperties`：
   `platform.pipeline.arrival-deadline-hour`（默认 `6`，UTC；`-1` = 不判到期，§4.5）、
   `lake.pipeline.cache-seconds`（默认 `30`）。
   固定值不进代码常量——期限是业务约定，必须能在部署侧改（§13.1）。
6. `docs/ARCHITECTURE.md` §2 与 `AGENTS.md` 目录树补 `pipeline/` 包与文档链接。

## 9. 测试与验收

**单测（platform-common / lake-service）**

- `PipelineStatusTest`：§4.3 的优先级逐条覆盖，特别是
  「LANDING 无库存行 → UNKNOWN 而不是 NO_DATA」与「库存行更新但闸门结论不变」；
- 对账拆分：构造 `B_biz/B_ord/S/S_cancel/G_cnt` 的用例，断言 `dupEvents/cancelled/awaitingWindow/moved`
  四类分解与恒等式 1、2 的残差；
- KPI 作用域：同一份数据分别按 `arrived_ms` 与 `dt` 归集，断言今日/区间两个数字**不相等也不互相引用**
  （例如今天到的批次里含 2 个业务日：`today.coveredBizDates=2`，而 `range.bizDates` 不因此变化）；
- 到期判定：`D+1 06:00 UTC` 前不判 `overdue`、之后判、库存过期时不判、`arrival-deadline-hour=-1`
  时恒不判（§4.5 四条边界）；
- 窗口缺省：不传 `from`/`to` 时返回 14 个业务日（`from = to - 13`），且 `kpi.range.bizDates = days.length`；
- 参数校验：`from > to`、跨度 93 天、非法日期 → 400。

**集成（spark-batch）**

- 复用 `IcebergLocalRoundTripTest` 的夹具：写入两天数据、重投一天、制造一条迟到事件，
  然后断言 `--scan-all` 写入的库存行数 = 目录数、`bytes>0`、`arrived_ms` 非空、重投那天的 `batches = 2`；
- 同一个目录放一个晚于 parquet 的 `_SUCCESS`，断言 `arrived_ms` 取的是 `_SUCCESS` 的 mtime 而不是文件 mtime；
- `ReadinessService` 的兼容测试可在 `lake-service` 用假 `QueryResult` 直接喂两行（GATE 旧、INVENTORY 新），
  断言仍返回 GATE 的结论。

**手工验收清单**

1. 落地区删掉中间某天 → 该天 LANDING `NO_DATA`、下游 `NO_DATA`，不出现红格；
2. 有目录但 bronze 没入 → LANDING `OK`、ODS `MISSING`，抽屉给出 `ingest --backfill` 命令；
3. 同一夹具重投两次 → ODS 格 `batches=2`，行数翻倍但颜色、`bytes`、环比都不变；
4. 制造一条 `event_time` 早于窗口的迟到数据 → DWD 黄格 + `awaitingWindow>0`；
5. 跑一次失败的回填 → 该日 run 红点，但已有数据的状态不被改写；
6. 停掉 Trino → 页面 503，不是"全绿"；
7. `ops.data_readiness` 清空 → LANDING 全 `UNKNOWN`（文案"未扫描"），ODS 仍可判定；
8. 把系统时间调到 `D+1 06:00` 之后、`D` 的目录不存在 → 顶部红条 + 该日 LANDING 红点；
9. 只看 `arrivalBasis=FILE_MTIME` 的日期 → 到达时间旁有"参考"标记，不参与 SLA 结论。

## 10. 分期

| 期 | 内容 | 完成标志 |
|---|---|---|
| **P0** | `V10`（`check_kind`/`bytes`/`arrived_ms`）+ `ReadinessJob --scan-all` + `GET /api/pipeline/calendar`（含 `kpi`） | 用 curl 能拿到正确的 `date × layer` 矩阵与四个 KPI，口径单测全绿 |
| **P0** | `PipelineView.vue`：状态条 + KPI + 时间轴 + 明细表 + 抽屉 | 第一眼能答"今天到没到、覆盖几天、还有多少没处理、有没有该到没到" |
| **P1** | `--days 7` 改为读水位线（`max(source_dt)`）；`nextAction` 命令文案；`arrivalBasis` 进入湖契约 | 窗口从"猜"变成"定义"，到达时间可信 |
| **P1** | `dq_results` 的逐日覆盖：日常 quality 顺便给 `--days` 窗口内每天都写一条 | 历史日的 DQ 不再是空白 |
| **P2** | 月历视图（`view=calendar`）与角色默认视图；bronze 增加 `source_dt` 分区或日汇总；库存 retention | 业务可用、92 天窗口成本可控 |

P1 第一条依赖本设计的口径：水位线本身就是"上游最新一天"，与页面读的是同一个事实。

## 11. 非目标

- 不做实时（分钟级）刷新，不做推送；页面的 SLA 是"分钟级延迟可接受"。
- 不替代 `readiness` 闸门：闸门仍然是 fail-closed 的调度前置检查，页面是观测面，两者共用一张表但
  `check_kind` 分开。
- 不做多源自动发现：`source` 参数先只支持配置里的那一个，接口留参数是为了以后多上游，不是为了现在
  扫全盘。
- 不做"从页面修复数据"：只给命令文本，不触发作业。
- 不把 Iceberg 快照当日级事实：快照是表级，`GovernanceService` 的 `freshness` 继续只在资产页出现。
- **不做业务/运维双 Tab、不做订阅通知、不做告警历史**（理由见 §7.4）：没有业务角色可挂、没有通知设施、
  没有告警事件表。这三样都是独立需求，不该塞进这个页面顺带做。
- 不做"处理中"的细粒度进度（当前跑到第几个分区）：Spark 作业不上报进度，硬编一个百分比是假的。

## 12. 风险与已知限制

1. **全表扫描**：`GROUP BY source_dt`（bronze）与 `GROUP BY dt`（silver）都不裁剪。demo 规模无感，
   真实规模下是最先撞墙的地方；缓解是 30s 缓存 + 限制跨度，根治要动存储（§10 P2）。
2. **库存延迟**：`--scan-all` 不跑，LANDING 行就是 `UNKNOWN`。这是刻意的取舍，页面必须把"未扫描"
   写得足够显眼，否则会被读成"上游没数据"。
3. **`arrived_ms` 依赖上游写 `_SUCCESS`**：本地拷文件时 mtime 是生成时间，可能与投递时刻无关。
   `arrivalBasis=FILE_MTIME` 时页面必须标"参考"，且**不参与 SLA/overdue 结论**（§4.5 只认库存新鲜度，
   但真实投递延迟的判定要等 P1 把 `_SUCCESS` 写进入湖契约）。
4. **到期规则没有工作日历**：`D+1 06:00` 对每天都一样，周末/节假日照判。真实业务要按排期表，
   那是排期系统的事；在页面里硬编码节假日，会把"配置错误"伪装成"数据问题"。
5. **`data_readiness` 膨胀**：每次扫描追加 N 行。量级小，但没有 retention；P2 补按 `checked_ms` 的
   清理（并注意别把 GATE 行一起删了）。
6. **跨作业 `run_id` 不能对齐**：回填的 `run_id` 是按作业编的（`lake-backfill-<job>-<date>`），
   `ingest` 与 `transform` 拿不到同一个批次 ID（`G02_BACKFILL_DESIGN.md` §4.1 已记录）。
   所以页面只能按 `logical_date` 关联运行，不能按 `run_id` 串成 DAG；抽屉里要把这一点写成说明，
   免得有人拿 `run_id` 去 join 然后发现对不上。
7. **「处理中」来自状态库，不在湖表**：状态库重启或作业被 kill 后，这一格会回到"未处理"。
   这不是数据错误，但会让人以为作业从没跑过——抽屉里要能同时看到 `batch_runs` 的历史。
8. **`source_dt IS NULL` 的历史行**：迁移前无法归属的数据单独一行，`ingestRows` 里不含它们；
   抽屉里单列"未归属 N 行"，不并进任何一天。
9. **DST / 时区**：全部按 UTC（`platform.spark.timezone` 默认 UTC）。改时区等于改契约，必须同步
   本文与 `ARCHITECTURE.md`（与 G02 §3.1 同一约定）。

## 13. 决策记录

2026-12-11 评审落定，四项已决，不再是待议项：

| # | 项 | 决定 | 影响面 |
|---|---|---|---|
| 1 | 时间轴主轴 | **业务日 `dt`**。`ARRIVAL_DATE` 只作为可切换视图，柱子按 `arrived_ms` 归集、阶段行仍按 `dt`（§4.1）；默认值固定在 `BIZ_DATE` | 接口 `axis` 参数、KPI 归集口径、前端 x 轴 |
| 2 | 页面位置 | **独立页**「数据到达与处理监控」（`/pipeline`），不并进「数据治理」当 tab | 路由 + `AppShell` NAV、`/api/pipeline` 权限归属 |
| 3 | 默认窗口 | **14 个业务日**（`from = to - 13`），快捷档 7 / 14 / 30，硬上限 92 天 | §6.1 参数缺省、前端快捷项 |
| 4 | 库存列 | **`check_kind` + `bytes` + `arrived_ms` 一次加进 `V10`**，不拆成 P1 | §5.3 DDL、`ReadinessJob --scan-all`、KPI 的 MB 与到达时间 |

决定 1 的取舍值得留一句：切换视图是为了回答"今天到的那一批覆盖了哪几个业务日"，**不是**
把主轴换成投递日——迟到数据在投递日轴上仍然是"投在 D 日"、在业务日轴上才是"属于 D-1"，
两个问题不能共用一根轴（§2.2 陷阱 2）。

### 13.1 仍需确认（不阻塞 P0）

- **到期期限 `D+1 06:00 UTC` 是否成立**（`platform.pipeline.arrival-deadline-hour`，默认 `6`）。
  这个数一旦上页面就会变成考核依据，运维会按它被追责，所以由业务确认，不由实现默认。
  不阻塞开发的原因：它是**配置项**，先按 6 上线、页面按配置渲染；改成 8 或 10 只动
  `conf/platform.properties`，不动代码、不动接口形状。若业务没有明确期限，宁可先把
  `overdue` 的红点关掉（配 `arrival-deadline-hour=-1` 表示不限），也不要拿一个猜的时限去告警。

§10 的 P0 清单不依赖 13.1，可直接开工。
