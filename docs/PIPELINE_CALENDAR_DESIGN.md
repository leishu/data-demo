# PIPELINE_CALENDAR_DESIGN：源数据到达与处理监控（日期 × 层）

> 状态：**P0-1 ~ P0-4、P1 三条、P2 全部实现**（2026-12-14）；库存扫描的定时入口也接上了
> （`scheduler/airflow/dag_lakehouse_inventory.py`，§5.2.1），页面只读消费，没有任何"文档写了、没人调用"的
> 环节。v2 同日修订：页面从"日历热力图"改为
> 「到达与处理监控」（KPI + 时间轴 + 明细表），并补 `bytes` / `arrived_ms` / 到期规则。
> v3 同日定稿：四项待拍板已落（主轴 `dt`、独立页、默认 14 日、`bytes`/`arrived_ms` 进 V10），
> 见 §13；仅"到期期限"一项仍需业务确认，且不阻塞 P0 开发（默认值可配）。
> v4 同日按逐条核实修正 8 处：触发路径（`readiness-scan` 作业名）、`arrival_basis` 独立列、
> 目录 pattern 多一层、查询计数、对账口径（改成以 `T(D)` 为事实）、示例时间戳互不相符、
> 取消单归属、轮询与缓存节奏。**其中三处是上一版写下去会直接做错的**（§13 第二张表）。
> v5 同日补 P0 的前置条件：基表 DDL 与 `V10` 必须同构（否则新环境首跑就缺列）、`writeReadiness`
> 要提成共用 writer 且 `GATE` 行写 `check_kind`、`92` 必须是单一常量、P0-1→P0-2 不能并行（§10）。
> 前置已落地：`bronze_orders.source_dt`（V9 / V9b）与 `sql/ingest/bronze_source_dt_accounting.sql`
> 入湖账——没有这两样，本设计的 ODS 行只能靠猜。
> v6（2026-12-12）P0-1~P0-3 落地，同时把三处「写下去会和本文不一致」的地方按本文收紧：
> LANDING 的 `STALE` 阈值用 `2 × readiness-ttl`（与 `kpi.scan.stale` 同一条线）、库存**整批一次 append**
> （一次扫描一个 `checked_ms`，不再 92 次提交）、单目录读失败只影响该天且「整窗读不到」判作业失败；
> 另把 §6.1 示例里的 `overdue` 改回 `false`，与 §4.5 的公式对齐（原文示例与公式互相矛盾）。
> v7（2026-12-12）P0-4 页面落地：`#/pipeline`（状态条 + 四张 KPI + 共享时间轴 + 明细表 + 单日抽屉），
> 只消费 P0-3 的接口形状，不在前端重算口径；`axis=ARRIVAL_DATE` 仅重排柱状图分组，阶段行仍按业务日。
> v8（2026-12-12）P1 第一条落地：日常 `ingest` 的窗口不再猜「最近 7 天」，改为从 bronze 的
> `max(source_dt)` 水位线之后增量读（`--days` 保留为显式覆盖，无水位线时回退 7 天；水位线已追平今天则成功跳过）；
> `nextAction` 的回填命令补上 `--backfill-key`（原命令缺它，复制到 CLI 会被 `RunIds.resolveBackfill` 直接拒绝）。
> v9（2026-12-13）P1 第二条落地：日常 `quality` 对 `--days` 窗口内**每个有数据（bronze ∪ silver）的日子**写一组检查
> （`logical_date=D`），历史日不再空白；没有数据的日子跳过、不写假 PASS；`gold_row_count` 仍是全表口径（`NULL`）。
> v10（2026-12-13）P1 第三条落地：`retention` 作业按 `checked_ms` 清理 `ops.data_readiness`，只留最近 30 天
> （`platform.pipeline.readiness-retention-days` 可改），且只删 `check_kind='INVENTORY'`——GATE 行与最新一批库存不受影响。
> v11（2026-12-14）P2 落地：月历视图（`view=CALENDAR`）+ 角色默认视图（§6.1 / §7.4）；
> 存储侧做分区演进——bronze 加 `source_dt`、silver 加 `dt` 身份分区（§5.7），把 §12.1 的三条大范围扫描
> 压到「窗口内」；两条都靠 `InitJob` 幂等演进老表（`V11` / `V12`）。
> 本文只定义要做什么、口径是什么、接口长什么样；决策已定（§13），按 §10 分期落地。

## 1. 结论

现在这套系统对「数据」的认知粒度是**表**，对「时间」的认知粒度是**一个被显式传入的日期**，
两者之间的「天 × 层」是空的。补这一维不需要新表，只需要把已有事实按日期拼起来：

1. **不建第四份进度表。** 进度表一旦重跑、回填、`maintain` 压缩就会撒谎；Iceberg 元数据与
   `ops` 下的运行/质量记录永远不会。看板是**派生视图**，短 TTL 缓存，不落库。
2. **日期轴用业务日 `dt`，投递日 `source_dt` 只做旁注。** 三层能被同一个 `dt` 对齐；
   上游按投递批次落盘、我们按业务时间分区，把两个口径混在一个轴上一定会误判（§2.2）。
3. **`ops.data_readiness` 增加 `check_kind`，让「上游分布」由一个只读作业 `readiness-scan` 物化。**
   服务侧仍然只读 Trino，不引入「服务直接扫 HDFS/本地目录」的第二条链路。
   注意：**触发路径必须先解决**——服务只能提交作业名，没有 argv 通道，所以用「新作业名」而不是
   「给 readiness 加 `--scan-all` 开关」（§5.2.1）。
4. **每格的状态由数据自己说，运行记录只做旁证。** 日更作业的 `logical_date` 是「运行日」，
   不是「被写的那一天」；拿它当存在性判据会把「日常窗口顺带写好的一天」判成没跑（§2.2 陷阱 3）。
5. **对账要能落到恒等式，不是"感觉差了几行"。** `gold.order_cnt` 之和 = `silver` 非取消行数，
   `gold.gmv` 之和 = `silver.amount` 之和；跨层差额按事件归属拆成「重复事件 / 跨日搬出 /
   迟到未处理 / 该处理却没处理 / silver 落后」五类，只有"该处理却没处理"是红（§4.4）。
6. **到达量用字节，不用行数。** 落地区 `FileStatus` 免费给出文件大小，重投也不改；bronze 行数在重投时
   翻倍。KPI 的环比、到达时间、端到端延迟全部走「到达」侧，入湖量只用来判断"处理到哪了"。
7. **页面顶部只放四个数字，且每个都标作用域。** 今日到达（按 `arrived_ms`）、覆盖业务日、有缺口的日数
   （断链 / 残差 / 未扫描）、应到未到（§4.5 的成文期限）。区间聚合与今日聚合是两个作用域，
   不许互相引用。

交付物是四样，且有先后依赖（§10）：`ops.data_readiness` 的基表与迁移各补四列（缺一处就会在
"新环境首跑"或"老库升级"其中一边炸）、只读作业 `readiness-scan`（INVENTORY 模式，作业名即触发）、
`POST /api/pipeline/calendar`（+ 单日详情）、一个监控页（顶部 KPI + 一条时间轴 + 明细表，§7）。

## 2. 现状：事实源齐了，缺的是聚合

### 2.1 三处事实源分别在回答什么

| 想回答的问题 | 现在的事实源 | 粒度 | 缺口 |
|---|---|---|---|
| 表还在不在、多久没更新 | `GovernanceService.assets` + `IcebergTableMetrics` | 表级 | 不知道「哪几天有」 |
| 某一天能不能开跑 | `ReadinessService.check(job, date)` ← `ops.data_readiness` | 点查 `(source, 单日)` | 要先告诉它日期；没人跑 `readiness` 这天的闸门信号就只有 STALE |
| 跑过什么、成没成 | `ops.batch_runs.logical_date` + `status` | 一次运行 | 一次运行可能写多天；也可能一天被写多次 |
| 质量过没过 | `ops.dq_results.logical_date` | 一次检查 | 日常逐日覆盖窗口内有数据的日子；全表口径的 `gold_row_count` 仍为 NULL，归不到任何一天 |
| 上游投了什么 | 落地区 `dt=` 目录 + `ops.data_readiness` | 单日 | 没有跨天清单；只有被点查过的那天才留下记录 |
| 入了湖多少、重投几次 | `ops.batch_runs` + `bronze.source_dt` / 入湖账 | 投递日 | 没有和下游对齐的轴 |

结论：不是没有事实，是**没有一个按天展开的入口**。`ReadinessJob` 的注释写得很清楚——它是
「发布一条信号」，不是「生成一张地图」；`--days` 曾只是「读取窗口，不是水位线」，P1 起日常窗口
改由 bronze 的 `max(source_dt)` 水位线定义（`--days` 仅作显式覆盖）。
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
同理，`quality` 日常按 `--days` 窗口逐日写 `dq_results`（只写有数据（bronze ∪ silver）的日子），历史日不再因为
「只检查今天」而空白；没有数据的日子没有 DQ 行，页面应显示「未检查」而不是「PASS」或「质量缺失」。

**陷阱 4：到达量和到达时间，现在两处都没有出处。**
落地区只有"文件有多大、什么时候写的"，湖表里只有"多少行"。想要 KPI 上的"今日到达 70MB / 08:12"，
必须把 `bytes` 与 `arrived_ms` 从 `FileStatus` 抓下来存进库存（§5.3）；否则只能拿 bronze 行数冒充到达量，
而它一次重投就翻倍，环比会显示 +100%。

## 3. 设计原则

1. **派生而不落表。** 看板任何一格都必须能追到一条 SQL / 一张表；不引入需要"同步"的第四份状态。
2. **守住「湖侧数据只经 Trino」的边界。** 上游目录扫描留在 Spark 作业侧（它本来就持有 Hadoop 配置），
   服务不新增文件系统客户端、不直连湖存储。代价是上游分布有延迟，用 `checked_ms` + `STALE` 把延迟暴露出来。
   唯一的例外是 `kpi.running`：它在服务自己的状态库（`lake_batch.batch_runs`）里，与湖无关，
   也和页面其他数字不同源——所以它在界面上是单独一行文字，不是一个格子。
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
| **首次完成 `first_done_ms`** | `ops.layer_writes` 里该业务日该层最早一条 `first_done=true` 的写入事件，由 transform 写完一层后按 `(logical_date, layer, run_id)` 追加 | 「到达 → 完成」的终点；端到端延迟用它（§4.7） |
| **分区最近写入 `updated_at`** | `max(silver.updated_at)` / `max(gold.updated_at)` | **只能回答「最后一次有人写它是几点」**；没有首次完成记账时退回它，并在页面上标注 |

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
| DWD silver | `silver.dt = D` | `rows` | 最近写入的 run（按 `batch_runs` 关联 `logical_date`，仅旁证） | `max(updated_at)`；完成时刻见 §4.7 |
| ADS gold | `gold.dt = D` | `rows`、`sum(order_cnt)`、`sum(gmv)` | 同上 | `max(updated_at)`；完成时刻见 §4.7 |
| DQ | `ops.dq_results.logical_date = D` | 检查项数、失败数 | `run_id` | `checked_ms` |
| RUN | `ops.batch_runs.logical_date = D` | 运行数 | `status` / `failure_class` | `finished_ms` |

**ODS 的两组数来自两条不同的查询，可用性必须分开判。** `ingestRows`/`batches`/`lastRunId`
来自入湖账（#3，按 `source_dt` 扫 bronze）；`bizRows`/`distinctOrders` 来自对账（#4，按 `event_time`
扫 bronze 再 join silver）。对账只是**另一个口径**，它读不到时「这一天入了几批」照样有答案：
早先要求两条都成功才给数，一次对账查询失败（Trino 超时、请求被浏览器 abort 打断的 JDBC 中断）
就能让「文件/批次」列里文件有数、批次整列变横线，而点开单日抽屉又一切正常（抽屉每次现查）。
现在的规则是：入湖账读不到 → 整格 unknown；只有对账读不到 → 照给入湖行数与批次，
业务日口径置 `null`（渲染成 `—`，并标「业务日口径未取到」），而<u>该格状态降级为 `UNKNOWN`</u>——
口径缺了就不能乐观地标正常，但已有的事实不该跟着一起消失。

**DWD/ADS 也按「本层事实与依赖口径分开判」保留已读到的字段（与 ODS 同一条策略）。**
本层自己的查询与对账/上游依赖的可用性必须分开看：

- **DWD**：silver 查询成功就给 `rows`、`lastUpdatedMs`、`lastWriteBasis`、`firstTimeMs`、`lastTimeMs`、
  `rounds`；只有对账读不到时这些事实照常保留，状态降 `UNKNOWN`（跨层残差判断不出来，不能乐观标正常）。
  silver 读不到时 `rows` 置 `null`（不伪造 0），但独立查询的 `ops.layer_writes` 事件仍可给出写入时刻、口径与次数。
- **ADS**：gold 查询成功就给 `rows`、`orderCnt`、`gmv` 与写入时刻/次数；对账或 silver 读不到时这些 gold 事实
  照常保留，状态降 `UNKNOWN`（恒等式 1/2 算不出来）。gold 读不到时 `rows` / `orderCnt` / `gmv` 置 `null`，
  账本里的写入事件仍保留。
- 状态是 `UNKNOWN` 时仍可以带本层事实（行数、时间、次数），前端照常渲染数字，只是颜色表示「不能下结论」；
  只有本层事实查询本身失败的字段才是 `null`。`DayView.reconcile` 仍按 §4.4 给 `null`。

**「处理中」不在湖表里。** `ops.batch_runs` 只落终态（DDL 注释写明：进程被 kill 后没人收尾，
留 RUNNING 行会变永久脏数据），运行中的作业只存在于服务自己的状态库（`JdbcRunStateStore`）。
所以看板的「处理中」只能来自状态库，且只在作业运行期间出现；作业崩溃后它会回到「未处理」，
这是正确的语义，不是缺陷。这也是为什么「失败」不是一个漏斗阶段——它和「处理中」是互斥状态。

注意 `silver.dt` 是派生列、不是分区键：按它聚合**不会**触发分区裁剪（分区是 `days(event_time)`）。
当前规模可接受；数据量上来后要么改用 `event_time` 半开区间谓词先裁剪，要么给 silver 加 `dt` 分区
（属于存储变更，不在本期）。gold 按 `dt` 分区，聚合是裁剪的。

**DQ 的逐日口径（P1，G07 起改为 bronze ∪ silver）**：日常 `quality` 对 `--days` 窗口内每个有数据（`bronze ∪ silver` 按 `event_time` 取日期并集）的日子各写一组检查
（`logical_date=D`，silver/bronze 按 `event_time ∈ [D, D+1)`、gold 按 `dt=D`），让历史日的 DQ 不再是空白。
两条纪律：① 没有数据的日子**跳过**，不写 `observed=0` 的假 PASS——没检查过不能显示成通过；
② `gold_row_count` 是相邻天比值，无法按单日拆分，只跑一次全表口径并写 `logical_date=NULL`。

### 4.3 状态枚举与判定优先级

每格状态只取一个值，判定自上而下，先命中先返回：

| 优先级 | 状态 | 条件 | 含义 |
|---|---|---|---|
| 1 | `UNKNOWN` | 判定该层状态所必需的查询失败（LANDING 库存；ODS 入湖账或对账；DWD 对账或 silver；ADS 对账/silver/gold）；或 LANDING 没有任何 INVENTORY 行/读取落地目录失败 | 不知道，不等于没有（已有本层事实字段仍可保留，§4.2） |
| 2 | `NO_DATA` | 本层 0 行，且上游也没有量（落地 `files=0` / 上一层 0 行） | 这天本来就没数据，不是故障 |
| 3 | `MISSING` | 本层 0 行，但上游有量（落地有文件 / 上一层有行） | 断链，要处理 |
| 4 | `PARTIAL` | 有行，但恒等式 1/2 有残差、或 `staleMissing > 0`（§4.4），或 LANDING 的 `ready=false` | 处理过但没对齐，要解释 |
| 5 | `OK` | 其余 | — |

**ODS 的判断先看投递侧有没有入湖。** 落地已有文件（`files>0`）但按 `source_dt` 的入湖账 `ingest_rows=0` 时，
即使 bronze 里有别的投递日迟到进来的业务日事件（`bizRows>0`），该格也必须是 `MISSING`——
「今天的数据已到达未处理」不能因为两条历史迟到事件显示成正常/完成。

**DWD 的判断先看本日投递批次有没有被 transform 处理。** 本日投递批次（`source_dt=D`）最近一次入湖时刻
晚于本日 silver 最近一次写入（`max(updated_at)` 或 `ops.layer_writes` 最近写入），且对账里还有本日最新
事件未进 silver（`lateMissing > 0`）时，说明这一批已经进 bronze 但 transform 还没跑。此时哪怕 silver/gold
里还有上一轮写进来的零散行（迟到/早到事件），也不能标 `OK`：有行封顶 `PARTIAL`，0 行按上游有量判
`MISSING`。只比较本日投递批次、不看所有迟到事件，并且要求 `lateMissing > 0`——历史日重投一批重复/已处理
事件时入湖也会晚于上次写入，但 silver 已含全部应有订单（`lateMissing=0`），不能把已处理完的日子长期标黄。

`lateMissing` / `staleRows` / `dupEvents` **不**把格子打成 `PARTIAL`：前者是正常迟到，后两者随下一次
transform 自动消失。一条迟到记录就让整行变黄，等于让页面每天都是黄的（夹具本身就有 10% 迟到）。

**下游层不能比上游更健康。** 上游格为 `MISSING` / `PARTIAL` 时，DWD、ADS 无论本层还剩几行
（典型：上一批投递里迟到的事件落进了今天的 silver/gold 分区）都封顶为 `PARTIAL`，本层 0 行则为
`MISSING`；否则会出现「ODS 断链、DWD/ADS 却显示正常」的自相矛盾。上游 `UNKNOWN`（这次没读到）
不参与封顶——四层互不阻断的规则不变。

`STALE` 不作为格子状态，而是 LANDING 格的一个标记：最新 INVENTORY 的 `checked_ms` 超过
`2 × readiness-ttl-minutes`（默认 180 分钟 → 6 小时）时，数量照显示、颜色降饱和并标「库存过期」。
运行失败同理，是角标（`run.failed=true`），不覆盖数据状态：一次失败的日常运行不代表这一天没数据，
但读者必须看得见。

**LANDING 的「未扫描 / 读取失败 / 上游无数据」必须分开**，因为 `readiness-scan` 会给窗口内每一天都写一行（§5.4）：

| 情况 | 状态 | 前端文案 |
|---|---|---|
| 窗口内这一天没有任何 INVENTORY 行（或该层查询失败） | `UNKNOWN` | 「未扫描」——扫描作业没跑过，或跑的时候这一天还不在窗口里 |
| 有 INVENTORY 行、读取落地目录失败（后端判据：`ready = false` 且 `bytes IS NULL`；按 §5.6 写入契约，此时 `reason` 以「读取落地区失败」开头、`file_count = 0` 只是占位） | `UNKNOWN` | 「读取失败」——目录可能存在，但这次扫描读不到；`overdue` 不参与，保留 `reason` 与扫描时刻 |
| 有行、读取成功且 `files = 0`（目录不存在或空） | `NO_DATA` | 「上游无数据」——目录确实没有，`overdue` 会基于 `!ready` 触发 |

上一版把这两种"零"都归到 `UNKNOWN`，结果是"上游确实少投了一天"永远不报红：§4.5 的 `overdue` 判据里
`NO_DATA` 是参与判定的，而 `UNKNOWN` 不参与（"没扫过"不能当"没到"）。反过来，扫描失败（权限、IO 错误）
也不能冒充 `NO_DATA` 去触发 `overdue`：读取失败的 LANDING 格 `files / bytes / ready / arrivedMs` 一律给
`null`，只保留 `reason`、`checkedAt` 与 `stale`——未知就是未知，不能编造数量，更不能催上游补一批其实
可能已经到了的数据。前端靠 `reason` 非空区分「读取失败」与「未扫描」（§7.2）。

两条判据的分工是固定的：**后端**只按库存行的 `ready = false && bytes IS NULL` 分类，不解析
`reason` 文案；**前端**只拿到 API 格（读取失败格的 `files / bytes / ready` 已按上段置空），
因此以 `status = UNKNOWN` 且 `reason` 非空判「读取失败」。当前 `ReadinessScanJob.notReady()`
写出的读取失败行同时满足这两边；新增任何读取失败的写入口径都必须同时写出 `ready=false`、
`bytes=NULL` 与以「读取落地区失败」开头的 `reason`，否则「读取失败 / 未扫描」的归类会分叉。

**有新数据但没有 readiness-scan 时主动提醒。** LANDING 是否到达完全依赖 INVENTORY 行；如果
bronze/silver/gold 里已经有这一天的数据（`ingestRows > 0`、`bizRows > 0`、`rows > 0` 任一），
但该日没有 INVENTORY 行（`NOT_SCANNED`），或最近一次扫描早于该日入湖（`NEW_DATA_AFTER_SCAN`），
`scanReminders[]` 会给出该日的提醒（证据量 + 提示先执行 `readiness-scan`）。库存查询本身失败时
不提醒——那是「这次没读到」，不是「没执行扫描」。日历页顶部与单日抽屉都用醒目提示展示，
单日 `nextAction` 在命中提醒时优先给 `bin/dev-batch.sh --job readiness-scan` 而不是回填命令。

### 4.4 跨层对账：把差额拆到能行动

对业务日 `D` 定义（`E` 的排序键与 `bronze_to_silver.sql` 逐字一致，不一致的话对账数和 silver 会永远差几行，
而且查不出原因）：

| 量 | 定义 |
|---|---|
| `B_in(D)` | bronze 中 `source_dt = D` 的行数（投递量，重投放大） |
| `B_biz(D)` | bronze 中 `event_time ∈ [D, D+1)` 的行数 |
| `O(D)` | 上述行里的 `count(DISTINCT order_id)`——**有事件落在 D** 的订单数 |
| `E(D)` | bronze 按 `order_id` 取 `ROW_NUMBER() OVER (ORDER BY event_time DESC, ingest_time DESC)` 最新一条后，**最新事件落在 `D`** 的订单数 |
| `S(D)` / `S_cancel(D)` | silver `dt = D` 行数 / 其中 `CANCELLED` |
| `G_cnt(D)` / `G_gmv(D)` | gold 按 `dt = D` 的 `sum(order_cnt)` / `sum(gmv)` |
| `S_gmv(D)` | silver 中 `dt = D and status <> 'CANCELLED'` 的 `sum(amount)` |
| `T(D)` | silver 中 `dt = D` 的 `max(updated_at)`——这一天**最后一次被处理**的事实（不是猜的窗口） |

`O` 与 `E` 是两个不同的集合，混用会让对账差一堆：`O` 回答"这天有事件"，`E` 回答"这天的订单以这天的
事件为准"。`O - E` 就是"有事件但最新事件不在这天"，属于正常搬日。

真正的恒等式只有两条，都能从 `silver_to_gold.sql` 的 `status <> 'CANCELLED'` 直接读出来：

1. `G_cnt(D) = S(D) - S_cancel(D)`
2. `G_gmv(D) = S_gmv(D)`（decimal 比较留 0.01 容差）

跨层**不是恒等式**，是四个可解释的差额——上一版把它写成"恒等式 3"是错的，它由定义推出、永远成立，
当校验用等于什么也没检：

- `dupEvents(D) = B_biz(D) - O(D)`：同一天里同一订单的多条事件，按上面的排序归属到**最新一条所在的日**。灰。
- `movedOut(D) = O(D) - E(D) + crossDayMove(D)`：跨日搬动，正常 upsert 行为，灰。含两类：
  - 本日有事件、但最新事件在别的日子（退款/取消发生在次日）；
  - `crossDayMove`：**跨零点搬行**——最新事件搬入 `D`，silver 里却没有 `dt=D` 的行，但按 `order_id`
    查 silver 任意日是有行的（行还停在 `dt=D-1`）。silver 按 `order_id` 全局 upsert，同一订单只有一行，
    下一次包含 `D-1` 与 `D` 的 daily transform 会自动把它搬过来，**不该判「该处理却没处理」的红色残差**。
    典型触发是跨零点 `00:00:00` 的退款/取消：单日回填 `matched_condition` 要求 `t.dt = 回填日`，
    不会把 `D-1` 的行搬到 `D`，于是这类订单在单日回填后仍停在相邻日——这是回填语义的正常产物，不是漏处理。
- `missing(D) = E(D) - inSilverSameDay(D) - crossDayMove(D)`：最新事件在 `D`，但 silver 里**根本没有这个订单**。
  再按到达时刻分两类：
  - `lateMissing`：这些事件的 `ingest_time > T(D)`（或 `T(D)` 为空）→ 到得比上次处理晚，正常迟到，灰；
  - `staleMissing`：`ingest_time <= T(D)` 却不在 silver → **红：该处理却没处理**，这是唯一要动手的数字。
- `staleRows(D) = S(D) - inSilverSameDay(D)`：silver 有行，但该订单的最新事件已经不在 `D`
  （新事件到了、silver 没跟上）。随下一次 transform 自动消失，灰。

它们满足 `B_biz(D) = S(D) - staleRows(D) + missing(D) + movedOut(D) + dupEvents(D)`。这是**由定义
推出的等式**，恒成立，不是校验项；页面要展示的是其中那几个可行动的数字，而不是这条等式。

把定义代进去就能看出它为什么恒成立（`E - inSilver - crossDayMove` 就是 `missing`，
`O - E + crossDayMove` 就是 `movedOut`，`crossDayMove` 在两项间互相抵消）：

```
S - staleRows + missing + movedOut + dupEvents
= S - (S - inSilver) + (E - inSilver - C) + (O - E + C) + (B_biz - O)
= inSilver + E - inSilver - C + O - E + C + B_biz - O
= B_biz                                    ✓    (C = crossDayMove)
```

所以不要为它写断言。**真正值得写断言的是 `dupEvents` 的构造**：取一个"当天有事件、最新事件在次日"的
订单，`dupEvents` 必须仍为 0——如果实现里用 `B_biz - E` 代替 `B_biz - O`，这个用例会挂，
而用真实夹具跑日常数据时它不会挂（夹具里搬日比例低，差额被当成重复事件吞掉了）。

**迟到宽限。** `lateMissing > 0` 时，`D + platform.pipeline.reconcile-grace-days` 当天及之前只做灰标记，
下一天起（`today > D + grace`）才变黄并给回填命令。默认 `reconcile-grace-days = 2`：D+2 当天仍灰，
D+3 起转黄（配置 `0` 时 D 当天灰、D+1 起黄；负值按 `0` 处理）。不要按 D+1 就要求归零：真实链路里
"次日到、次日跑"本身就有一天的天然错位，按 D+1 归零会把每个正常日都标黄，页面立刻失去信号。

**对账事件窗口统一往右看穿 7+2 天（排他上界取 `to + 9`）。** 判断"最新事件"时，次日的事件可能已经把某单搬走；
只看 `[from, to]` 会把最后一天的正常搬日误判成漏处理。注意这里的 SQL 上界是**排他**的：只多给一天缓冲不够
（真实数据里 12-15 有 8 单在 12-16 被搬走，窗口末日因此报 `staleMissing=8` 的假红）。矩阵与单日抽屉共用同一个
常量 `RECONCILE_LOOKAHEAD_DAYS = DRAWER_LOOKAHEAD_DAYS + 2`（`D+7` 看穿 + 2 天缓冲）：否则同一天会出现
矩阵 `PARTIAL`、抽屉 `OK` 的口径矛盾（§6.2）。单日抽屉其余层查询仍只查展示日 `[D, D]`。

**PAID→CANCELLED 为什么不需要单独的差额桶。** 两条事件在同一天时 `dt` 不变：silver 保留 CANCELLED 行，
gold 由 `status <> 'CANCELLED'` 排除，差额落在恒等式 1 里，不进 `dupEvents`。只有取消发生在次日零点后，
才表现为 `missing(D)` 与 `staleRows(D)` 的一对——也就是"取消单"其实只是**跨日搬日**的一个特例。

页面口径：恒等式 1、2 的残差为红；`staleMissing` 为红；`lateMissing` / `staleRows` / `dupEvents` /
`movedOut`（含 `crossDayMove`）为灰（正常现象，tooltip 里给数字）。`sum(buyer_cnt)` 不参与对账——
它是 `(dt, 商户, 品类)` 粒度去重，跨行相加得到的是人次。

**没有对账口径时整块给 `null`，不给全 0 对象。** 两种情况下 `DayView.reconcile` 是 `null`：
对账查询失败（`warnings` 里能看到 `QUERY_FAILED`/`QUERY_CANCELLED`），或该日窗口内没有事件归属。
前端据此写「这一天没有对账数据」；给全 0 对象是更坏的选择——`0` 残差在页面上读起来就是
「已经对过账且对平」，而实际一个字都没读到。同理，抽屉的结论句要跟着分叉：`reconcile == null`
时只能说「四层状态正常，但没有可用的跨层对账，残差无从判断」，不能一边说没有数据、一边断言
「对账无残差」。另外 DWD 或 ADS 当天没有行时，两个恒等式在页面上显示 `—` 而不是参与减法
（`goldRow = null` 时 `goldOrderCnt` 会被当成 0，算出一个假的负残差）。

**契约键名是 `reconcile`。** `DayView` 的 record component 叫 `reconcile`（序列化成同名 JSON 键），
`reconciliation()` 只是服务端的读取别名，不出现在线上格式里；mock 曾经两边各写一个名字，
正好互相掩盖，真实服务里这块永远是空的（§7.2 抽屉）。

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
本来不该催的批次（§13.1）。页面上这个期限按北京时间显示（默认 `06:00 UTC` = `14:00`），
但判定用 UTC 绝对时刻，换算只发生在渲染层（§4.6）。

`OVERDUE` 不是格子状态（格子仍然只有 §4.3 那五种），而是**某一天的一个标记**：
`overdue = expected(now) && inventoryFresh && cell[LANDING].status ≠ UNKNOWN
&& (cell[LANDING].status ∈ {NO_DATA, MISSING} || !ready)`。
判据是「**到了没有**」，不是「到得早不早」：目录已在且 `ready=true`、只是那一批的落盘时刻晚于期限，
不算 `overdue`（迟到的幅度由「到达时间」列和 `latency` 表达，理由见 §6.1）。
`UNKNOWN`（未扫描 / 查询失败 / 单目录读取失败）不参与判定：读不到不等于上游没到，先修扫描或权限，
不能让运维去催一批可能已经到货的数据。
只有 LANDING 参与判定：DWD/ADS 没跑完是"处理慢"，不该和"上游没到"混成一个红点，
否则运维会去催上游，而实际上是自己的作业挂了。

**库存过期时不判 `overdue`。** 判据是 `checked_ms` 落在 `2 × readiness-ttl-minutes` 内；过期就只显示
「库存未更新」，不报红点。否则 `readiness-scan` 的调度一停，页面会把所有历史日期一起标红，
第一天就会被运维当成狼来了。

### 4.6 展示时区：时刻按北京时间，日轴仍按 UTC 日

数据契约（分区 `dt` / `source_dt`、业务日、到期期限）全部是 UTC，这一条不改（§12.10）。
但**给人看的时刻**必须按看页面的人的墙钟走：`02:37 UTC` 要显示成 `10:37`。上一版按 UTC 渲染，
运维每次都要心算八小时，而且同一个分享链接在不同时区的机器上渲染不同（浏览器本地时区），
截图、工单、值班交接全对不上。

分界线只有三条：

| 东西 | 口径 | 理由 |
|---|---|---|
| 绝对时刻（到达、扫描、写入、运行起止、`generatedAt`） | **展示时区**（默认 `Asia/Shanghai`） | 墙钟问题，跟数据怎么切分区无关 |
| 日轴：`days[].date`、业务日、`dt` / `source_dt`、`future` | **UTC 日标签** | 分区键就是 UTC 日；`future` 判的是"这个业务日开始了没有" |
| 与"今天"绑定的日界：缺省窗口 `to`、`kpi.today`、`kpi.arrivalDays` | **展示时区** | 它们问的是"人看的今天到货多少、哪天到的"，答案得跟页面显示的时刻同一个日界 |

**为什么 `future` 不跟着展示时区走。** 业务日 D 覆盖北京时间 D 08:00 → D+1 08:00。北京 08:00
之前，北京时间的今天这一天**还没开始产生数据**；这时标 `future`（灰格 +「虚线框 = 未来」）是诚实的。
若按北京的今天判，它会变成 `UNKNOWN`「未扫描」并被计入「有缺口」——每天凌晨 0–8 点伪造一次告警，
是运维页最不能有的噪声。前端把这一点写进了图例 tooltip 与 `title`，不需要读文档也能理解。

**为什么缺省窗口 `to` 用北京今天。** 反过来，如果窗口右端取 UTC 今天，北京 00:00–08:00 之间
日期控件里会写着"昨天"，看起来完全像"时区还没改"——这正是最初被当成 bug 的现象。

**到期期限不变。** `platform.pipeline.arrival-deadline-hour` 仍然按 UTC 小时配（默认 `6`），
判定用绝对时刻；页面把它显示成北京时间 14:00。换算只发生在渲染层，改时绝不参与判定。

**单一来源（已落地）。** 展示时区只有一处定义：`PlatformConfig.DEFAULT_DISPLAY_ZONE`
（`Asia/Shanghai`，可配 `platform.display.timezone`）。服务端`PipelineCalendarService`
从 `PlatformConfig.displayZone()` 取它算日界，`RunIds` 取它算 id 的时间部分，
`GET /api/config` 的 `display` 段（`zone` / `offsetMinutes`）把它下发给前端，
`lake-ui/src/utils.js` 的 `displayZone` 只负责接住，不再自己写 `+08:00`。
以前那张「服务端 `DISPLAY_ZONE` 与前端 `DISPLAY_TZ_OFFSET_MS` 必须成对改」的约定已经取消——
两处各写一个数字就是柱子错位那类最难查的 bug。口径见 [TIME_SEMANTICS.md](TIME_SEMANTICS.md) 规则 6。

### 4.7 写入账本：`ops.layer_writes`（首次完成 + 每次实际写入）

`max(updated_at) where dt = D` 回答不了「这天几点跑完」，也答不出「是谁写的」。日常转换按窗口重写分区，
同一次运行的 `CURRENT_TIMESTAMP()` 在一次查询内是常量，窗口内每天的 `updated_at` 都等于本次运行时刻，
而且每天被刷新。结果是「完成时间」整列相同、耗时算成「越早的业务日越晚才跑完」；重写/回填那一次运行
在表里也留不下痕迹——这正是 2026-12-16 抽屉里 DWD/ADS 写入记录连任务都关联不到的病根。

要回答它只能另立一张按 `(logical_date, layer, run_id)` 的账，`updated_at` 反推不出来。表很小（append-only）：

| 列 | 含义 |
|---|---|
| `logical_date` | 业务日 `dt`，与 `silver.dt` / `gold.dt` 同口径 |
| `layer` | `DWD`（silver）/ `ADS`（gold） |
| `run_id` | 写这一层的 transform 运行 ID，与 `ops.batch_runs.run_id` 对齐 |
| `written_ms` | 该运行写完这一层这个业务日的时刻（epoch 毫秒，绝对时刻） |
| `first_done` | 是否该业务日该层首次完成（写入前该日尚无数据）；重写/回填为 `false` |
| `recorded_ms` | 记这条账的落库时刻（旁路延迟时可能晚于 `written_ms`） |

写侧纪律（`LayerWriteRecordWriter`）：

0. **日常窗口与 SQL 过滤逐日对齐**：日常 transform 的 SQL 与记账窗口都是最近 `days` 个 UTC 自然日
   `[today-(days-1), today]`，并且 SQL 有上界 `< tomorrow`——不再把夹具里的未来事件时间提前写进明天/后天的分区。
1. **只记本轮真写过的日期**：写完一层后回查 `max(updated_at) per dt`，只把
   `updated_at >= 本轮写操作开始时刻` 的日子当候选。窗口里没被本轮写到的分区还挂着上一轮的时刻，
   拿它记账等于把「上次跑完」当成「这次跑完」。
2. **首次完成单独标记**：写入前快照本层窗口内已有的 `dt`；已存在的日子本轮是重写，照常记事件
   （带 `run_id`，页面能点回这次运行）但 `first_done=false`；不存在的日子记 `first_done=true`。
   重写/回填都不会被伪造成「首次完成」。
3. **只插不改**：`MERGE ... WHEN NOT MATCHED`，键为 `(logical_date, layer, run_id)`；重复记账不会追加
   同一运行的第二行，也不会改写首条记录。
4. **旁路**：表不存在（老仓库没跑过 `init`）、catalog 挂了、权限不对都只打一行提示，不改作业退出码。

`--logical-date` 的回填也记账：它确实是一次写入，会带 `run_id`；目标日若在写入前已有数据则
`first_done=false`，不会把历史重算伪造成「今天首次完成」。

老表 `ops.layer_progress`（每业务日每层只有一条首次完成）已由 `InitJob` 的 V13 迁移进
`ops.layer_writes` 作为 `first_done=true` 的事件；新写入器不再写老表，但老表保留（不删除），
迁移只在账本为空时执行一次。

读侧（`PipelineCalendarService`）：`completion.doneMs` 优先取账本里该日该层最早一条 `first_done=true`
的事件（ADS 有就 ADS，否则 DWD），没有这类事件的日子退回 `max(updated_at)`，并用 `completion.basis`
显式区分：

| `basis` | 页面写 | 能承诺什么 |
|---|---|---|
| `FIRST_DONE` | 完成时间 | 这天几点跑完、端到端用了多久（真实延迟） |
| `EARLIEST_WRITE` | 最早留存写入 | 无 `first_done` 事件时由 `min(updated_at)`（仅 DWD，silver MERGE 保留旧行）与账本最早事件推断；弱于首次完成，页面标「推断」 |
| `LAST_WRITE` | 最近写入 | 最后一次有人写它是几点（含后来重算的时间） |
| `null` | — | 这一天什么都读不到，不编时刻 |

抽屉「写入记录」优先列账本里的每次真实写入：`FIRST_DONE`（首次完成）或 `REWRITE`（重写/回填），
都带 `run_id` 可点回任务；账本未覆盖的留存时刻再补 `EARLIEST_WRITE` / `LAST_WRITE` 推断行
（`runId=null`），并按时刻去重，保证与格上的「写入 ×N 次」和首末时刻对得上。

**这张表的价值是「从启用之日起完整」，不是「补齐历史」。** 账本启用前处理完的历史日没有写入事件，
不会在迟到重写时被补记成「今天首次完成」——它们停在 `EARLIEST_WRITE`（DWD 有旧行可推断时）或
`LAST_WRITE` 分支，页面灰字标注；若历史日后来被某次运行重写，那次重写会以 `REWRITE` 事件带 `run_id`
出现在写入记录里，但不冒充首次完成。硬凑比留空更糟：给 12-01 补一条「今天完成」，会让那一行的耗时
显示成十几天——比没有这个数更容易误导。

## 5. 上游落地分布的物化：`readiness-scan` 作业

### 5.1 为什么在作业侧扫

服务里塞一个 `LandingScanner` 能让上游分布实时，代价是服务第一次拥有"直接读落地目录"的能力：
权限、路径校验、`fixture` 白名单、HDFS 客户端生命周期全要重做一遍，而且一旦它和 `IngestSourceGuard`
的口径不一致，页面会展示一个 `ingest` 根本读不到的目录。这份实时性不值得。
`ReadinessJob` 已经持有 Hadoop 配置、`IngestSourceGuard` 校验和写入 `ops.data_readiness` 的代码，
复用它换一个扫描范围是最小改动——这也是为什么新增的是 `ReadinessScanJob` 而不是在服务里另起一套。

### 5.2 参数契约：作业名即模式

| 参数 | 语义 |
|---|---|
| `--job readiness` `--logical-date D` | 现状不变：只检查 `dt=D`，做 schema 抽样，写一条 `check_kind='GATE'` |
| `--job readiness-scan` | 扫落地区全部 `dt=` 目录，每个目录一条 `check_kind='INVENTORY'`，不读文件内容 |
| `--days N` | 库存窗口，默认 `92`（与接口跨度的硬上限一致）。**窗口内每一天都写一行**，目录不存在也写 |
| `--scan-depth files \| sample` | 默认 `files`；`sample` 时对每个目录抽样读 schema 与 `max(event_time)`（慢，按需） |

`--scan-depth` **不是递归层数**：`files` 只列文件、不打开内容（`_` 开头的标记文件不计），
且**递归到 `dt=D/` 下的所有子目录**——`ingest` 就是 `listFiles(dir, true)`，库存的
`file_count` 必须回答「ingest 这次会读到几个文件」，非递归会让落地区多一层子目录时
页面报 `0` 而管道照常入湖。`sample` 才打开文件抽样 schema 与 `max(event_time)`。
名字容易让人以为 `1` 是"扫一层"，旧的 `--scan-depth 1` 写法作废，只接受上面两个值，其它值直接报错。

`--days` 是为了让"缺失"也有记录：只列存在的目录，就永远无法区分"上游那天没投"和"根本没扫到"。
窗口内每一天都写一行（缺目录写 `ready=false` + `reason=落地分区不存在`），页面的 `NO_DATA` 与
`UNKNOWN` 才能分开（§4.3）。

`readiness-scan` **不要求 `--logical-date`**：它没有"检查哪一天"的概念。运行记录仍要有一个逻辑日
（幂等键、`RunSemantics`、租约都用它），取 UTC 今天即可——注意 INVENTORY 行的 `logical_date` 是**目录日**，
和这条运行记录的 `logical_date`（运行日）不是一回事，别拿它们 join。

同一个 `run_id` 覆盖整批扫描（`RunIds.resolve` 生成），便于回看"这批库存是哪次扫的"。

### 5.2.1 触发路径：为什么用新作业名，而不是给 readiness 加开关

这是原设计的一个硬伤，必须写清楚，否则 P0 做完了也没有调用方：

- `POST /api/batch/{job}` 的幂等键/逻辑日/运行类型（原为三个头，2026-12-14 起收拢进 body 的
  `SubmitRequest`：`idempotencyKey` / `logicalDate` / `runKind`），没有 argv 通道；
- `BatchJobService` 用 `command-template`（默认 `bin/dev-batch.sh --job {job}`）拼命令，
  唯一会追加的 argv 是 `--ingest-source`；
- `LocalProcessJobExecutor` 只注入环境变量（`BATCH_RUN_ID` / `BATCH_LOGICAL_DATE` / …），
  注释里写明了**不能统一追加 `--logical-date`**，因为 ingest 非回填模式会拒绝它；
- `scheduler/airflow/dag_lakehouse_daily.py` 与 `bin/scheduled-batch.sh` 同样只发作业名 + 日期。

所以「`ReadinessJob --scan-all`」在标准部署里没人能传这个参数。三个候选：

| 方案 | 结论 |
|---|---|
| 新增专用端点 `POST /api/batch/readiness/scan` | 否决：把提交、白名单、幂等、排队、租约、审计再实现一遍；而 `POST /api/batch/{job}` 本来就是为"任意白名单作业"设计的 |
| 加 `X-Job-Args` 之类的 argv 通道 | 否决：HTTP 直通 argv 等于给 BATCH 角色一个命令注入面，要逐作业白名单参数名与取值，代价远大于收益 |
| **新增作业名 `readiness-scan`**（采纳） | 提交链路、权限、队列、租约、运行记录、页面按钮全部复用；`LakeJobs` 是作业名的单一事实源，加一条常量即可 |

实现落点（都不改提交协议）：`LakeJobs.READINESS_SCAN` + `NAMES` + `METAS`（`AUDIT_WRITE`，
不进 `ORDERS_PIPELINE_JOBS`，所以不与读写作业抢租约）、`BatchApp.register`、
`ReadinessScanJob`（复用 `ReadinessJob` 的来源校验与写表代码，模式固定为 INVENTORY）。

**调度排期。** 库存扫描的频率就是页面的数据新鲜度：只跑一天一次，"今日到达"就只能是一天前的快照。
建议每 6 小时一次（`0 */6 * * *` UTC，4 次/天），把"今天到没到"的滞后控制在 6 小时内；
唯一的强时效点是 `D+1 06:00` 的到达期限，4 次/天足够在期限刚过时就在页面上看到红点。
成本是每个 `dt=` 目录一次 `listFiles`（不读文件内容）+ 每次 92 行写入。不要放进 `--job all`：
它是观测链路，不是写链路，混进 `all` 会让"全链路"多一步无意义的 listing。

**落地方式二选一，不要两种都上**（两条路都只是"提交作业名"，不需要任何新协议——这正是选作业名
方案的好处）：

- **已落地：独立 DAG `scheduler/airflow/dag_lakehouse_inventory.py`**（`dag_id=lakehouse_inventory`，
  `0 */6 * * *`，`max_active_runs=1`，单 task）。命令是
  `bin/scheduled-batch.sh --job readiness-scan --wait --timeout 900`，只对退出码 3（RETRYABLE）在
  命令内重试 3 次——**不直接在 DAG 里用 urllib 提交**：退出码分级、`repeatable` 要不要带幂等键、
  等终态/超时全在脚本里，DAG 只负责排期，否则就是第二份提交协议。
  脚本会带 `X-Logical-Date=<UTC 今天>`，这正是本作业的既定语义（INVENTORY 行的 `logical_date`
  是目录日，运行记录的逻辑日只是运行日），所以不必强行去掉这个头。
- **crontab 等价一条**（没上 Airflow 的部署）：`0 */6 * * * bin/scheduled-batch.sh --job readiness-scan --no-wait`
  ——`--no-wait` 只是因为 crontab 没有地方放退出码；能落日志的调度器用 `--wait` 更有用。

它**不进** `lakehouse_daily` 那条链：库存是观测链路，跑失败不该挡住 `ingest → transform → quality`；
反过来，日更白天重跑也不该把库存扫描一起重放。

补一条边界：`readiness-scan` 的**运行失败**不会让页面报错，只是库存停在上一批（页面显示"库存扫描于 …"）。
把"扫描没跑"和"上游没数据"分开显示，是这个页面唯一不能省的两个文案（§4.3）。

### 5.3 `check_kind`：不加这一列，闸门会被库存行污染

`ReadinessService.check()` 取的是 `(source, logical_date)` 按 `checked_ms DESC` 的第一条。如果
INVENTORY 行和 GATE 行混在一张表里不加区分，一次扫描会让闸门**跳过 schema 校验**直接放行：
库存行只数了文件、`ready=true`，但它比 GATE 行新，于是闸门读到它。这不是理论风险，是必然发生。

所以本设计包含一次 DDL 变更，落在**两个地方**（缺任一处都会在某种部署下炸）：基表
`sql/ddl/55_ops_data_readiness.sql` 补成 12 列（新环境 `init` 建表即有），
`V10__ops_readiness_add_scan_columns.sql` 给已建表的环境补列。两处的**列名、类型、注释必须逐字
相同**（基表是 `CREATE TABLE` 里的列定义，`V10` 是 `ADD COLUMNS` 里的列定义，形不同、字要同），
由 §9 的 DDL 漂移守卫挡住。顺带补的四列都是 `FileStatus` 已经免费给出的字段，不读文件内容：

```sql
ALTER TABLE ${catalog}.ops.data_readiness ADD COLUMNS (
  check_kind     STRING COMMENT 'GATE=调度闸门（含 schema 校验）；INVENTORY=落地库存扫描',
  bytes          BIGINT COMMENT '落地区该目录下 parquet 字节数（到达量，重投不变）',
  arrived_ms     BIGINT COMMENT '到达时刻：_SUCCESS 的 mtime，缺失时取最新 parquet 的 mtime',
  arrival_basis  STRING COMMENT 'SUCCESS_MARKER | FILE_MTIME | NULL：arrived_ms 取自什么，决定它可不可信'
);
```

`arrival_basis` 为什么必须是**列**而不是"从 `reason` 反推"：`reason` 只在 `ready=false` 时写
（§5.4），一个正常就绪日的 `reason` 是空字符串，没有任何文本可以派生"这次 `arrived_ms` 是从
`_SUCCESS` 还是从文件 mtime 来的"。上一版把这个派生写在接口侧，边界上根本走不通；用一列直读，
`README` 里的"到达时间仅供参考"才有判据。

- 老行为 `check_kind IS NULL`，读取侧按 `GATE` 处理（迁移不猜也不回填）。
- **写入侧双轨**：`GATE` 行显式写 `check_kind='GATE'`，四个库存列写 `NULL`；`INVENTORY` 行写
  `'INVENTORY'`。只有迁移前的历史行是 `NULL`。别让 `GATE` 行顺带长出 `bytes`/`arrived_ms`——
  那会让"到达量"在闸门行上也有值，读侧迟早有人拿错行（§8 配套改动第 2 条）。
- `ReadinessService.check()` 的 SQL 增加 `AND (check_kind = 'GATE' OR check_kind IS NULL)`，
  这是**行为不变的兼容条件**，必须与迁移同一个 PR，且补一条单测（库存行更晚也不能改变闸门结论）。
- 库存读取一律 `check_kind = 'INVENTORY'`。
- `bytes` / `arrived_ms` 为什么放在作业侧写而不是服务侧算：服务没有文件系统访问权（§3 原则 2），
  而 `listFiles` 的 `FileStatus` 本来就带 `getLen()` 和 `getModificationTime()`，不额外读一个字节。

`arrived_ms` 的可靠性取决于上游怎么写落地区：本地拷文件时 mtime 是生成时间，可能与实际投递时刻无关。
生产环境要求上游把 `_SUCCESS` 写在最后（现有 `platform.readiness.require-success-marker` 就是为此），
此时 `_SUCCESS` 的 mtime 就是可信的到达时刻。这条要写进入湖契约（`INGEST_CONTRACT.md`），
不能只在代码里默认。

**`arrived_ms` 的验收边界（重投/时钟漂移/S3 同步延迟）：**

- **重投/刷新会改 `arrived_ms`**：`arrived_ms` 是落地区文件的 mtime。上游重投、覆盖同名文件或重新写
  `_SUCCESS` 会把 mtime 刷新成新时刻，库存扫描会把它当成新一批到达（`arrival_count` +1、`arrived_ms`
  更新）；这是「重投」要观测的现象。反过来，仅复制/`touch` 文件而未真正新增数据也会被计为一次到达——
  页面把它呈现为到达批次，不宣称它是业务量（`bytes` 仍是目录当前大小，§4.1）。
- **时钟口径**：`arrived_ms` 来自执行 `readiness-scan` 的机器读到的文件系统 mtime（对 HDFS/S3 即
  存储侧 mtime），`checked_ms` 与页面 `now` 来自作业/服务各自时钟。部署要求参与机器 NTP 同步；
  机器时钟漂移会让端到端延迟与「今日到达」归集偏移，但不改变状态判定（§4.5 的 `overdue` 只认库存
  新鲜度与到达期限）。验收时以模块级集成测试为准：同一目录放晚于 parquet 的 `_SUCCESS`，断言
  `arrived_ms` 取 `_SUCCESS` 的 mtime；`arrival_basis=FILE_MTIME` 只作参考、不参与 SLA/overdue。
- **对象存储/S3 同步延迟**：`mtime` 反映的是文件/对象在落地区可见时的写入时间，不是上游产出的
  事件时间；同步工具延迟上传或对象存储最终一致会让「到达时间」晚于上游自称的产出时刻。
  上游必须把 `_SUCCESS` 作为最后一步上传/写入，扫描以 `_SUCCESS` 的 mtime 为准；没有 `_SUCCESS` 时
  `FILE_MTIME` 只作参考。这个延迟属于上游投递 SLA 的观测噪声，不在读侧做补偿或猜测。

备选方案是新建 `ops.landing_days` 表。否决理由：它是同一事实的第二份存放，两处口径迟早不一致；
而"库存"和"闸门"本来就共享 `(source, logical_date, file_count, checked_ms)` 这几个字段，
差别只在**生产者意图**，用一列表达比拆表便宜。

### 5.4 扫什么、写什么

- 列目录：**`sourceUri/dt=YYYY-MM-DD/`，只有一层**。`sourceUri` 已经是单源根（`IngestSourceGuard.sourceUri`
  返回的是 `data/fixtures/orders` 或 `s3a://lake/landing/orders` 这一层），`ReadinessJob` 现在就是
  `new Path(root, "dt=" + date)`。写成 `sourceUri/*/dt=.../` 会扫到 0 个目录——上一版这里是错的。
  多源靠 `--source` / `platform.readiness.sources.*` 切换，不靠通配符。
- 扫描不枚举根目录：按窗口逐日直接拼 `root/dt=YYYY-MM-DD` 路径（`ReadinessScanJob.scanDay`），
  不存在"需要识别/忽略的其它目录名"——多出来的无关目录自然不会被读到，也不需要打忽略日志。
- 每个目录一行：`file_count` = 非 `_` 开头的 `.parquet` 文件数；`bytes` = 这些文件的 `getLen()` 之和；
  `ready` = 目录存在且 `file_count >= platform.readiness.min-files`；`reason` 只在 `ready=false` 时写。
- `arrived_ms`：目录下有 `_SUCCESS` 取它的 mtime，`arrival_basis='SUCCESS_MARKER'`；
  否则取目录内最新 parquet 的 mtime，`arrival_basis='FILE_MTIME'`；两者都没有（空目录）两者都写 NULL，
  此时 `ready=false` 已经说明了问题。
- `arrival_basis` **不进 `reason`**：`reason` 回答"为什么没就绪"，`arrival_basis` 回答"到达时间可不可信"，
  两个问题会在同一个目录上同时出现（空目录 + 缺 `_SUCCESS`），塞进一个字段就必然要再解析一次文本。
- `--scan-depth files` 时 `latest_event_time` 写 NULL 并在日志里说明：
  它在 GATE 行里的语义是"抽样读到的最新事件时间"，库存模式不读文件就没有这个事实，
  填一个当前时间会污染"迟到多久"的判断。
- `--scan-depth sample` 时才复用现有的 schema 抽样与 `max(event_time)`，代价是每目录一次读。
- 目录为空（0 个 parquet）也要写一行 `ready=false`：**"上游建了目录但没落文件"本身就是要看的信息**。
- 窗口内**目录不存在**也写一行（`ready=false`，`reason=落地分区不存在`，`bytes=0`）：不写的话，
  "上游没投"与"没扫过"在表里长得一样，页面只能把它们都显示成 `UNKNOWN`，`应到未到` 就永远不触发。
- 每次扫描**追加 N 行**（N = `--days`，不是目录数），不删历史：库存是时间序列，读侧取"每天最新"
  （§5.5）。某个目录后来被删掉时，新一批会写成"不存在"，读侧据此判断——而不是靠"这一批里没出现"。

### 5.5 读侧：每个日期取最新一次

库存是时间序列（每次扫描追加 N 行），读取必须收敛到"每天最新"：

```sql
WITH ranked AS (
  SELECT logical_date, ready, reason, file_count, bytes, arrived_ms, arrival_basis,
         latest_event_time, checked_ms, run_id,
         row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
  FROM ${catalog}.ops.data_readiness
  WHERE source = ? AND check_kind = 'INVENTORY' AND logical_date BETWEEN ? AND ?
)
SELECT logical_date, ready, reason, file_count, bytes, arrived_ms, arrival_basis,
       latest_event_time, checked_ms, run_id
FROM ranked WHERE rn = 1
```

不用 `GROUP BY + max(checked_ms)` 再 join 回原表：`checked_ms` 是毫秒，同一批扫描理论上有并列，
`row_number()` 的排序键可以再加 `run_id` 兜底，语义明确。

### 5.6 失败与量级

- 表不存在 / 写入失败 → 保持现在的 `RetryableJobException`（退出码 3）。库存写不进去，页面只会
  显示 `UNKNOWN`，不能让作业假装成功。
- 单个目录读失败（权限、损坏）→ 该目录写一行 INVENTORY：`ready=false`、`reason` 以「读取落地区失败」开头、
  `file_count=0`（占位）、`bytes=NULL`、`arrived_ms`/`arrival_basis` 为 `NULL`，不整体失败：一次扫描不应
  因为一天的数据坏了就丢掉窗口里其余的天。读侧按 §4.3 把这种行判成 `UNKNOWN`（读取失败），
  不是 `NO_DATA`，不触发 `overdue`。
- **整窗都读不到 → 作业失败（`RetryableJobException`，退出码 3）。** 实现分两层：逐天失败累计到
  `--days` 条才判失败；**根目录本身不存在**要在循环前就抛——`FileSystem.exists(子目录)` 在路径配错
  或挂载没挂上时一律安静返回 `false`，只靠逐天判定会写出整窗 `NO_DATA`，页面显示成"上游 92 天
  都没投"，运维去催一批根本不是上游责任的批次。反过来，"根目录在、只是某几天没目录"仍是正常
  业务（上游没投），写 `ready=false` 不报错。
- **`file://` 的边界**：本地文件系统在权限不足时 `exists(子目录)` 只返回 `false`（`java.io.File`
  不抛异常），"目录被 chmod 掉"与"上游没投"在演示环境里表现相同；「整窗读不到」因此在本地只能由
  根目录探测触发，HDFS/S3 上则由 `listStatus` 的 `AccessDenied` 触发（单测用注入的文件系统覆盖，
  因为本地造不出后者）。`file://` 部署要把落地区当信任目录，别拿它做权限隔离。
- 量级：每次扫描写 `--days`（默认 92）行，4 次/天 → 368 行/天、约 13 万行/年。这是**小表**，但
  "小"会变成"不清"：必须按 `checked_ms` 只保留最近 30 天（4 次/天 × 92 行 × 30 ≈ 1.1 万行，稳定）。
  30 天而不是 7 天，是为了连续失败一周后仍能读出"最后一批是什么时候"。这条进 P1，不是 P2——
  没有 retention 的库存表会从"事实"退化成"日志"。
- **落地（P1）**：`retention` 作业在业务表分区清理之后，按 `checked_ms < now - 30d` 删除
  `check_kind='INVENTORY'` 的行；天数可用 `platform.pipeline.readiness-retention-days` 覆盖。
  只删 INVENTORY：GATE 行是调度闸门信号，量级小，不能被库存 retention 误删；也不能按
  `logical_date` 删——一次扫描写整个窗口，按业务日删会把最新一批仍需要的日期删掉。dry-run
  仍然只评估，`--execute` 才真删，两者都写 `ops.retention_audit`（`table_name='ops.data_readiness'`）。
- **KPI 今日到达查询依赖这条 retention**：`TODAY_ARRIVED_SQL` 不按 `logical_date` 收窄（今天到的
  可能是历史业务日），会扫整张库存表；保留 30 天后规模稳定在约 1.1 万行，读侧查询才有界（§6.4）。
  调大或关闭 retention 会让这条查询随历史线性变慢，不是读侧能单独修的。

### 5.7 存储侧：分区演进（P2）

§12.1 列的三条「不裁剪」里，有两条只要给表补一个**与查询谓词对齐的第二个分区字段**就能消掉，
不需要新表、不需要任务维护的第二份事实（日汇总的代价见文末的取舍）：

| 表 | 原有分区 | P2 追加 | 消掉的扫描 | 为什么不能只留一个 |
|---|---|---|---|---|
| `bronze_orders` | `days(event_time)` | `source_dt` | 入湖账 `GROUP BY source_dt`（§6.5 ODS-1，bronze 全表） | `bronze→silver` 的 MERGE 按 `event_time` 窗口读，只留 `source_dt` 就轮到它全表 |
| `silver_orders` | `days(event_time)` | `dt` | 日历的 silver 聚合 / gold 重算的 `WHERE dt BETWEEN`（§6.5 DWD，silver 全表） | 质量检查按 `event_time` 半开区间读，只留 `dt` 就把 DQ 的日窗口变成全表 |

三个必须写下来的事实：

1. **两个字段不重复计数。** `dt = CAST(event_time AS DATE)`，`source_dt` 与 `days(event_time)` 只在迟到事件上
   不一致，所以「天数 × 2 个字段」不会让分区数翻倍，只是让两种谓词都能裁剪。**不要**为了「干净」删掉
   `days(event_time)`：删了就把另一类查询变回全表扫描，等于把问题换个方向。
2. **只影响此后写入的文件。** 老文件保持老 spec，读结果不变，只是不参与新字段的裁剪；
   `maintain` 的 `rewrite_data_files` 会按当前 spec 重写，逐步收敛。所以上线后的第一周
   「裁剪生效」是渐进的，别拿一次 `EXPLAIN` 判死。
3. **演进必须幂等。** `ADD PARTITION FIELD` 重复执行会抛 `Cannot add redundant partition field`，
   与 `ADD COLUMNS` 不同。判断「字段在不在」只能读 `SHOW CREATE TABLE` 的 `PARTITIONED BY` 子句
   （`TablePartitioning`，V2 表没有 spec 查询接口），再兜一层「失败后重读元数据、字段已在就算成功」
   防两个 init 并发。**不要**把这段判断写成「先 ALTER、catch 所有异常」——那会把真正的权限/语法错误一起吞掉。
4. **源列不在时跳过，不让 init 失败。** 分区字段必须建在已存在的列上，而老仓库的
   `source_dt` 是 `IngestJob` 首次运行时补的列（V9/V9b），不是 `InitJob` 的职责。
   上线顺序是「先 init 再 ingest」，所以 `InitJob` 必须**先看列在不在**：不在就打印一句跳过，
   等 `ingest` 补列之后的**下一次** init 再演进。否则部署第一步就因「找不到源列」失败，
   而这条失败出现在最不该出错的地方（`IcebergPartitionEvolutionTest` 有专门用例）。
   `dt` 从第一版 DDL 就有，同样走这条判断，只是永远不会命中。

**没选「日汇总表」的理由。** 它对入湖账是 O(1)，但等于把「某天入了几批」再存一份：`retention` 删了旧 bronze 分区、
V9b 回填了历史 `source_dt`、手工补过数——任何一条发生在汇总表之外，汇总就和 bronze 对不上，而页面拿不出证据说明
哪边对。分区演进是同一份事实的另一种物理布局，没有这一整类漂移。代价是「窗口内仍要扫」，
但窗口有 92 天上限（`PipelineLimits.MAX_WINDOW_DAYS`），这正是「成本可控」的边界。

## 6. 接口契约

### 6.1 `POST /api/pipeline/calendar`

> 2026-12-14 起由 GET 改为 POST + JSON body（`CalendarRequest`）：5 个查询参数收拢到请求类。
> 原因：浏览器 fetch 禁止 GET 带 body，而要满足「Controller 业务参数 >2 收拢到 `*Request`」的规范，
> 只能用 POST。仍是幂等只读查询，`ApiAuthWebFilter` 把该路径标为 QUERY 角色。前端 `api.js` 的
> `pipelineCalendar()` 已同步；mock server 同口径。

| body 字段 | 必填 | 说明 |
|---|---|---|
| `from` | 否 | `YYYY-MM-DD`，缺省 = `to - 13 天`（默认窗口 14 个业务日，§13） |
| `to` | 否 | `YYYY-MM-DD`，缺省 = 今天（**展示时区**，默认北京时间，§4.6） |
| `source` | 否 | 缺省取 `lake.batch.ingest-source` 的目录名（与 `ReadinessService.sourceFor` 同一推导） |
| `axis` | 否 | `BIZ_DATE`（默认，固定）\| `ARRIVAL_DATE`：只影响服务端算 `kpi` 的归集口径，`days[]` 始终按业务日返回，切换由前端重排 |
| `view` | 否 | `MATRIX`（矩阵）\| `CALENDAR`（月历）。**省略时按调用方角色取默认**（§7.4）：`BATCH`/`OPS` → `MATRIX`，`QUERY`/`ANALYST`/`AUDITOR` → `CALENDAR`，无角色 → `MATRIX`。它还决定缺省窗口：矩阵 `to-13`，月历「`to` 所在的整月」 |

校验：格式错误 → `400 CLIENT_BAD_REQUEST`；`from > to` 同上；跨度 > 92 天 → 400 并提示分批
（不是截断，截断会让人以为看全了）。未来日期允许查，返回 `NO_DATA` + `future=true`，由前端灰掉。

默认窗口取 14 个业务日（不是 30）：`dt` 相对到达日天然滞后一天，14 天够看清"最近两周有没有缺口"；
30 天留给快捷切换，92 天是硬上限。默认值只影响首屏，不影响口径——三档读的是同一条 SQL。
**`view=CALENDAR` 时缺省窗口换成 `to` 所在的整月**（矩阵看"最近有没有缺口"，月历看"这个月整体如何"，
两个问题的自然窗口不同）；显式给 `from`/`to` 时以参数为准，`view` 只决定排版。

响应（只列关键字段，`cells` 按 LANDING→ODS→DWD→ADS 顺序，前端按序渲染）：

```json
{
  "source": "orders",
  "from": "2026-11-28",
  "to": "2026-12-11",
  "generatedAt": "2026-12-11T13:10:00Z",
  "warnings": [
    {"layer": "DWD", "code": "QUERY_FAILED", "message": "读 silver_orders 失败: ..."}
  ],
  "kpi": {
    "today": {"arrivedBytes": 73400320, "arrivedFiles": 96, "coveredBizDates": 1,
              "deltaPctVsYesterday": 12.4, "deltaBasis": "BYTES"},
    "range": {"bizDates": 14, "done": 11, "partial": 1, "missing": 1, "noData": 1, "unknown": 0,
              "failedRunDays": 2, "overdue": 0},
    "running": 1,
    "scan": {"lastScannedAt": "2026-12-11T13:00:00Z", "stale": false}
  },
  "days": [
    {
      "date": "2026-12-10",
      "sourceDt": "2026-12-10",
      "future": false,
      "expected": true,
      "overdue": false,
      "cells": [
        {"layer": "LANDING", "status": "OK", "files": 96, "bytes": 73400320,
         "ready": true, "arrivedMs": 1796976720000, "arrivalBasis": "SUCCESS_MARKER",
         "checkedAt": "2026-12-11T13:00:00Z", "stale": false},
        {"layer": "ODS", "status": "OK", "ingestRows": 1200, "batches": 1,
         "bizRows": 1180, "distinctOrders": 1170, "lastRunId": "run-...", "lastIngestMs": 1796979600000},
        {"layer": "DWD", "status": "OK", "rows": 1170, "lastUpdatedMs": 1796991960000},
        {"layer": "ADS", "status": "OK", "rows": 42, "orderCnt": 1162, "gmv": 128000.00,
         "lastUpdatedMs": 1796992860000}
      ],
      "latency": {"arriveToOdsMs": 2880000, "arriveToDwdMs": 15240000, "arriveToAdsMs": 16140000,
                  "odsToDwdMs": 12360000, "dwdToAdsMs": 900000},
      "run": {"count": 2, "failed": false, "lastStatus": "SUCCEEDED", "lastFinishedMs": 1796991960000},
      "dq": {"status": "PASS", "checks": 5, "failed": 0},
      "reconcile": {"expected": 1170, "dupEvents": 10, "movedOut": 0, "cancelled": 8,
                    "lateMissing": 0, "staleMissing": 0, "staleRows": 0,
                    "goldOrderCntDelta": 0, "goldGmvDelta": 0.00}
    }
  ]
}
```

示例里每个时间戳都指同一件事，别当成随手填的占位：`12-10` 的数据在 `12-11 08:12` 到达
（`arrivedMs`），`09:00` 入湖（`lastIngestMs`，到达→入湖 48m → `arriveToOdsMs=2880000`），
`12:26` 跑完 transform（`lastUpdatedMs` / `lastFinishedMs`，即 4h14m → `arriveToDwdMs=15240000`，
分段入湖→DWD 3h26m → `odsToDwdMs=12360000`），`12:41` 重算完 gold（4h29m → `arriveToAdsMs=16140000`，
分段 DWD→ADS 15m → `dwdToAdsMs=900000`），
`13:00` 扫描库存，`13:10` 页面生成。上一版这四个数字互相对不上（4 小时的状态条配 24 分钟的延迟），
改稿时按这条链重算了一遍。

另外两处是刻意的：`days` 只展开一天是为了省篇幅，实际返回 `bizDates` 条；
`overdue=false` 是「到了期限没到」的反面——`12-10` 的目录确实在 `12-11 08:12` 才到，晚于
`D+1 06:00` 的期限，但它**已经到了**，§4.5 的判据问的是「到了没有」，所以这里不报红点。
「到晚了」由「到达时间」列和 `latency`（4h14m）表达，不产生 `overdue`：把「晚于期限」也算进去，
上游习惯性的落盘时刻就会变成每天一个红点（现有夹具本身就是 D+1 上午落盘），页面第一天就失去信号。
真要把「晚到」纳入考核，应该另立一个日级标记，而不是复用 `overdue`（§12 风险 4）。

字段语义补充：

- `cells[].status` 见 §4.3；`landing.status` 的 `UNKNOWN` 表示"未扫描 / 读取失败 / 查询失败"，
  不能写成「无数据」：前端只看到 cells（读取失败格的 `files / bytes / ready` 已置空），
  故以 `reason` 非空（按 §5.6 契约此时必以「读取落地区失败」开头）写「读取失败」，否则写「未扫描」；
  后端分类判据见 §4.3（`ready = false && bytes IS NULL`）。
- `view` 是**生效值**（不是请求原样回显）：前端拿它决定首屏渲染哪种排版，用户切换后再把它写进 URL。
  没有这个字段，前端只能自己猜角色、或先渲染错的再重排，两条都会闪一下。
- **`calendar` 块是 `days[]` 的按周重排，不是第二套口径**：`{gridStart, gridEnd, weeks[7×N]}`，
  每格 `{date,status,future,overdue,arrivedBytes,arrivedFiles,ingestRows,runFailed,dqStatus,stale}`，
  状态取自 `days[].cells` 的同一个 `overall` 归约。窗口外的那几天是 `null`——
  「这次查询没覆盖」不能画成「确实无数据」，否则月历四角会出现假灰格。
  月历格**不放四层明细与对账**（那是抽屉与矩阵的职责），也不改变 KPI 的任何数字。
- **`expected` / `overdue` 是 `days[]` 上的日级标记，不是 `cells[]` 的状态。** 接口里没有
  `status: "OVERDUE"` 这个取值，也不打算有：`overdue=true` 只表示「到了期限还没到」，它可以和
  `LANDING.status="PARTIAL"`（目录到了、文件数没达标）同时成立，但**不会和 `"OK"` 并存**——
  已经躺在落地区的文件不该被标红。**实现时不要把它归约进状态判定**：那会把"晚到"和"没到"
  画成同一个颜色，运维会去催一批已经到货的批次（晚到的口径见 §4.5）。
- `arrivalBasis`：**直读 `ops.data_readiness.arrival_basis`**（`SUCCESS_MARKER` / `FILE_MTIME` /
  `null`），不从 `reason` 派生——就绪日的 `reason` 是空的，派不出来（§5.3）。前端在 `FILE_MTIME`
  时给"到达时间仅供参考"，不要让人拿它做考核。
- `days[].sourceDt`：这一天的 bronze 事件**占比最高**的投递日（众数，按 `dt, source_dt` 计数后用
  `row_number() OVER (PARTITION BY dt ORDER BY n DESC, source_dt ASC) = 1` 取第一条）。**计数并列时取最早的
  投递日**，保证同一天多次请求结果一致（旧实现 `max_by(source_dt, n)` 并列时结果不确定）。
  正常等于 `date`；只有整批数据来自别的投递目录时才不齐，页面标黄。**不能用 `min(source_dt)`**：
  每天都有几条「早到」事件落在前一天的投递目录里（真实夹具上每天 4–8 条），`min` 会稳定取到
  `D-1`，让每一天都标黄；而迟到事件（10%）不改变众数，所以这条旁注不会天天报警。
  该日没有事件、或对账查询不可用时为 `null`（前端不画副标题）。
- `kpi.range` 的五个计数是**这一天的整体状态**，不是某一层的状态，且**必须满足
  `done + partial + missing + noData + unknown == bizDates`**：归约按优先级先命中先返回——
  任一层 `MISSING` → `missing`；无 `MISSING` 但任一层 `PARTIAL` → `partial`；四层全 `OK` → `done`；
  四层全 `NO_DATA` → `noData`；其余（含 `UNKNOWN`、混合已知态如 `OK + NO_DATA`、或空 cells 列表）
  → `unknown`。前端 `overallStatus()` 与后端 `PipelineStatus.overall()` 必须逐条同口径，
  不能把 `NO_DATA + OK` 的混合日算成「完成」。上一版的示例 27+1+1+1=30 是按 30 天窗口写的，默认窗口改 14 天后
  就成了假数——**这类"看起来对"的算术错必须由断言守住**（§9）。
- **未来日计入 `kpi.range`**：`bizDates = days.length`，窗口内尚未开始的业务日也在计数里，不做剔除；
  未来日通常无行，各层查询成功且无行时按 `NO_DATA` 归约并计入 `noData`（若已读到事实行或任一层查询
  失败/读取失败，仍按实际状态归约，不因 `future=true` 豁免）。`future` 只用于前端灰掉并显示「未来」，
  不改变接口数字；「有缺口」等 KPI 口径依赖实际状态，不把未来的未知当成缺口。
- `kpi.running` 是**此刻在跑的作业数**（服务状态库里的 `QUEUED`/`RUNNING`），既不是"处理中的业务日"，
  也不来自湖表——`ops.batch_runs` 只落终态（DDL 注释就是为了防止进程被 kill 后留永久 `RUNNING`）。
  前端把它渲染成一行文字而不是一块切片，避免被读成"占比"。
- `latency` 用**数据派生**的完成时刻算（silver/gold 的 `max(updated_at) − 首次到达`），不用运行记录：
  一次日常 `transform` 覆盖 7 天，`batch_runs` 的 `logical_date` 只有一个，按它算延迟必然张冠李戴。
  起点是**首次到达** `landing.firstTimeMs`（没有时退回 `arrivedMs`），与页面「到达时间」列同一口径；
  同一天重投过时 `arrivedMs` 已变成最近一次到达的时刻，拿它当起点会把「12-14 到、12-15 才处理」
  算成「到达后 29m」。最近一次到达只用于到达时间列副行与今日到达归集。
  `arriveToOdsMs` 是「首次到达 → 本日投递批次首批入湖」，终点取入湖账的 `first_ingest_ms`
  （早于到达时取到达后的 `last_ingest_ms`，仍早于到达才给 `null`）；入湖账是实际写入时刻，标「真实延迟」。
  分段口径 `odsToDwdMs` = ODS 首批入湖 → DWD 完成、`dwdToAdsMs` = DWD 完成 → ADS 完成，三段相加即端到端；
  抽屉按这三段展示（避免三段都从到达起算时看不出中间层各自花了多久），主表「累计耗时」列仍用累计的
  `arriveToAdsMs`（首次到达 → ADS 完成；ADS 缺失时服务端已退回 DWD 时刻，悬停里按 `doneLayer` 标明
  终点是 ADS 还是 DWD）。
  终点优先取首次完成记账（`first_done`）；没有首次完成时，如果最早留存写入**早于**首次到达
  （典型：业务日当天早到的零散行在前一天就被 transform 写过，如 12-18 在 12-17 02:03 留下 3 行），
  不能拿它当这一批的完成时刻（会算出负延迟、整段变成「不可算」），而是取**到达之后的第一笔写入**
  （账本事件或 `max(updated_at)`）；只有到达之后确实没有任何写入时才给 `null`。
  这条口径成立的前提是**日常 `silver→gold` 与 bronze→silver 用同一个 `days` 窗口**（§7.2）：
  只要 gold 比 silver 宽一天，每天都会把全部分区重写一遍，`max(updated_at)` 全等于本次运行时刻，
  「延迟」就退化成「重算距今多久」。
- `kpi.today` 与 `kpi.range` **作用域不同，字段不能互相引用**：前者按"到达日期 = 今天"归集（用
  `arrived_ms`），后者按"业务日落在区间内"归集（用 `dt`）。页面上每个数字的标题必须写明作用域，
  这是这类看板最常见的读错来源。"今天"的日界是**展示时区的 00:00**（默认北京时间，§4.6），
  与 `kpi.arrivalDays` 同一个日界。
- `kpi.arrivalDays` 只在 `axis=ARRIVAL_DATE` 时非空（`BIZ_DATE` 输出 `[]`）：把 `days[]` 按
  `arrived_ms` 的**展示时区日期**（默认北京时间）重新归集成 `{date, arrivedBytes, arrivedFiles, coveredBizDates}`，
  `arrived_ms` 为空的日不进任何组（没到过就没有到达日）。它是 `axis` 的服务端口径，
  **不改 `days[]` 与其计数**（`days[]` 永远是业务日），也不是第三套事实——同一批 `cells` 的另一种分组。
  页面自己按 `arrived_ms` 分组，是因为 tooltip 要列出"这一天到货覆盖了哪几个业务日"（接口只给计数）；
  两处必须同口径（展示时区日期、`arrived_ms` 为空不进组），改一处就要改另一处。
- `kpi.scan.lastScannedAt` 是**本次查询窗口内** LANDING 行的最新 `checked_ms`，不是全表最新扫描时间
  （一次扫描写整窗，读侧也只能回答"这个窗口的库存是哪批的"）。查很久以前的窗口时，那批行可能已被
  retention 按 `checked_ms` 清掉，于是显示"未扫描"——那是诚实的，不是扫描没跑，别据此催上游。
- `cells[].files` / `bytes` 是**递归**列 `dt=D/` 目录下全部 parquet 的计数（`_` 开头的文件不计），
  与 `ingest` 的读取口径一致；`--scan-depth` 不是层数（§5.2）。落地区若多一层子目录，非递归的计数会
  报 `0`，而 `ingest` 照常入湖，页面与管道就会各说各话。
- `deltaPctVsYesterday` 只对 `bytes` 算：`ingestRows` 在重投时翻倍，拿它做环比会把重投读成增长。
- `run` / `dq` 是信号，不是层；前端渲染成时间轴下沿的两条细条（§7.1），不参与四层阶段。
- `dq.status`：`PASS` / `WARN`（有失败项但全是 WARN）/ `ERROR`（有 ERROR 失败项）/ `NOT_CHECKED`
  （该日没有 `logical_date=D` 的检查行）。全表口径（`logical_date IS NULL`）的检查不并入任何一天。
- `dq.checks` / `dq.failed` 数的是**检查项**，不是行：日常 `quality` 每跑一轮就给窗口内每天追加一组结果，
  同一天同一项会有多行（两轮 → 12 行）。按**最近一次观测**收敛后，6 项检查不会被说成 12 项、1 项失败不会
  被说成 2 项；重跑后已修好的项也不会继续报失败。`days[].dq` 与抽屉 `dq[]` 同口径（每项一行），所以
  `dq.length == dq.checks`。
- `reconcile` 的字段定义见 §4.4。三个数字要放在一起看：`expected`（最新事件在本日的订单数 `E`）、
  `bizRows`（本日事件行数）、`dupEvents`。**`bizRows - expected` 不等于 `dupEvents`**——它同时包含
  `movedOut`（最新事件在别日）。把这两个集合混起来是个很容易犯、又很难自己发现的错（§9 有专门用例）。

### 6.2 `GET /api/pipeline/days/{date}`

抽屉用。返回 `date`、`source`、四层格子的完整字段（含 `bytes` / `arrivedMs` / `arrivalBasis` / `latency`），外加：

- `runs[]`：该 `logical_date` 的运行（`run_id/job/status/exitCode/failureClass/durationMs/startedMs/finishedMs/message`），
  用于回答"这天到底跑过什么"；**作业耗时 `durationMs` 只在这里出现**，不要上主表（一次运行覆盖多天）；
- `dq[]`：该日的检查明细（`check/severity/observed/threshold/passed/detail/runId`）；
- `bronzeBatches[]`：按**业务日** `event_time ∈ [D, D+1)` 归集、按 `run_id + source_dt`
  分组的入湖明细（`runId/sourceDt/rows/firstIngest/lastIngest`），
  回答"哪些 ingest 批次把行写进了这一天、重投了几次、每次多少"。只按
  `source_dt = D` 会漏掉前一天早到与后续投递带进来的迟到事件（与 `lateMissing` 对不上），
  `source_dt IS NULL` 的迁移前历史行仍单独列在 `unattributedBronzeRows`，不进本表。
  注意一次 ingest 只有一条 INSERT，`ingest_time` 取
  `CURRENT_TIMESTAMP()`，整条 SQL 内对所有行是同一个 query-start 时刻，所以
  `firstIngest == lastIngest` 恒成立；两列都留在契约里是 SQL `min/max` 的自然结果，
  页面只显示一个「入湖时刻」（§7.2），不拿它当"这批写了多久"；
- `landingScans[]`：该日的全部库存扫描行（`checkedMs/arrivedMs/files/bytes/ready/reason/runId/repeat`）。
  `data_readiness` 是 append-only，所以这是到达事实的**原始证据**；`repeat=true` 表示与前面某行
  是同一批文件（`arrived_ms` 相同）只是又扫了一遍。接口给原始扫描行（一次扫描一行），页面再按
  `arrivedMs` 聚成「到达批次」——同一批被扫 N 次只算一批，扫描次数退成一列（§7.2）；
- `unattributedBronzeRows`：bronze 里 `source_dt IS NULL` 的迁移前历史行数（§12 风险 9）。
  这些行无法归属到任何一天，所以不进 `cells[].ingestRows`、也不计入批次，抽屉里单独列一条；
  入湖账读不到时为 `null`（不是 `0`——「不知道」不能读成「没有」）；
- `layerWrites[]`：DWD/ADS 的写入痕迹（`layer/basis/atMs/runId`），每层至多三条——最早留存写入、首次完成（带 `runId`）、最近写入，
  **按格上给出的时刻去重**（同一秒匹配窗内视为同一时刻，与 `cells[].rounds` 同口径；格上写「写入 ×2 次 / 首 12-14 · 近 12-15」，这张表就必须能列出这两条，否则读者会以为页面算错）。
  早先只有「首次完成 + 最近写入」两条，于是 12-15 出现「写入 ×2 次」而 DWD 只有一条记录；
  DWD 无记账时可退回 `EARLIEST_WRITE` 推断，`runId=null`）与 `LAST_WRITE`。`silver` 走 MERGE，未被碰过的旧行
  保留当时 `updated_at`，所以 `min(updated_at)` 即最早留存写入（`min == max` 时也可能只写过一次）；`gold` 走 INSERT OVERWRITE 全量刷新，
  只能看最近一次。任一层都列不出中间每一次处理，接口不拿作业运行记录冒充；
- `nextAction`：一句话 + 可复制的命令文本（如 `bin/dev-batch.sh --job ingest --backfill --logical-date 2026-12-01`）。
  只给文本，**不在页面触发作业**。触发是 `BATCH` 角色 + 队列/租约的既有路径，页面再走一遍等于
  造第二个调度入口（§11 非目标：不做"从页面修复数据"）；P2 评估过一次，结论是不加；
  **优先级固定为**：① `scanReminder`（先 `readiness-scan`）→ ② 四层 `OK` 且未 overdue（无对账时单列
  「残差无从判断」）→ ③ 任一层 `UNKNOWN`（**优先于缺口**，只让人先确认是读不到/未扫描还是真缺，
  不给回填命令——即使同时存在 `MISSING`/`PARTIAL`）→ ④ `MISSING`/`PARTIAL` 缺口，给带
  `--backfill-key` 的 ingest/transform 回填命令；
  `statusLabel` 仍按 §4.3 整体归约取最差状态（同时存在 `UNKNOWN` 与 `MISSING` 时头部可能显示
  「某层断链」），与这里 ③ 优先 `UNKNOWN` 不冲突：头标签是已知最差结论，下一步建议先确认读不到层，
  避免在已知结论可能不完整时直接照缺口回填；
- `future` / `overdue`：与日历 `DayView` 同口径，让抽屉窗口外独立打开时也能判断未来日期与应到未到，不依赖主表行；
- `reconcile`：按单日抽屉的 `[D, D+9)` 对账事件窗口算好的跨层对账（与 `cells` 同一份口径，与矩阵同一常量），不再让前端从 120s 缓存的
  日历行里凑；对账查询失败或该日窗口内没有事件归属时为 `null`；
- `warnings[]`：本次单日查询的降级原因（复用的 9 条日历查询 + 4 条自有查询）。抽屉据此区分「确实没有记录」
  与「查询失败没读到」，不能把自有查询失败静默成空列表。
- `scanReminder`：该日命中「有新数据但 readiness-scan 未覆盖」时的提醒（`date/reason/checkedAt/dataMs/evidence/message`），
  没有则 `null`；与日历 `scanReminders[]` 同源。日历响应的顶层 `scanReminders[]` 列出窗口内所有命中的业务日。

`warnings[].layer` 的取值：`LANDING / ODS / RECONCILE / DWD / ADS / KPI / RUN / DQ / PROGRESS`；
对账查询（ODS 业务日 + 跨层对账）失败归因到 `RECONCILE`，不再误归到 `DWD`。

单日接口一共 4 条自有查询（runs / dq / bronzeBatches / landingScans）+ 复用的 9 条
日历查询（含第 9 条 `PROGRESS` / `ops.layer_writes`，抽屉直接复用 `load()` 查出的进度行生成
`layerWrites`，不再重复查一次 `PROGRESS_SQL`）；它不进缓存，每次现查（§6.4）。**复用的 9 条查询的展示窗口是单日 `[D, D]`，对账事件窗口按
`RECONCILE_LOOKAHEAD_DAYS` 看穿到 `D+9`（与矩阵同一口径）**：对账的 `E(D)` 问的是「订单最新事件落在 D」，单日窗口
会把「当天最新」当成「全局最新」，把次日以后被搬走的订单误算成 `lateMissing`——同一天就会出现「表格与抽屉
口径不一致」或「抽屉 PARTIAL 并让你回填」的自相矛盾（§4.4）。`landingScans` 与 `layerWrites` 都是「明细越全越好」的
只读查询，不参与状态判定。

**没有 `files[]`。** 逐文件清单要服务直连落地区才能给出，那正是 §3 原则 2 要守住的边界；
库存只存聚合（`files` / `bytes` / `arrived_ms` / `arrival_basis`），抽屉里显示这四个数 + 一条
「文件级明细请到落地区查看」的提示。真想看文件清单，走 `spark-batch --job show` 或对象存储控制台，
不要在服务里开第二个口子。

### 6.3 降级与错误

看板是只读观测面，**单层失败不应让整页打不开**：

- 某一层判定所必需的查询抛错 → 该层状态降 `UNKNOWN`，`warnings` 加一条，HTTP 仍是 200；
  本层事实若已由另一条成功的查询读到则照常保留（§4.2：ODS 的入湖批次、DWD/ADS 的行数与账本写入不随对账失败消失）；
- 四层全部失败 → 503 `QUERY_ENGINE_UNAVAILABLE`（这时页面没有任何可用信息，200 会误导）。
  判定按四层各自的可用性：LANDING、ODS（入湖账或对账任一成功）、DWD（silver）、ADS（gold）；
  只有全部不可用才 503，不能因为对账查询失败就把已经读到的入湖批次 / silver / gold 一起判死；
- `ops` 表还没建（没跑过 `init`）→ 按"该层无记录"处理：LANDING/ODS 等能查的先查，
  `batch_runs`/`dq_results` 缺失只影响信号行，`warnings` 说明原因。这沿用 `DqResultService`
  的旁路降级风格，但比它多一个 `warnings` 出口（否则用户分不清"全绿"和"没读到"）。

### 6.4 缓存、并发与成本

- 缓存：key = `(source, from, to, axis, view)`，`ConcurrentHashMap` + 单飞刷新，TTL **120s**。
  不用 `BatchHistoryService` 那套后台刷新 + 陈旧兜底：看板没有"作业刚结束要立刻可见"的强需求。
  `view` 必须进 key：同一区间两种排版共用一条缓存会互相污染——先被访问的那种排版会把另一种也喂成它
  （`days[]` 一样，但 `calendar` 块与 `view` 是排版的一部分）。
- **`invalidate()` 只清当前实例**：作业完成后的主动失效清空本进程内存缓存并推进 `cacheGeneration`
  使在途旧结果不能写回；多实例部署下其他实例不会被通知，最坏仍会读到 TTL 内的旧结果（≤120s）。
  页面要立刻看到新数据只能等 TTL 过期或后续接入跨实例失效广播（本设计不做，见 §11）。
- **只缓存「9 条查询全成功」的结果。** 单层读失败时那份响应照旧返回（四层互不阻断，失败层按 unknown 画），
  但它**不进缓存**：TTL 是分钟级，一次瞬时失败会被钉住整整一个 TTL。真实症状是「文件/批次」列里
  文件有数、批次整列是横线，点开单日抽屉又一切正常（抽屉每次现查），而且怎么刷都不恢复——
  缓存把「这一次没读到」当成了「这一层没有数据」。读不到是一次事件，不是可复用的事实。
- **取消不是失败。** 换窗口/刷新会让进行中的请求被 abort，JDBC 随之中断。这类异常记
  `QUERY_CANCELLED`（不是 `QUERY_FAILED`），日志降为 debug：否则一次页面操作就能刷出一屏 WARN 假故障。
  它同样不写缓存；页面收到这类 warning 时 10 秒后自动补查一次，不必等满 60 秒的轮询。
- **TTL 必须大于轮询间隔**。页面 60s 轮询、TTL 30s 时每一次轮询都过期，等于每分钟必然打一轮 Trino，
  缓存形同不存在。取 120s 后最多每两次轮询真查一次，代价与"最后更新"最多 2 分钟的滞后——监控页
  不需要更快。
- **不做 ETag / 304。** `POST /api/batch/runs`（2026-12-14 起由 GET 改为 POST + body，ETag/304 协商语义不变）能用 ETag 是因为版本号来自运行列表本身（一次查询就有）；
  这里的"版本"就是全量结果，要先算完才能比，省不掉任何一次查询。想省只能靠缓存与轮询节奏。
  页面隐藏（`document.visibilityState !== 'visible'`）时停轮询，这是唯一真正省钱的开关。
- 线程：所有 Trino 调用走 `Mono.fromCallable(...).subscribeOn(blocking)`（与 `DqResultService` 一致），
  不阻塞事件循环。
- 成本：**每次刷新固定 9 条查询**——
  | # | 查询 | 是否大范围扫描 |
  |---|---|---|
  | 1 | LANDING 库存明细（§5.5，按 `logical_date` 收窄） | 小表 |
  | 2 | KPI 今日到达（按 `arrived_ms`，见下；按 `logical_date` 取最新扫描行后过滤，不按业务日窗口收窄 → 扫全库存表） | 小表（全表扫，规模靠 `retention` 30 天清理控制，§5.6） |
  | 3 | ODS 投递日账（`bronze_source_dt_accounting.sql`，按 `source_dt`） | bronze 全表 |
  | 4 | ODS 业务日 + 对账（`B_biz` / `E` / `inSilverSameDay`，§6.5） | bronze 窗口 + silver join |
  | 5 | DWD 按 `dt` 聚合 | silver 全表 |
  | 6 | ADS 按 `dt` 聚合 | gold 裁剪 |
  | 7 | RUNS（按 `logical_date` 收窄） | 小表 |
  | 8 | DQ（按 `logical_date` 收窄） | 小表 |
  | 9 | 写入账本 `ops.layer_writes`（按 `logical_date` 收窄，§4.7） | 小表（业务日 × 层 × 运行次数） |

  三条大范围扫描（3、4、5）是 92 天窗口下唯三会随数据量线性增长的地方。P2 用第二个分区字段消掉
  其中两条：#3 的 `GROUP BY source_dt` 与 #5 的 `GROUP BY dt` 现在能按分区裁剪（§5.7）。
  **#4 的对账 join 仍是窗口内扫描**（它按 `event_time` 过滤，只能借 `days(event_time)` 裁到天，
  再 join silver），只是窗口有 92 天上限、外面还有 120s 缓存，量级可控。其余五条随窗口天数增长，
  不随数据量增长。
- **P2 的分区裁剪对老文件是渐进的**：`ADD PARTITION FIELD` 只影响此后写入的文件，历史文件保持旧 spec
  （读结果不变，只是不参与新字段裁剪）。上线后第一次 `EXPLAIN` 看不到裁剪是正常的，要等 `maintain`
  的 `rewrite_data_files` 重写到当前 spec 才收敛（§5.7 / §12）。
- **KPI 今日到达必须是独立的一条查询，不能从窗口结果里算。** 窗口按业务日 `[from, to]` 裁剪，而
  "今天到了多少"按 `arrived_ms` 归集——查历史区间（比如上个月）时，今天到的那一批根本不在结果里，
  从窗口里算是算不出来的（会得到 0 而不是真实值）。这正是 §6.1 强调"两个作用域不许互相引用"的
  实现侧后果，上一版把它写成"从同一份库存结果算，不额外查"是错的。
  **代价与边界**：为了不遗漏「今天到达、业务日是历史日」的目录，`TODAY_ARRIVED_SQL` 不按
  `logical_date` 收窄，会对整个 `ops.data_readiness` 的 `INVENTORY` 行做窗口排序；它仍是小表查询，
  但**规模完全依赖 §5.6 的 `retention`（默认保留 30 天）**——关掉或调大 retention 会让这条查询
  随历史线性变慢。`retention` 清理按 `checked_ms` 删除旧扫描行，因此不会影响近期到达 KPI 的完整性。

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

-- ODS-2：业务日 + 对账（一次查询给出 bizRows / expected / inSilverSameDay / lateMissing / staleMissing）
-- 排序键必须与 bronze_to_silver.sql 逐字一致，否则对账数和 silver 永远差几行
-- 先按 dt 聚合 joined 再 LEFT JOIN biz，避免全 NULL 扩展行被误计成 late_missing=1（§4.4）
-- 主导投递日 source_dt：按 dt, source_dt 计数取众数，并列取最早 source_dt（确定性）
WITH ev AS (
  SELECT order_id, event_time, ingest_time, source_dt, CAST(event_time AS DATE) AS dt
  FROM %s
  WHERE event_time >= CAST(? AS TIMESTAMP) AND event_time < CAST(? AS TIMESTAMP)
  -- 右边界 = 展示窗口末日 to + RECONCILE_LOOKAHEAD_DAYS（7 天看穿 + 2 天缓冲 = to + 9 天，排他上界）
),
ranked AS (
  SELECT order_id, dt, ingest_time,
         row_number() OVER (PARTITION BY order_id ORDER BY event_time DESC, ingest_time DESC) AS rn
  FROM ev
),
latest AS (SELECT order_id, dt, ingest_time FROM ranked WHERE rn = 1),
biz  AS (
  SELECT dt, count(*) AS biz_rows, count(DISTINCT order_id) AS distinct_orders
  FROM ev WHERE dt BETWEEN ? AND ? GROUP BY dt
),
delivered AS (
  SELECT dt, source_dt, count(*) AS n FROM ev
  WHERE source_dt IS NOT NULL GROUP BY dt, source_dt
),
dominant_ranked AS (
  SELECT dt, source_dt,
         row_number() OVER (PARTITION BY dt ORDER BY n DESC, source_dt ASC) AS rn
  FROM delivered
),
dominant AS (SELECT dt, source_dt FROM dominant_ranked WHERE rn = 1),
joined AS (
  SELECT l.dt, l.order_id, l.ingest_time, t.last_processed, s.order_id AS silver_order
  FROM latest l
  LEFT JOIN %s s ON s.order_id = l.order_id AND s.dt = l.dt
  LEFT JOIN (SELECT dt, max(updated_at) AS last_processed FROM %s
             WHERE dt BETWEEN ? AND ? GROUP BY dt) t ON t.dt = l.dt
),
joined_agg AS (
  SELECT dt,
         count(order_id) AS expected,
         count(silver_order) AS in_silver_same_day,
         sum(CASE WHEN silver_order IS NULL
                   AND (last_processed IS NULL OR ingest_time > last_processed)
                  THEN 1 ELSE 0 END) AS late_missing,
         sum(CASE WHEN silver_order IS NULL
                   AND last_processed IS NOT NULL AND ingest_time <= last_processed
                  THEN 1 ELSE 0 END) AS stale_missing
  FROM joined GROUP BY dt
)
SELECT b.dt, b.biz_rows, b.distinct_orders,
       coalesce(j.expected, 0) AS expected,
       coalesce(j.in_silver_same_day, 0) AS in_silver_same_day,
       coalesce(j.late_missing, 0) AS late_missing,
       coalesce(j.stale_missing, 0) AS stale_missing,
       d.source_dt
FROM biz b
LEFT JOIN joined_agg j ON j.dt = b.dt
LEFT JOIN dominant d ON d.dt = b.dt
ORDER BY 1;

-- KPI 今日到达：按到达时刻归集，**不收窄 logical_date**——今天到的可能是历史业务日
-- 这也是它不能从窗口结果里算的原因（§6.4）；扫全库存，规模靠 §5.6 retention 30 天控制
WITH latest AS (
  SELECT logical_date, bytes, file_count, arrived_ms,
         row_number() OVER (PARTITION BY logical_date ORDER BY checked_ms DESC, run_id DESC) AS rn
  FROM ${catalog}.${ops}.data_readiness
  WHERE source = ? AND check_kind = 'INVENTORY'
)
SELECT coalesce(sum(bytes), 0) AS arrived_bytes, coalesce(sum(file_count), 0) AS arrived_files,
       count(DISTINCT logical_date) AS covered_biz_dates
FROM latest WHERE rn = 1 AND arrived_ms >= ? AND arrived_ms < ?;

-- RUN / DQ：一次取区间，服务侧按 (date, job) 聚合
SELECT logical_date, run_id, job, status, exit_code, failure_class, started_ms, finished_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY started_ms;
SELECT logical_date, run_id, "check", severity, observed, threshold, detail, checked_ms
FROM %s WHERE logical_date BETWEEN ? AND ? ORDER BY checked_ms;
```

`dq_results.check` 是 SQL 关键字：Spark 侧写反引号、Trino 侧必须双引号（DDL 注释里已有约定，
`DqResultService` 也是这么写的），不要在这里退化成不加引号。

`arrivedBytes` 的准确含义是「**今天到达的那些业务日目录的当前大小之和**」，不是"今天新增的字节"：
上游往已存在的目录追加文件时，这个数字会跟着最新一次扫描变大，但不会重复计数。要在页面上把这句
写成 tooltip，否则有人拿它和存储的账单对不上就会来问（§12 风险 7）。

## 7. 页面

页面名「数据到达与处理监控」（`/pipeline`）。**独立页，不并进「数据治理」当 tab**（§13）：
治理页已有质量/资产/血缘/保留四块，再塞一张矩阵会把它变成杂物间；而这个页面的读法是
"先看缺口、再动手"，与治理页的"逐表体检"是两种任务。信息架构三层，每层只回答一个问题：

| 层 | 位置 | 回答 | 数据 |
|---|---|---|---|
| 状态条 + KPI | 顶部 | **今天到了多少、有没有该到没到** | `kpi.today` / `kpi.range` |
| 时间轴 / 月历 | 左 | **是哪天的、处理到哪了** | `days[].cells` + 到达量（同一份事实的两种排版，P2 可切） |
| 明细表 | 下 | **具体哪一行要动手** | `days[]` 全字段 + 抽屉 |

### 7.1 布局

```
┌ 状态条： 数据日期 12-10 · 08:12 到达 70MB/96 文件 · 已处理 ✓ 12:26（4h14m） · 库存扫描 13:00 · 最后更新 13:10 [刷新]
├ KPI ────────────────────────────────────────────────────────────────────────
│ 今日到达 70MB ↑12%（按字节） │ 覆盖业务日 1 │ 有缺口 2（断链1/残差1/未扫描0） │ 应到未到 1 ●
├ 左：一条时间轴（默认近 14 个业务日，可切 7/14/30/92）──────┬ 右：状态面板 ──────
│  到达量   ▁ ▂ ▃ ▅ ▇ ▅ ▃ ▂                              │ 完成   11   79%    │
│  LANDING  ■ ■ ■ ■ ■ □ ■ ■                              │ 有缺口  2   14%    │
│  ODS      ■ ■ ■ ■ ■ □ ■ ■                              │ 无数据  1    7%    │
│  DWD      ■ ■ ■ ■ ■ □ ■ ■                              │ 未扫描  0    0%    │
│  ADS      ■ ■ ■ ■ ■ □ ■ ■                              │ ─ 运行中 1 ─────── │
│  RUN      · ✓ · ✓ · ✗ · ✓                              │ transform 12:00 起 │
│  DQ       · · · · · · ✓ ·                              │ ─ 失败明细 ─────── │
│                                                         │ run-x transform    │
├ 明细表（一行一个业务日，可排序/筛选；行点击 → 抽屉）──────────────────────────
│ 数据日期 │ 到达时间 │ 到达量 │ 文件/批次 │ 状态 │ 完成时间 │ 耗时 │ 操作        │
└──────────────────────────────────────────────────────────────────────────────
```

与你给的方案的差异，逐条说明理由：

1. **「漏斗」改成堆叠条，而且切分口径换成"日级状态"。** 未处理 / 处理中 / 已处理 / 失败看着像阶段，
   其实是三种不同的东西混在一起：前两个是"某天整体走没走完"，"失败"是运行记录上的角标，
   "处理中"在湖表里根本不存在（`batch_runs` 只落终态）。所以面板按 `done/partial/missing/noData/unknown`
   切分（与 `kpi.range` 同一套数字，加起来必须等于业务日数），"运行中"单独一行、标明来自服务状态库。
   画成漏斗会暗示"失败是处理中的子集"，读者会去算一个不存在的转化率。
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
| 数据日期 | `dt` | 主键；`days[].sourceDt`（当天事件**占比最高**的投递日，不是最早的那个）作为副标题，对不齐时标黄 |
| 到达时间 | `LANDING.firstTimeMs`（首次到达，`first_arrived_ms`）+ `arrivalBasis` | 多个到达批次时主值给首次到达，副行写「共 N 批 · 近 lastTimeMs」；`_SUCCESS` 的 mtime；`FILE_MTIME` 时标"参考"（§5.3） |
| 到达量 | `LANDING.bytes` / `files` | **不是行数**。行数只有入湖后才有，那是 `ingestRows`，重投会翻倍 |
| ~~分区数~~ → **文件/批次** | `files` + `landing.rounds`（到达批次）+ `ods.batches`（入湖批次） | 单源单分区下"分区数"恒为 1，没有信息量；批次数才有。**两个批次必须分开写**：到达批次是落地库存按 `arrived_ms` 去重的批数（同一批被扫多次算 1 批，>1 = 重投过），入湖批次是 bronze 里该 `source_dt` 的 ingest run 数。两者不等是常态：到了还没处理（到达 1 · 入湖 0）、重投了但只 ingest 过第一批（到达 2 · 入湖 1）；只写一个「批次」会让人把入湖账误读成到达次数。`files` 与 `rounds` 来自库存扫描，`batches` 来自入湖账，对账查询失败不影响它们（§4.2）。`0 / 1` 是合法组合——落地目录没到过（0 文件），但 bronze 里有这一天历史回填的那一批 |
| 状态 | `cells` 归约 | 列出处于**最差状态**的全部层（如 `DWD/ADS 有残差`）；同状态只报最后一层会藏掉上游根因（DWD 有残差时 ADS 只是被封顶） |
| **完成时间** | `ops.layer_writes` 里该日该层最早一条 `first_done=true` 写入事件（§4.7）；没有这类事件退回 `gold.max(updated_at)` / `silver.max(updated_at)` | 两种来源必须由 `completion.basis` 区分：前者的列头写「完成时间」，后者灰字标注「最近写入」 |
| 累计耗时 | `完成时间 − 到达时间` | 首次到达 → ADS 完成；**ADS 缺失时退回 DWD 完成时刻**（悬停按 `doneLayer` 标明终点）。有记账时是真实端到端延迟；退回最近写入时含后来重算的时间，**不是这一次作业的耗时**（作业耗时在抽屉里按 run 给） |
| 操作 | — | 查看详情 / 复制回填命令 / 跳日志；**不在此处触发作业** |

**为什么这一列分两种写法：`完成时间` 与灰字 `最近写入`。** `updated_at` 写的是
`CURRENT_TIMESTAMP()`，一次查询内是常量；而日常 `silver→gold` 是动态分区覆盖，
`SELECT` 读到哪些 `dt` 就把哪些分区整体重写。所以只要日常转换的范围比 `silver` 的 MERGE 窗口宽，
每天都会把所有分区的 `updated_at` 刷成本次运行时刻，`max(updated_at) where dt = D` 对每个 D 恒等，
「完成时间」整列失去区分度，「耗时 = 完成 − 到达」也会把重算时间算成处理时间（越早的业务日越夸张）。
两个入口的窗口因此**必须用同一个 `days`**（`TransformSql.rebuildGold(config, days)` 与
`mergeBronzeIntoSilver(config, days)`）；不限窗口的 `rebuildGold(config)` 只给一次性重建与测试夹具用。

即使窗口一致，最近 `days` 天仍会共用同一次运行的时刻——这是"一次运行覆盖多天"的固有结果。
所以「首次跑完的时刻」只能由作业在写完那一层时自己记下来（`ops.layer_writes`，§4.7），
`updated_at` 反推不出来。有了记账之后：

- 有记账的日子 → 列头「完成时间」，值来自 `completion.doneMs`，`basis = FIRST_DONE`；
- 启用记账之前处理完的日子：DWD 只要 silver 有行就用 `min(updated_at)` 作最早留存写入、
  `basis = EARLIEST_WRITE` 并在悬停里注明是推断（`min == max` 时也取它，可能只写过一次，不再落回
  「最近写入」）；ADS 只能给 `max(updated_at)`，`basis = LAST_WRITE`，同一列渲染成灰字写「最近写入」。

两句话看着只差一个词，但它们对下游是两个不同的承诺：前者能算真实端到端延迟，后者只能说明
"最后一次有人写它是几点"。把两者渲染成同一列同一句话，就是那张「整列都是 12-14 10:38」的看板
在撒谎的方式。

**时间列一律北京时间**（`utils.fmtMinute` / `fmtTime`，固定 UTC+8，不读浏览器时区）：服务端只发
绝对时刻（`Instant` 串或 epoch ms），换算只在渲染层做；「数据日期」列仍是 UTC 日标签（§4.6）。

**抽屉「四层状态」的时间列写三行：次数 · 首末 · 相对到达。** 四层的时刻天然不是一件事——LANDING 是
落地目录出现的时间、ODS 是 `ingest` 写进 bronze 的时间、DWD/ADS 是数据落进湖里的时间。四个裸时刻并排，
会读出「DWD 比到达还早」这种像是链路倒挂的结论；真实原因通常只有两个：上游迟到（`D+6 才到`）、
这一层的这一天来自更早一轮处理（`早于到达 2d 23h`）。

同一天的数据还会被**投多次、处理多次**（12-04 的 bronze 入了 4 批，最早与最晚差三天多），
只写一个时刻等于把重投抹平。所以：

| 行 | 内容 | 来源 |
|---|---|---|
| 1 | `到达 ×N 批` / `入湖 ×N 批` / `写入 ×N 次`（只写过一次 / 数不出次数时只写 `写入`） | `cells[].rounds` |
| 2 | `首 12-09 13:57 · 近 12-11 11:03`（只到过一次/写过一次时只给一个时刻） | `firstTimeMs` / `lastTimeMs` |
| 3 | `首次到达后 36m` / `早于首次到达 2d 23h（更早一轮处理）` / `D+6 才到` | 相对 `landing.firstTimeMs`（没有时退回 `arrivedMs`） |

- **LANDING 的 N** 是 `count(DISTINCT arrived_ms)`：`ops.data_readiness` 是纯 append，每次扫描一行，
  同一批文件被扫多次 `arrived_ms` 不变、真重投（文件 mtime 变了）才 +1。它数的是「看到过几批不同文件」，
  不是扫描次数。
- **ODS 的 N** 是入湖账的 `batch_cnt`（`count(DISTINCT run_id)`）。
- **DWD 的 N** 取两个下限的**较大值**：silver 的 `count(DISTINCT updated_at)`（MERGE 只更新有变化的行，
  每次有改动的 run 会留下一类 `updated_at`，没被碰过的旧行保留当时的时刻；完全没改动任何行的 run 不留痕）
  与 `ops.layer_writes` 去重写入时刻数。**不把两路时刻取并集**：silver 的 `updated_at` 经 Trino 毫秒换算
  与 Spark 写入账本的 `written_ms` 对同一次写入可能差 1ms/跨秒，按精确值取并集会一次数成两次。
  silver 行没有 `write_rounds` 时退回 min/max 两个时刻；两路都没有才为 `null`。
- **ADS 的 N** 以 `ops.layer_writes` 去重写入时刻数为准；gold 是 INSERT OVERWRITE 全量刷新，表里只剩
  最后一次 `max(updated_at)`——若它不与任何账本事件落在同一个 1 秒匹配窗内，说明还有一笔账本没覆盖的
  覆盖写，再 +1（如 12-14 首次完成 13:28 与更晚的最近覆盖写就是 2 次）；没有账本事件时只有最近写入
  记 1。跨来源同一秒内视为同一次写入（吸收毫秒截断/浮点换算误差），账本启用前的中间次数已被覆盖抹掉，
  所以同样只是下限。
- 口径不占第一行，放 tooltip 与图例：DWD/ADS 的 `lastWriteBasis`（`FIRST_DONE` / `EARLIEST_WRITE` /
  `LAST_WRITE`）说明「首」是从哪来的——有记账用首次完成；DWD 无记账时 `min(updated_at)` 作最早写入
  （标 `EARLIEST_WRITE`，弱于记账）；ADS 无记账时只能给 `LAST_WRITE`。
- `cells[].lastWriteBasis` 让 DWD 与 ADS **各自**带口径（`FIRST_DONE` / `EARLIEST_WRITE` / `LAST_WRITE`），
  前端不再靠 `completion.layer` 猜另一层是哪种来源；`cells[].lastUpdatedMs` 仍是「口径对应的时刻」——
  有记账就是首次完成时刻，DWD 无记账时取 `min(updated_at)`（即使 `min == max`）作最早留存写入，ADS 无记账时取 `max(updated_at)`；
  `firstTimeMs` / `lastTimeMs` 把两者拆开给。

「可展开看分区级明细」→ 单源单分区下展开的是**该日 run + DQ 明细 + 三张层明细子表**，
不是分区列表，也不是文件清单（文件清单要服务直连落地区，见 §6.2）。`files` / `bytes` / 到达依据
这四个数就够定位"上游投少了"还是"我们没处理"。

三张子表按层给「每一次」。「每一次」的主语各不相同：到达批次是**每批到达的文件**，入湖是每次 ingest，写入是每次写入痕迹。

| 子表 | 一行代表 | 来源 | 能给全吗 |
|---|---|---|---|
| 到达批次 | 落地区里同一个文件 mtime 的一批文件 | `ops.data_readiness` 该日 INVENTORY 行按 `arrived_ms` 聚合 | **不能。** 两次扫描之间的重投会被新 mtime 覆盖，只能给「至少几批」 |
| 入湖记录 | 一次 ingest（一个 `run_id`） | `bronze_orders` 按 `source_dt` 分组 | 能。bronze 是 INSERT 追加，重投不覆盖 |
| 写入记录 | 一次实际写入（账本事件带 `run_id`；推断行注明依据） | `ops.layer_writes` + `min/max(updated_at)` | **账本启用之日起能**（每写完一层记本轮实际写过的每个业务日）；之前的只剩推断：DWD 最早留存写入（MERGE 保留旧行），ADS 覆盖写只剩最近一次 |

第一张子表按 `arrived_ms` 聚合，不按扫描行铺开：`ops.data_readiness` 是一行一次扫描，同一批文件被扫
5 次就有 5 行，直接铺出来只会让人数错批数。聚合后一行一批，列里的到达时刻就是落地区文件的真实时间
（有 `_SUCCESS` 用它，没有就用最新 parquet 的 mtime），「被扫到 N 次」退成一列观测次数。库存扫描在这里
只是观测者，`run_id` 是扫描批次而不是投递方，所以不展示。

批数仍是**下限**而不是到达次数的全量：上游重新覆盖同一个分区会把旧 mtime 顶掉，两次扫描之间的中间态
在表里根本不存在；扫描启用之前的投递同理。要真正逐次记录到达，得在落地区做变更监听或把扫描间隔压到
小于上游投递间隔，本轮不做；服务端也不直接列落地区目录——落地区是外部依赖（本地目录或对象存储），
读取它属于 ingest 的职责，页面只读湖表与观测表。

「写入记录」不对称是有数据依据的，不是页面偏袒：DWD（silver）用 MERGE，只更新有变化的行，
没被迟到数据碰过的旧行保留第一次写入时的 `updated_at`，所以 `min(updated_at) < max(updated_at)` 时
能把「最早留存写入」推断出来（例如 12-14 有 1813 行留在 10:38、195 行在 11:15 被更新，就能看出改过两次）；
ADS（gold）用 INSERT OVERWRITE 全量覆盖，所有行只剩最近一次写入时刻，第一次只能靠记账。
`ops.layer_writes` 启用后，transform 每写完一层就按 `(dt, layer, run_id)` 追加本轮实际写过的业务日，写入记录因此能点回真实运行；
账本启用之前的历史日没有事件，只能保留上面的推断口径并明确标注，不补造 `run_id`。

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

### 7.4 视图与角色默认（不做双 Tab）

你提的「运维/业务双视角」在真实组织里是对的，但这个仓库的现状不支持它：

- 权限只有 `QUERY / BATCH / AUDITOR / OPS`（`ApiAuthWebFilter.requiredRoles`），**没有"业务"这个角色**；
  默认 Tab 无从判断，只能让用户自己切，等于多一个开关而没有收益。
- 业务要的是"这天能不能用"，运维要的是"哪步坏了"——两者其实是**同一份数据的两种渲染**。
  现在拆两套页面，等于把口径复制两份，迟早漂移。

所以：**单页，两种渲染**（`view=MATRIX|CALENDAR`），不拆 Tab、不复制口径。P2 把"谁先看到哪种"
交给角色，前端只负责允许切换：

| 角色（`ApiPrincipal.roles`） | 默认视图 | 缺省窗口 |
|---|---|---|
| 含 `BATCH` 或 `OPS` | `MATRIX` | `to-13` ~ `to`（近 14 天） |
| 含 `QUERY` / `ANALYST` / `AUDITOR` | `CALENDAR` | `to` 所在整月 |
| 无角色 / 未知角色 | `MATRIX` | 近 14 天 |

规则落点是**服务端**（`PipelineView.defaultFor`），不是前端猜：视图同时决定缺省窗口，若让前端各算一遍，
分享出去的链接在两个人手里会看到不同的日期范围。优先级是"运维角色优先"——同时有 `BATCH` 和 `QUERY`
的人默认矩阵（他知道去哪坏，月历对他只是聚合），消费类角色才用月历（他只关心"这天能不能用"）。

**访问前提要写清**：`/api/pipeline` 在 `ApiAuthWebFilter` 里归 `QUERY`（与 `/api/governance` 同级，
§8 配套改动第 5 条），所以上表实际只作用于能进页面的账号——单 `QUERY` 看到月历，
`QUERY + BATCH` / `QUERY + OPS` 看到矩阵。只有 `BATCH` 或只有 `AUDITOR` 的账号**进不来这个页面**，
默认值对它没有意义；不要把"默认视图"读成"放行规则"。

显式传 `view` 一律覆盖默认（含前端切换写回 URL，见 §7.5）；传了非法值（如 `MONTH`）返回
`CLIENT_BAD_REQUEST`，不静默降级——静默降级会让"我明明选了月历"变成偶发不重现的问题。
显式给 `from`/`to` 时窗口以参数为准，`view` 只决定渲染方式。

**月历布局**（`view=CALENDAR`）：

```
┌ 月历 2026-12   周一起算、周日收              [矩阵] [月历] ← 切换写回 URL
├ 一    二    三    四    五    六    日
│ 30*   1     2     3     4     5     6       * 补齐格：窗口外 → 灰底、不可点
│ 7     8     9    10    11    12    13         tooltip「不在本次查询窗口内」
│ …                                           格内两行：日 / 到达量（空则写「无数据」「未扫描」）
│                                             + 入湖行数（>0 才写）+ 角标 ● ✗ DQ
└ 12-01~12-31 是查询窗口；右边 8 条面板与下方明细表照常显示
```

- **7 列，周一对齐**，`gridStart`/`gridEnd` 补到整周：首行可能是上月尾、末行可能是下月头。
  标题在同一自然月写 `YYYY-MM`；用户手选跨月区间时写 `from ~ to`——只写 `to` 的月份会在跨月时撒谎。
- **窗口外是 `null`，不是灰格状态**：不写状态色、不显示"无数据"，只做灰底且不可点——
  "这次没查"与"确实没有"必须能分开（§6.1）；画成灰格就是造数。
- 格内只放日期 + 到达量 + 入湖量 + 三个角标（`overdue` ●、`run.failed` ✗、`dqStatus=ERROR` DQ）。
  四层明细、对账、runs、DQ 明细都在抽屉里——格子放不下，也不该让人以为月历是缩略版矩阵。
- 点格 = 抽屉 `date=D`，与时间轴同一个动作、同一个 URL 参数；未来日也可点（接口允许查未来，
  返回 `NO_DATA` + `future=true`），只是没有可看的处理结果。
- **切换不是重新取数**：`calendar.weeks` 就是本次响应 `days[]` 的重排（0 额外查询）；只有换窗口
  才真的再查一次。

订阅通知（邮件/IM）不在本期范围：服务里没有通知设施，`ops` 下也没有"告警事件"表，
硬做只能靠前端定时轮询，那是假的订阅。

### 7.5 交互与刷新

- **筛选条件写进 URL**（`#/pipeline?from=&to=&axis=&view=&status=&date=`），与现有 `#/jobs?run=` 一致：
  链接可分享、刷新不丢状态、下钻可回退。`view` 省略表示"用角色默认"（§7.4），所以"默认视图"和
  "显式选了某种视图"在 URL 上可区分——否则用户切回默认视图时会被自己的旧参数钉住。
- **切视图同时换窗口**：`MATRIX` → 近 14 天（`anchor` 落在今天，不落未来），`CALENDAR` → `anchor`
  所在整月；`anchor` 取当前 URL 的 `to`，但**钳到今天**——否则从月历切回矩阵时 `to` 还是月末，
  近 14 天会整窗落在未来，看起来像"页面坏了"。用户手选的 `axis`（业务日/处理日）跨视图保留，
  它回答的是另一个问题，不该被渲染方式重置。
- **月历格子的数据来源就是 `days[]`**：`calendar.weeks` 是同一批 `DayView` 的重排，不额外查库
  （31 天窗口仍是 9 条查询，单测 `calendarViewDefaultsToWholeMonthOfTodayWithoutExtraQueries` 钉住）。
  `gridStart/gridEnd` 补齐到整周（周一~周日），**窗口外的格子是 `null` 而不是 `NO_DATA`**：
  把"没查"画成"没数据"就是造数。月历格子只给状态色 + 两个角标（`overdue` 红点、`runFailed` `✗`、
  `dqStatus=ERROR` `DQ`），不塞四层明细——那是抽屉的事，塞进格子既看不清也点不准。
- **联动**：点 KPI「未完成」→ 表格 `status!=OK`；点时间轴某格 / 月历某格 → 抽屉 `date=D`；
  点失败明细 → 表格 `status=FAILED`；所有联动只维护一份筛选状态（URL），组件不各自持有。
- **刷新**：60s 轮询 + 手动刷新（服务端 TTL 120s，比轮询长一倍，见 §6.4），顶部显示「最后更新 hh:mm」
  与「库存扫描于 hh:mm」。两者要分开显示——数据是新的不代表上游扫描是新的。页面切到后台
  （`visibilityState !== 'visible'`）时停轮询。
- **告警入口**：顶部红条由 `kpi.range.overdue` 计算（含日期列表），**不做告警历史**：
  系统里没有告警存储，历史记录要靠审计/日志另做，页面只回答"现在有没有"。
- **空态**：`warnings` 非空时在顶部显式列出（哪一层没读到），不要只在 console 里。

## 8. 代码落点与命名

| 新增 | 说明 |
|---|---|
| `lake-service/.../pipeline/service/PipelineCalendarService.java` | 用例编排：取数、拼装、KPI、缓存、降级 |
| `.../pipeline/model/PipelineView.java` | 视图枚举 + 角色默认（`defaultFor`）与参数解析（`parse`），纯函数（§7.4） |
| `.../pipeline/model/PipelineCalendarView.java` | 响应（嵌套 `Kpi` / `Day` / `Cell` / `Latency` / `RunSignal` / `DqSignal` / `Reconciliation`；P2 增 `view` + `Calendar`） |
| `.../pipeline/model/PipelineDayView.java` | 单日详情 |
| `.../pipeline/model/PipelineStatus.java` | 状态枚举 + 判定（纯函数，单测主战场） |
| `.../controller/PipelineController.java` | 两个 GET，参数校验，`Mono.fromCallable` 包 blocking |
| `platform-common/.../catalog/TablePartitioning.java` | 解析 `SHOW CREATE TABLE` 的 `PARTITIONED BY` 子句（`fields` / `hasField`），只为分区演进做幂等判定（§5.7） |
| `platform-common/.../sql/migrate/V11__silver_add_dt_partition.sql` | silver `ADD PARTITION FIELD dt`（§5.7） |
| `platform-common/.../sql/migrate/V12__bronze_add_source_dt_partition.sql` | bronze `ADD PARTITION FIELD source_dt`（§5.7） |
| `spark-batch/.../job/InitJob.java`（`prepareSilverPartition` / `prepareBronzePartition`） | 按 `hasField` 判缺失再演进，**源列不存在则跳过**（老 bronze 的 `source_dt` 由 `IngestJob` 补），失败后 `refreshTable` 复查（并发 init 幂等） |
| `platform-common/.../sql/migrate/V10__ops_readiness_add_scan_columns.sql` | §5.3（四列）；**同时改 `sql/ddl/55_ops_data_readiness.sql`**，两处逐字一致 |
| `spark-batch/.../ReadinessWriter.java` | 从 `ReadinessJob.writeReadiness` 抽出的共用 writer，12 字段 + 双轨 `check_kind`（§8 配套改动第 2 条） |
| `spark-batch/.../job/ReadinessScanJob.java` | INVENTORY 模式：扫窗口内每天、写库存行；复用 `ReadinessJob` 的来源校验与 `ReadinessWriter`；根目录不可达直接 `RetryableJobException`（§5.6） |
| `scheduler/airflow/dag_lakehouse_inventory.py` | `readiness-scan` 的**调用方**：`0 */6 * * *` 独立 DAG，命令内只对退出码 3 重试（§5.2.1）。没有它，库存只能手动 POST，页面永远「未扫描」 |
| `lake-ui/src/views/PipelineView.vue` | 状态条 + KPI + 时间轴 / 月历（两种渲染共用 `days[]`）+ 明细表 + 抽屉 + 视图切换 |
| `lake-ui/src/api.js` | `pipelineCalendar({from,to,source,axis,view})` / `pipelineDay()` |
| `lake-ui/src/router.js` + `AppShell.vue` NAV | 新路由「到达与处理」 |

配套改动（不改会出错的地方）：

1. **基表 DDL 与 `V10` 必须同构，且 `InitJob` 要兜底——三处都要落，不能假设互相带动。**
   现在 `55_ops_data_readiness.sql` 只有 8 列；新环境 `init` 建出来的表就是这 8 列，`readiness-scan`
   第一轮写入会因缺列直接失败（而老库走 `V10` 反而没事）。所以：
   - `sql/ddl/55_ops_data_readiness.sql` 直接补成 12 列，**列定义与 `V10` 逐字相同**（含 `COMMENT`，
     否则 Spark 侧和 Trino 侧 `DESCRIBE` 出来两套注释）；
   - `V10__ops_readiness_add_scan_columns.sql` 服务"已建表但没这四列"的环境，与 `V9` 同模式；
   - `InitJob` 新增 `prepareReadiness`，用已有的 `addColumnsIfMissing`（它本来就是"按列组渲染迁移"
     的通用方法，只是没给 readiness 用过）；`EvolveJob` **不参与**——它现在只处理 silver 的 `channel`，
     没有通用补列能力，把 readiness 塞进去会把它变成杂物间。
     **两处实现细节，照抄 `V9` 会踩**：
     (a) `addColumnsIfMissing` 内部用 `Migrations.columnDefinition(col)` 拼列定义，而它查的是
     `COLUMN_FRAGMENTS` 注册表，**未注册的列名直接抛 `IllegalArgumentException`**。四列只属于
     `data_readiness`（同名不同表注释还会不一样），所以应该走 `dqResultsLogicalDate()` 那种
     "按表专用"的先例（`Migrations.readinessColumnDefinition(String)`），不要把四个片段塞进通用注册表。
     (b) `prepareBatchRuns` 里那个 `columns` 变量取的是 `batch_runs` 的列；`prepareReadiness` 必须
     自己 `spark.table(readiness.fqn()).columns()`，照抄会把 batch_runs 的列名当成 readiness 的现有列，
     于是四列永远"缺失"、每次 init 都重跑一遍 ADD COLUMNS（第二次就因列已存在而失败）。
2. **`ReadinessJob.writeReadiness` 要提成共用 writer，不能复制一份。** 它现在是 `private`、硬编码
   8 字段 `StructType`、`RowFactory.create` 位置构造。抽成 `spark-batch/.../ReadinessWriter.java`
   （与 `RunRecordWriter` 同层同风格，package-private + 静态方法），schema 扩到 12 字段。
   两条必须写明的语义差异：
   - **`RunRecordWriter` 是旁路，写失败不改退出码；`ReadinessWriter` 相反**——就绪信号就是这个作业的
     产物，写不进去必须非 0（沿用现在 `RetryableJobException` 的语义，"结论发布不出去不算成功"）。
   - **`GATE` 行显式写 `check_kind='GATE'`**，四个库存列写 `NULL`。新数据双轨带值，只有迁移前的历史行
     是 `NULL`（读侧已用 `GATE OR NULL` 兼容）。别让 `GATE` 行顺带长出 `bytes`/`arrived_ms`——
     那会让"到达量"在闸门行上也有值，读侧迟早有人拿错行。
3. `ReadinessService.check()` 的 SQL 加 `GATE` 过滤 + 单测（§5.3）。
4. `LakeJobs` 新增 `READINESS_SCAN`（进 `NAMES` / `METAS`，`RunSemantics.AUDIT_WRITE`，**不进**
   `ORDERS_PIPELINE_JOBS`——不写业务表就不该抢管道租约；同时它必须进 `NAMES`，否则
   `allowed-jobs` 白名单与页面卡片都看不到它，等于没有触发入口）；`BatchApp.register(new ReadinessScanJob())`。
   `readiness` 的原文案若按"单日闸门"描述，补一句说明两个作业的分工（`LakeJobs` 是页面文案的单一事实源）。
   **`BatchJobService.withIngestSource` 的 `needsSource` 必须加上 `READINESS_SCAN`**：这个方法目前只给
   `ingest` / `all` / `readiness` 补 `--ingest-source`，漏了它，服务提交的扫描会读
   `platform.ingest.source` 而不是 `lake.batch.ingest-source`，库存写到另一个 source 名下，
   页面按 `orders` 查永远是 `UNKNOWN`——这正是该方法注释里警告过的坑。
5. `ApiAuthWebFilter.requiredRoles`：`/api/pipeline` 归入 `QUERY`（与 `/api/governance` 同级）；
   `readiness-scan` 的提交走既有 `/api/batch/{job}`，自动继承 `BATCH` 角色，不需要新规则。
6. 新配置项进 `conf/platform.properties` 与 `LakeProperties`：
   `platform.pipeline.arrival-deadline-hour`（默认 `6`，UTC；`-1` = 不判到期，§4.5）、
   `platform.pipeline.reconcile-grace-days`（默认 `2`，§4.4）、
   `platform.pipeline.readiness-retention-days`（默认 `30`，库存表按 `checked_ms` 的保留天数，§5.6）、
   `lake.pipeline.cache-seconds`（默认 `120`，必须大于前端轮询间隔，§6.4）。
   固定值不进代码常量——期限是业务约定，必须能在部署侧改（§13.1）。
7. **`92` 是一个常量，不是两处字面量，也不是第三个配置项。** 它同时是 `ReadinessScanJob` 的 `--days`
   默认值和接口跨度硬上限，两边必须引用同一个符号（放 `platform-common`，例如
   `PipelineLimits.MAX_WINDOW_DAYS`），并加一条断言 `ReadinessScanJob.DEFAULT_DAYS ==
   PipelineLimits.MAX_WINDOW_DAYS`。在作业里写 92、在 Controller 里再写 92，就是本文反复警告的
   "看起来对、实则复制两份"——而且它不会报错，只会在某天有人调大窗口时让作业少扫几天。
8. `docs/ARCHITECTURE.md` §2 与 `AGENTS.md` 目录树补 `pipeline/` 包与文档链接。

## 9. 测试与验收

**单测（platform-common / lake-service）**

- `PipelineStatusTest`：§4.3 的优先级逐条覆盖，特别是
  「LANDING 无库存行 → UNKNOWN 而不是 NO_DATA」与「库存行更新但闸门结论不变」；
- 对账拆分：构造 `B_biz / O / E / inSilverSameDay / S / S_cancel / G_cnt` 的用例，断言
  `dupEvents / movedOut / lateMissing / staleMissing / staleRows` 五个派生量与恒等式 1、2 的残差；
  特别要有两条用例：一条证明 **`B_biz = S - staleRows + missing + movedOut + dupEvents` 恒成立**
  （它是定义式，不该被当校验），另一条证明 **`O` 与 `E` 混用会算错**（取一个"事件在这天、最新在次日"
  的订单，`dupEvents` 必须仍为 0）；
- KPI 作用域：同一份数据分别按 `arrived_ms` 与 `dt` 归集，断言今日/区间两个数字**不相等也不互相引用**
  （例如今天到的批次里含 2 个业务日：`today.coveredBizDates=2`，而 `range.bizDates` 不因此变化）；
  再补一条：查询**历史区间**时 `kpi.today` 仍能返回今天到达的真实值（证伪"从窗口结果算"的实现）；
- 计数闭合：`done + partial + missing + noData + unknown == bizDates`，且 `days.length == bizDates`
  （示例里 27+1+1+1=30 与 14 天窗口矛盾的错，靠这条断言挡住）；
- 未来日计入 `kpi.range`：查询窗口含未来日时 `bizDates` 仍等于 `days.length`，成功查询且无行的未来日
  按 `NO_DATA` 计入 `noData` 并返回 `future=true`（查询失败等真实状态不被 `future` 覆盖成 `NO_DATA`）；
- 到期判定：`D+1 06:00 UTC` 前不判 `overdue`、之后判、库存过期时不判、`arrival-deadline-hour=-1`
  时恒不判（§4.5 四条边界）；
- 窗口缺省：不传 `from`/`to` 时返回 14 个业务日（`from = to - 13`），且 `kpi.range.bizDates = days.length`；
- **视图（P2）**：`PipelineViewTest` 覆盖角色默认（运维类 → `MATRIX`、消费类 → `CALENDAR`、
  空/未知 → `MATRIX`、`BATCH`+`QUERY` 双角色 → `MATRIX` 优先）与 `parse` 的非法值；
  `PipelineCalendarServiceTest` 覆盖三件事——(a) 传 `CALENDAR` 且不给 `from`/`to` 时窗口是**整月**
  且仍是 9 条查询（证明月历是 `days[]` 的重排，不是新口径）；(b) `calendar.weeks` 周一开、周日收，
  窗口外格子是 `null` 而不是 `NO_DATA`，窗口内格子与 `days[]` 同状态同数字；(c) 缓存键含 `view`，
  两种视图在同一区间**不共享**缓存条目（少了这条，先访问矩阵的人会把月历页也喂成矩阵）。
  另有一条 `invalidViewIsBadRequest`（`MONTH` → 400，`" calendar "` 容忍大小写与空格）。
- 参数校验：`from > to`、跨度 93 天、非法日期 → 400；
- **常量同源**：`PipelineLimits.MAX_WINDOW_DAYS == ReadinessScanJob` 的 `--days` 默认值（§8 配套改动第 7 条）。
  这条断言的作用不是测数，是防止两处各写一个 92；
- **DDL 漂移守卫**：读 `sql/ddl/55_ops_data_readiness.sql` 与 `V10` 的文本，断言四列都在、且列定义
  逐字相同（`SqlResourcesTest` 已有目录级覆盖的先例，`IngestGuardsTest` 是同类守卫的样板）。
  这条挡的是"新环境建表缺列、老库升级正常"这种只在第一次部署时才炸的问题。

**集成（spark-batch）**

- 复用 `IcebergLocalRoundTripTest` 的夹具：写入两天数据、重投一天、制造一条迟到事件，然后断言
  `readiness-scan` 写入的行数 = `--days`（**不是目录数**——缺目录的那些天也要有行，否则
  `NO_DATA` 与 `UNKNOWN` 分不开）、`bytes>0`、`arrived_ms` 非空、`arrival_basis` 与有无 `_SUCCESS`
  一致、重投那天的 `batches = 2`；
- 同一个目录放一个晚于 parquet 的 `_SUCCESS`，断言 `arrived_ms` 取的是 `_SUCCESS` 的 mtime 而不是文件 mtime；
- **列文件口径**：往 `dt=D/nested/` 再放一份 parquet，断言 `file_count` 把它算上——库存必须和
  `ingest` 的递归读取同口径，非递归会在落地区多一层子目录时让页面报"没数据"而管道照常入湖（§5.2）；
- **失败路径（§5.6）**：`chmod 000` 某一天的目录 → 该天 `ready=false` + `reason` 以「读取落地区失败」
  开头、`file_count=0`、`bytes` 为 `NULL`，页面该天 LANDING 为 `UNKNOWN`（读取失败，不是 `NO_DATA`、
  不触发 `overdue`、不伪造 `files/bytes=0`），其余天照常判定且窗口行数仍等于 `--days`；
   **根目录不存在**（`--ingest-source` 指到一个没建的目录）→ `RetryableJobException`，
   **整窗都列不出来**（根目录去掉 `x` 位）→ 同样失败；两种都断言这一批**一行都没写**。
   没有这两条，"整窗读不到判失败"就只是一句注释——`exists(子目录)` 在路径配错时是安静返回 `false` 的；
- 触发路径：`LakeJobs.NAMES` 含 `readiness-scan`、`METAS` 有对应文案、`lockKeyOf("readiness-scan") == null`、
  `BatchJobService.withIngestSource("… --job readiness-scan", "readiness-scan", "data/fixtures/orders")`
  返回的命令**带 `--ingest-source`**——这四条任一缺失，P0 做完也没有调用方或扫错目录（§5.2.1 / §8 配套改动第 4 条）；
- **全新仓库直跑扫描**：`init` 之后不跑 `V10`，直接 `readiness-scan`，断言写入成功——覆盖"基表 DDL
  已带四列"这条路径。只测老库升级（先建 8 列表再补列）会漏掉第一次部署的情况；
- **`GATE` 行不携带库存字段**：跑一次 `readiness --logical-date D`，断言新行 `check_kind='GATE'`
  且 `bytes` / `arrived_ms` / `arrival_basis` 均为 `NULL`；再跑 `readiness-scan`，
  断言 `ReadinessService.check` 仍返回原来那条 `GATE` 结论（§5.3 / §8 配套改动第 2 条）；
- `ReadinessService` 的兼容测试可在 `lake-service` 用假 `QueryResult` 直接喂两行（GATE 旧、INVENTORY 新），
  断言仍返回 GATE 的结论；
- **分区演进（P2）**：`IcebergPartitionEvolutionTest` 在本地 Hadoop catalog 上真跑——先按旧 spec
  建表写一天，`InitJob` 后 `SHOW CREATE TABLE` 出现新字段，**新写入的文件路径带 `/dt=`（`/source_dt=`），
  老文件路径不变且仍能被新字段过滤读到**（演进只改元数据，不重写历史）；同一张表连续 `InitJob`
  两次，分区字段不重复、不抛 `Cannot add redundant partition field`；
  另有一条**列还没补**的老仓库用例：bronze 连 `source_dt` 列都没有时 `init` 必须成功且不动 spec，
  补列后第二次 `init` 才加分区（否则「先 init 后 ingest」的部署顺序第一步就失败）。
  这条挡的正是"没有 spec 查询 API、只能靠解析 DDL 判幂等"这个实现最容易退化的地方；
- **迁移文本守卫**：`SqlResourcesTest` 断言 `V11`/`V12` 的 SQL 与 `Migrations` 里的渲染结果一致，
  且**不含 `ADD COLUMNS`**（写成补列就完全无效，还会静默通过）。

**手工验收清单**

1. 落地区删掉中间某天 → 下一次 `readiness-scan` 给那天写 `files=0` 的行，该天 LANDING `NO_DATA`、
   下游 `NO_DATA`，不出现红格（除了到了期限后的 `overdue` 红点）；
2. 有目录但 bronze 没入 → LANDING `OK`、ODS `MISSING`，抽屉给出 `ingest --backfill` 命令；
3. 同一夹具重投两次 → ODS 格 `batches=2`，行数翻倍但颜色、`bytes`、环比都不变；
   水位线追平后仍要能发现重投：日常 `ingest` 会对到达时刻（`_SUCCESS` mtime，否则最新 parquet mtime）
   晚于该日最近 `ingest_time` 的旧日期重读（`IngestJob.redeliveredDays`），否则旧日期被重投会被
   `max(source_dt)` 静默跳过，页面停在「到达 2 批 · 入湖 1 批」；显式 `--days` / `--backfill` 不参与探测；
4. 制造一条 `ingest_time` 晚于 `T(D)` 的事件 → `lateMissing>0`，宽限期内只灰不黄；把
   `reconcile-grace-days` 配成 `0`、到 D+1 再跑 → 变黄并给回填命令；
5. 跑一次失败的回填 → 该日 run 红点，但已有数据的状态不被改写；
6. 停掉 Trino → 页面 503，不是"全绿"；
7. `ops.data_readiness` 清空 → LANDING 全 `UNKNOWN`（文案"未扫描"），ODS 仍可判定；
8. 把系统时间调到 `D+1 06:00` 之后、`D` 的目录不存在 → 顶部红条 + 该日 LANDING 红点；
9. 只看 `arrivalBasis=FILE_MTIME` 的日期 → 到达时间旁有"参考"标记，不参与 SLA 结论；
10. `POST /api/batch/readiness-scan`（operator 账号）→ 202 + 一条运行记录；再用 `queries` 账号提交
    → 403，证明权限沿用既有映射而不是新开的口子；
11. 挂上 `scheduler/airflow/dag_lakehouse_inventory.py`（或 crontab 一条）后**不再手工 POST**：页面
    「库存扫描」时间每 6 小时自己前进一次；把落地区根目录改名再等一轮 → DAG 任务失败（退出码 3
    重试），页面**不**变成整窗红点，仍显示上一批库存与"已过期"标记——这正是"扫描没跑"与
    "上游没数据"必须分开的验收点（§5.2.1 末段）。

## 10. 分期

| 期 | 内容 | 完成标志 |
|---|---|---|
| **P0-1 表结构** ✅ | `sql/ddl/55` 补四列 + `V10` 迁移 + `Migrations.addReadinessScanColumns` + `InitJob.prepareReadiness` + `ReadinessWriter`（12 字段、双轨 `check_kind`） | 新仓库 `init` 建出的表就有 12 列；老库跑一次 `init` 后同样 12 列 |
| **P0-2 作业** ✅ | `ReadinessScanJob`（`--days` 默认取 `PipelineLimits.MAX_WINDOW_DAYS`、缺目录也写行）+ `LakeJobs` / `BatchApp` 注册 + `withIngestSource` 加白名单 + **定时入口** `scheduler/airflow/dag_lakehouse_inventory.py`（每 6 小时，§5.2.1） | `POST /api/batch/readiness-scan` 返回 202，`ops.data_readiness` 出现 `check_kind='INVENTORY'` 的窗口行；**且不手工提交时页面库存也会自己刷新**（否则 P0 做完了也没有调用方，§5.2.1） |
| **P0-3 接口** ✅ | `POST /api/pipeline/calendar`（含 `kpi`）+ `GET /api/pipeline/days/{date}`，9 条查询 | 用 curl 拿到正确的 `date × layer` 矩阵与 KPI，口径单测全绿 |
| **P0-4 页面** ✅ | `PipelineView.vue`：状态条 + KPI + 时间轴 + 明细表 + 抽屉 | 第一眼能答"今天到没到、覆盖几天、还有多少没处理、有没有该到没到" |
| **P1** ✅ | `--days 7` 改为读水位线（`max(source_dt)`）；`nextAction` 命令文案 | 日常窗口由数据定义、重跑不再报「没文件」；回填命令补 `--backfill-key`，复制即可执行 |
| **P1** ✅ | `dq_results` 的逐日覆盖：日常 quality 给 `--days` 窗口内每个有数据的日子都写一组检查（`gold_row_count` 保持全表口径） | 历史日的 DQ 不再是空白；无数据日不写假 PASS |
| **P1** ✅ | `data_readiness` 的 retention：`retention` 作业按 `checked_ms` 只留最近 30 天（只删 `INVENTORY`，GATE 行不动） | 库存表不退化成年积月累的日志；dry-run/execute 都留审计 |
| **P2** ✅ | 月历视图（`view=CALENDAR`）与角色默认视图（`PipelineView`）；bronze 加 `source_dt`、silver 加 `dt` 分区（`V11`/`V12` + `InitJob` 幂等演进） | 消费类角色打开就是月历、运维类打开是 14 天矩阵；`SHOW CREATE TABLE` 里两个字段都在、新文件落到新分区、92 天窗口不再全表扫 |

**P0-1 → P0-2 是硬依赖，不能并行。** 表结构没就位时，`ReadinessScanJob` 的写入会因缺列失败，
矩阵里 LANDING 那行永远是空列——先写作业的人会对着"跑成功了但什么都没写进去"调半天（如果
`ReadinessWriter` 按旁路语义静默失败，连报错都没有）。P0-3 的验收同理依赖 P0-2 真的产出过行，
否则只能拿手工插的假数据试口径。**先 `init` 一次，确认 `DESCRIBE` 是 12 列，再动作业。**

P1 第一条依赖本设计的口径：水位线本身就是"上游最新一天"，与页面读的是同一个事实。

## 11. 非目标

- 不做实时（分钟级）刷新，不做推送；页面的 SLA 是"分钟级延迟可接受"。
- 不替代 `readiness` 闸门：闸门仍然是 fail-closed 的调度前置检查，页面是观测面，两者共用一张表但
  `check_kind` 分开。
- 不做多源自动发现：`source` 参数先只支持配置里的那一个，接口留参数是为了以后多上游，不是为了现在
  扫全盘。**多 `readiness-sources` 时的边界**：`platform.readiness.sources.*` 可以配多个上游目录，
  但日历的 `source` 参数只过滤 LANDING 的 `ops.data_readiness` 行（`source = ?`）；ODS/DWD/ADS
  的 bronze/silver/gold 表没有 source 维度，所有 source 共用一份湖表，因此切 `source` 只改变 LANDING
  与基于它的到期/扫描提醒，下游层仍是全局口径；要按 source 拆分下游需要给湖表加 source 列并改
  入湖/转换链路，属于独立需求，不在本设计内。
- 不做"从页面修复数据"：只给命令文本，不触发作业。
- 不把 Iceberg 快照当日级事实：快照是表级，`GovernanceService` 的 `freshness` 继续只在资产页出现。
- **不做业务/运维双 Tab、不做订阅通知、不做告警历史**（理由见 §7.4）：没有业务角色可挂、没有通知设施、
  没有告警事件表。这三样都是独立需求，不该塞进这个页面顺带做。
- 不做"处理中"的细粒度进度（当前跑到第几个分区）：Spark 作业不上报进度，硬编一个百分比是假的。

## 12. 风险与已知限制

1. **两处大范围扫描**：对账里的 bronze 窗口 join silver 仍按 `event_time` 扫窗口（只能借
   `days(event_time)` 裁到天）；`GROUP BY source_dt`（bronze）与 `GROUP BY dt`（silver）已由 P2 的
   第二个分区字段消掉，但**只对此后写入的文件生效**，历史文件要等 `maintain` 的 `rewrite_data_files`
   重写到当前 spec 才收敛（§5.7）。缓解仍是 120s 缓存 + 92 天上限。
2. **库存延迟**：`readiness-scan` 不跑，LANDING 行就是 `UNKNOWN`。这是刻意的取舍，页面必须把"未扫描"
   写得足够显眼，否则会被读成"上游没数据"。**扫描频率 = 数据新鲜度**（建议 4 次/天，§5.2.1）。
3. **`arrived_ms` 依赖上游写 `_SUCCESS`**：本地拷文件时 mtime 是生成时间，可能与投递时刻无关。
   `arrivalBasis=FILE_MTIME` 时页面必须标"参考"，且**不参与 SLA/overdue 结论**（§4.5 只认库存新鲜度，
   但真实投递延迟的判定要等 P1 把 `_SUCCESS` 写进入湖契约）。验收口径（§5.3）：
   - **重投/刷新 mtime**：上游重投、覆盖同名文件或重写 `_SUCCESS` 会刷新 mtime，库存视为新一批到达
     （`arrived_ms` 更新、到达批数 +1）；仅复制/`touch` 未新增数据也会被记一次到达，页面不把它当业务量。
   - **时钟漂移**：`arrived_ms` 是执行扫描的机器读到的文件系统/对象存储 mtime，`checked_ms` 与页面
     `now` 来自作业/服务各自时钟；部署要求 NTP 同步，漂移只影响延迟与 `kpi.today` 归集，不改变
     `overdue` 判定。
   - **S3/对象存储同步延迟**：mtime 是文件在落地区可见时的时间，同步/最终一致造成的延迟会体现在
     到达时间上；上游必须最后写 `_SUCCESS`，无 `_SUCCESS` 时 `FILE_MTIME` 只作参考，读侧不猜测补偿。
4. **到期规则没有工作日历**：`D+1 06:00` 对每天都一样，周末/节假日照判。真实业务要按排期表，
   那是排期系统的事；在页面里硬编码节假日，会把"配置错误"伪装成"数据问题"。
5. **`data_readiness` 膨胀**：每次扫描追加 `--days` 行，4 次/天 ≈ 368 行/天、13 万行/年。
   量级不大，但没有 retention 就会从"事实"退化成"日志"；P1 已由 `retention` 作业按 `checked_ms`
   保留 30 天（只删 `INVENTORY`，GATE 行不动——`check_kind` 让这条清理可以写得精确）。
6. **跨作业 `run_id` 不能对齐**：回填的 `run_id` 是按作业编的（`lake-backfill-<job>-<date>`），
   `ingest` 与 `transform` 拿不到同一个批次 ID（`gap/G02_BACKFILL_DESIGN.md` §4.1 已记录）。
   所以页面只能按 `logical_date` 关联运行，不能按 `run_id` 串成 DAG；抽屉里要把这一点写成说明，
   免得有人拿 `run_id` 去 join 然后发现对不上。
7. **`arrivedBytes` 是"目录当前大小"，不是"新增字节"**：上游往同一目录追加文件时它跟着变大，
   但不会累计重复计数。与存储账单对不上是正常的（账单含副本、快照、旧版本文件），
   tooltip 里必须写清，否则会被当成计量口径。
8. **「运行中」来自状态库，不在湖表**：状态库重启或作业被 kill 后，这个数字会回到 0。
   这不是数据错误，但会让人以为作业从没跑过——抽屉里要能同时看到 `batch_runs` 的历史。
9. **`source_dt IS NULL` 的历史行**：迁移前无法归属的数据单独一行，`ingestRows` 里不含它们；
   抽屉里单列"未归属 N 行"，不并进任何一天。
10. **时区两套、缺一不可**：**数据侧**全部按 UTC（`platform.spark.timezone` 默认 UTC）——分区
    `dt`/`source_dt`、业务日、到期期限；改这个等于改契约，必须同步本文与 `ARCHITECTURE.md`
    （与 G02 §3.1 同一约定）。**展示侧**按展示时区（默认北京；唯一来源是
    `PlatformConfig.DEFAULT_DISPLAY_ZONE` → `/api/config` 的 `display` 段 → 前端 `utils.displayZone`，
    §4.6 与 [TIME_SEMANTICS.md](TIME_SEMANTICS.md) 规则 6）：时刻、缺省窗口的「今天」、`kpi.today`
    与 `arrivalDays` 的日界。两处口径不同是**故意的**，但展示侧只能有一份偏移量——
    服务端与前端各写一个 `+08:00`，会让到达时刻落在相邻那一天的柱子上。
    `future` 留在 UTC：北京 08:00 前，北京时间的今天这一天的业务日还没开始（§4.6）。
11. **对账窗口右边界**：`to + 9` 天（7 天看穿 + 2 天缓冲，排他上界）只能挡住窗口末端之后
    7 天内的事件搬日；如果上游的事件时间乱序超过看穿窗口（旧事件补投），窗口末端日期的
    `staleMissing` 会有噪声。这是事件时间本身的性质，不是查询能修的；页面文案不要把它说成"漏处理"，只说"待核对"。
12. **`TODAY_ARRIVED_SQL` 全表扫描库存表**：为了不漏掉「今天到达但业务日很早」的目录，它不能按
    `logical_date` 收窄；规模依赖 §5.6 的 `retention`（按 `checked_ms` 保留最近 30 天，约 1.1 万行）。
    retention 被调大/关闭时这条查询会随历史线性变慢；`invalidate()` 也只清当前实例缓存，多实例最坏
    多等一个 TTL（≤120s）。

## 13. 决策记录

2026-12-11 评审落定，四项已决，不再是待议项：

| # | 项 | 决定 | 影响面 |
|---|---|---|---|
| 1 | 时间轴主轴 | **业务日 `dt`**。`ARRIVAL_DATE` 只作为可切换视图，柱子按 `arrived_ms` 归集、阶段行仍按 `dt`（§4.1）；默认值固定在 `BIZ_DATE` | 接口 `axis` 参数、KPI 归集口径、前端 x 轴 |
| 2 | 页面位置 | **独立页**「数据到达与处理监控」（`/pipeline`），不并进「数据治理」当 tab | 路由 + `AppShell` NAV、`/api/pipeline` 权限归属 |
| 3 | 默认窗口 | **14 个业务日**（`from = to - 13`），快捷档 7 / 14 / 30，硬上限 92 天 | §6.1 参数缺省、前端快捷项、`--days` 默认值 |
| 4 | 库存列 | **`check_kind` + `bytes` + `arrived_ms` + `arrival_basis` 一次加进 `V10`**，不拆成 P1 | §5.3 DDL、`readiness-scan`、KPI 的 MB 与到达时间 |

同日评审还推翻了上一版的三个实现选择（不是偏好问题，是原样写下去会做错）：

| # | 原写法 | 改成 | 理由 |
|---|---|---|---|
| 5 | `ReadinessJob --scan-all` | **新作业名 `readiness-scan`** | 提交链路没有 argv 通道，`--scan-all` 在标准部署里没有调用方（§5.2.1） |
| 6 | `arrivalBasis` 从 `reason` 派生 | **`arrival_basis` 列直读** | 就绪日 `reason` 为空，派不出来（§5.3） |
| 7 | 对账的"恒等式 3 + `awaitingWindow` 按 `--days` 窗口判定" | **区分 `O`（有事件）与 `E`（最新事件在本日），以 `T(D)=silver.max(updated_at)` 为事实拆出 `movedOut`/`lateMissing`/`staleMissing`/`staleRows`** | "窗口"是运行时参数，不是数据事实；`B_biz - E` 会把"搬日"误算成"重复事件"（§4.4） |
| 8 | 只列存在的目录 | **窗口内每天都写一行** | 否则"上游没投"与"没扫过"都是 `UNKNOWN`，`overdue` 永不触发（§4.3） |

决定 1 的取舍值得留一句：切换视图是为了回答"今天到的那一批覆盖了哪几个业务日"，**不是**
把主轴换成投递日——迟到数据在投递日轴上仍然是"投在 D 日"、在业务日轴上才是"属于 D-1"，
两个问题不能共用一根轴（§2.2 陷阱 2）。

2026-12-14 P2 落定，三个选择都是"另一种做法看起来更省事、但会留坑"：

| # | 项 | 决定 | 被否掉的写法及原因 |
|---|---|---|---|
| 9 | 视图默认值 | **服务端按角色给**（`PipelineView.defaultFor`），前端只在 URL 里显式写用户的选择 | 前端按角色算：视图还决定缺省窗口，两处算必然漂移，同一个分享链接在两个人手里看到不同日期范围 |
| 10 | 月历数据 | **纯重排 `days[]`**，`calendar.weeks` 不引入任何新查询 | 给月历单独做聚合查询：两套口径，第一次遇到"月历有数、矩阵没数"就要开始查谁对（§7.5 用"整月仍是 9 条查询"钉住） |
| 11 | 降低 92 天窗口成本 | **分区演进**（bronze `source_dt` / silver `dt`），老文件靠 `maintain` 逐步收敛 | 建日汇总表：与 retention/`V9b`/手工回填三处都要同步，且它是第二份事实；`dt`/`source_dt` 与 `days(event_time)` 1:1，分区数不涨 |
| 12 | 页面时间口径 | **时刻按北京时间渲染**（`DISPLAY_ZONE`），数据契约（分区 / 业务日 / 期限）仍 UTC；缺省窗口与 `kpi.today`/`arrivalDays` 的日界跟展示时区，`future` 跟 UTC（§4.6） | 全页 UTC：运维每次心算八小时，且跨时区的两个人看同一个链接会对不上截图。全页北京日、连 `future` 也按北京今天：北京 08:00 前把"还没开始"染成「未扫描」，每天凌晨伪造一次缺口告警 |
| 13 | 「完成时间」从哪来 | **另立 `ops.layer_writes`（append-only，按 `(logical_date, layer, run_id)` 记每次实际写入，`first_done` 标首次完成；老表 `layer_progress` 由 V13 迁入）**（§4.7）；没有首次完成事件的日子退回 `min/max(updated_at)` 并标推断 | 继续用 `max(updated_at)` 当完成时间：日常转换按窗口重写分区，整列同值、耗时随业务日越早越夸张（§7.2）。给 `updated_at` 加「只在首次写时更新」的语义：得改每次 MERGE 的赋值表达式，且回填/重算会把它写乱，等于把两种语义塞进一列 |
| 14 | 单层读失败的结果 | **不写缓存**，失败层照 unknown 返回；取消单独记 `QUERY_CANCELLED`，前端 10 秒后补查（§6.4） | 照旧缓存：TTL 分钟级，一次瞬时失败被钉住整整一个 TTL，表现为「批次整列横线、抽屉却正常、怎么刷都不恢复」。把失败当 0：那是伪造事实 |
| 15 | ODS 格的取数前提 | **入湖账与对账分开判**：入湖账读不到才整格 unknown；只有对账读不到时照给 `ingestRows`/`batches`，业务日口径置 null、状态降 `UNKNOWN`（§4.2） | 两条查询都成功才给数：一次对账失败就让「文件/批次」列整列变横线，而这两组数本来就来自两条查询 |
| 16 | 历史日的首次完成 | **不补**：启用记账前处理完的日子走 `EARLIEST_WRITE`（仅 DWD 有旧行可推断）或 `LAST_WRITE`（灰字标注） | 回填一轮：回填写下的只是「今天」，会让 12-01 那行显示「首次完成 12-14」，比留空更假；而且这些天的首条记录早被全表重算覆盖，Iceberg 快照也已过期，反推不出来 |
| 17 | 没有对账口径时的显示 | **`DayView.reconcile` 给 `null`**：查询失败或该日无事件归属时页面说「没有对账数据」，结论句同步分叉；缺层时两个恒等式显示 `—`（§4.4） | 给全 0 对象：`0` 残差读起来像「已经对平」；且抽屉说「没有对账数据」而结论说「对账无残差」，同一天两句话自相矛盾 |
| 18 | 抽屉时间列怎么写 | **每格三行「次数 · 首末 · 相对到达」，口径（`cells[].lastWriteBasis`）放 tooltip 与图例，不占第一行**（§7.2） | 只写裸时刻：四层混着到达 / 入湖 / 落库，横向读必然得出「DWD 早于到达」的倒挂结论，读者只能怀疑程序算错了；第一行写「首次完成 / 最早留存写入 / 最近写入」这类口径词：同列 LANDING/ODS 第一行都是次数，DWD/ADS 变成口径名就没法横向读了 |
| 19 | 时间列怎么表达「投了多次、处理多次」 | **每格三行：次数 · 首末 · 相对到达**（§7.2）。LANDING 按 `arrived_ms` 去重计数、ODS 按 `run_id` 计数；DWD 取 silver `count(DISTINCT updated_at)` 与账本事件数的较大值（留存写入次数，下限）；ADS 以账本事件数为准、gold 最近覆盖写不在同一秒匹配窗内再 +1（下限）。两种写法都不把不同来源的时刻按精确值取并集，避免同一次写入毫秒误差重复计数 | 只写一个时刻（无论取首次还是最近）：12-04 的 bronze 入了 4 批、最早与最晚差三天多，一列一个时刻会把它读成「只来过一次」。给 ADS 把所有写入精确数次：覆盖写只留最后一次痕迹，中间次数不可知，只能按可见时刻给下限 |
| 20 | 明细子表给到什么粒度 | **到达批次按 `arrived_ms` 聚成「一批一行」（时刻是文件 mtime，扫描次数只占一列）、入湖记录给全部 run；写入记录优先列 `ops.layer_writes` 里每次真实写入（带 `run_id`：首次完成 / 重写），账本未覆盖的留存时刻再补最早留存写入 / 最近写入推断行（`runId=null`），并写明为什么**（§7.2） | 铺扫描行：同一批文件被扫 5 次就有 5 行，读者会把它数成 5 批到达；`run_id` 是扫描批次，摆在「到达」表里只会引导人去追一个和投递无关的作业。用 `ops.batch_runs` 的 transform 运行凑「处理次数」同样错：`command` 不带窗口，一次运行覆盖多天。给 DWD/ADS 造 N 条假事件比只有两条更误导 |
| 21 | 单目录读取失败给什么状态 | **LANDING `UNKNOWN`（读取失败）**：`files/bytes/ready/arrivedMs` 给 null，保留 `reason` 与扫描时刻；`overdue` 不参与（§4.3 / §4.5） | 归到 `NO_DATA`：把「读不到」说成「上游没投」，`overdue` 会误报红点，运维去催一批可能已经到货的目录；把 `file_count=0` / `bytes=0` 当真：把占位值伪装成事实 |
| 22 | DWD/ADS 部分可用时丢不丢字段 | **保留本层已读到的事实**：silver/gold/账本/对账的可用性分开判；只有本层事实查询本身失败的字段才为 null，状态在依赖口径缺口时降 `UNKNOWN`（§4.2） | 任一依赖查询失败就整格 unknown：一次对账失败让 silver/gold 已读到的行数、写入时刻、次数一起消失；把未知量化成 0 也不行 |

决定 11 的边界要记清：演进**只影响此后写入的文件**，历史文件的旧 spec 不会被读侧惩罚（Iceberg 按
manifest 的 spec 解析），但也不会因为 `ADD PARTITION FIELD` 就变快——真正收敛要等 `rewrite_data_files`。
所以 P2 之后也不能删 `days(event_time)`：删了等于让按 `event_time` 的窗口查询失去裁剪能力，
而 silver 的质量检查正是按它读的。

### 13.1 仍需确认（不阻塞 P0）

- **到期期限 `D+1 06:00 UTC` 是否成立**（`platform.pipeline.arrival-deadline-hour`，默认 `6`）。
  这个数一旦上页面就会变成考核依据，运维会按它被追责，所以由业务确认，不由实现默认。
  不阻塞开发的原因：它是**配置项**，先按 6 上线、页面按配置渲染；改成 8 或 10 只动
  `conf/platform.properties`，不动代码、不动接口形状。若业务没有明确期限，宁可先把
  `overdue` 的红点关掉（配 `arrival-deadline-hour=-1` 表示不限），也不要拿一个猜的时限去告警。
- **迟到宽限期 `reconcile-grace-days`（默认 2：D+2 当天仍灰、D+3 起转黄）**：这是技术默认值（次日到、次日跑本来就有一天
  错位，多给一天容错）。如果业务对"迟到多久算异常"有明确口径，以业务为准，改配置即可。
  它只影响 `lateMissing` 由灰转黄的时机，不影响任何格子状态。

§10 的 P0 清单不依赖 13.1，可直接开工。
