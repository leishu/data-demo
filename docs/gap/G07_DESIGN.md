# G07_DESIGN — 数据质量体系化的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §3.2「G07」的配套实施稿，回答「怎么实现、怎么验收」；
> 验收口径仍以 gap 表为准。源表与契约登记在 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md)。
> 状态：**已落地**（2026-12，PR A / B1 / B2 / C / D / E 全部实现，F 挂起等真实上游）；rev 3 按两轮代码复核意见修订。

## 1. 结论

现有质量体系已经把「怎么判失败」这件事做对了：`QualityChecks` 登记表、SQL 全外置、
`observed` 一律「越大越差」、`observed > threshold` 即失败、ERROR 阻断作业、WARN 只记录、
证据与 `run_id` / `snapshot_id` 落在 `ops.dq_results`。缺的不是框架，是三件事：

- **看得见的面太窄**：扩展前的检查全在表内部（重复、空值、范围、口径自洽、相邻天行数），
  没有一项跨层对账。上游悄悄少投一半时，`silver_unique` / `silver_not_null` 全绿，
  `gold_row_count` 只是 WARN 且只看 gold 相邻天比值——它分不清「业务量正常波动」和「上游少投」。
- **没有趋势**：`ops.dq_results` 已经按天在积累（`logical_date` 列已落库），但读侧只给
  「最近 100 条」的平表，既看不到某检查项 30 天的 observed 曲线，也会被窗口回填的多天结果挤爆。
- **告警没有责任人**：`lake.governance.dq.failed{check,severity}` 已经进 Prometheus，
  规则也在 `../../infra/prometheus/rules/lake-slo.yml`，但没人知道该找谁——检查项与 owner 没有绑定。

G07 的落点因此不是「上一个大而全的数据质量平台」，而是在既有骨架上补三刀：

- **G07.2** 用**跨层对账 + 域完整性 + 分布异常**把静默错数据变成 ERROR 证据（先做）；
- **G07.3** 把 `ops.dq_results` 的时间序列读出来，给页面和接口一条 30 天曲线；
- **G07.1** 把阈值和允许取值从「藏在 SQL 里」提到契约面，让上游变更能双方确认；
- **G07.4** 复用已有 Prometheus 指标与依赖门，把告警带上 owner、把阻断接进既有 DAG 门。

### 1.1 职责边界（实现时不要越界）

| 层 | 负责 | 不负责 |
|---|---|---|
| 上游 / 落地区 | 按契约投递、提前通知 schema 与值域变更 | 湖内去重、口径定义 |
| spark-batch（`QualityJob`） | 跑检查、判 observed/threshold、落 `ops.dq_results`、ERROR 阻断本作业 | 通知谁、跨作业编排、修数据 |
| `QualityChecks` / `QualitySql`（platform-common） | 检查项、阈值、口径范围与表名的单一事实源；模板渲染与范围谓词 | 读库、写库、发告警 |
| lake-service | 读结果出接口/趋势、把结果打成 Prometheus gauge（含 owner 标签） | 自己算质量分、自己决定告警阈值 |
| Prometheus / Alertmanager | 阈值比较与告警路由（规则外置在 `../../infra/prometheus/rules`） | 判断某次运行是不是 PASS |
| 调度器 / 依赖门 | 按 `lake.batch.dependencies.*` 决定下游跑不跑 | 重算质量结论 |

服务层只做换算与打点，不复制「多少算过」的判断——`observed > threshold` 的判定只在作业侧
与页面的 `passed` 字段各算一次，且都是同一行数据。

## 2. 现状与缺口（代码锚点）

| 子任务 | 现状（代码锚点） | 缺什么 |
|---|---|---|
| G07.1 数据契约 | `IngestSchemaGuard` 做 schema 形状的写前拒绝（G01.3 已落地）；`../INGEST_CONTRACT.md` 有源表登记 | 语义契约：允许取值域、质量阈值、责任人；阈值目前硬编码在各 `sql/quality/*.sql` 的字面量里，无登记、无守卫、变更无评审口径 |
| G07.2 检查项扩展 | `QualityChecks.ALL` 扩展前 7 项；`QualitySql` 当时按检查名 switch、未登记名抛异常（G07 重构前）；`QualityJob` 逐日/回填两模式 | 零跨层对账、零域完整性、零分布异常；`QualityCheck` 没有「单日/全表」字段，靠 `QualityJob.java:127` / `:150` 的 `equals(GOLD_ROW_COUNT)` 硬判；回填跳过证据行阈值写死 `2.0`（`QualityJob.java:151`） |
| G07.3 质量趋势 | `ops.dq_results` 已有 `logical_date`；`DqResultService.recent(limit)` 的 SELECT 不选 `logical_date` 且 `LIMIT 100`（`:28-33`）；`GovernanceMetrics` 用 `putIfAbsent(check)` 只认最新一条（`:131-137`） | 无按检查项的日期序列接口；无「按 scope 选区」的读法，回填跳过行会冒充 PASS |
| G07.4 告警路由 + 阻断 | `lake.governance.dq.failed{check,severity}` + `lake-slo.yml:74-92` 两条质量规则；ERROR 已让作业 FAILED；Airflow DAG 已是 `readiness >> ingest >> transform >> quality >> publish`（`publish` 映射 `show`，`BatchDependencyGuard.java:42-45`） | 指标没有 `owner` 标签；`QualityCheck` 只有层名（bronze/silver/gold），无法精确查 `GovernanceCatalog.get(table)`；`lake.batch.dependencies.*` 在 `conf/*.properties`（不入库），未配置时 `BatchDependencyGuard.java:84` 跳过校验 |

> 依赖校正：G07.1 依赖 G01.3（已落地，代码侧无阻塞）；G07.4 对 G02.1 的依赖**已由现有 Airflow DAG
> 与依赖门满足**，只需补配置与 owner 标签，不再等 G02.1。G07.2 的**跨源**对账要等真实上游
> （G01.2 有真数据）才有意义，但**同源跨层**对账（bronze↔silver、silver↔gold）不依赖真源。

## 3. 逐项设计

### 3.1 G07.2 检查项扩展（先做）

**目标**：上游少投一半、金额对不上、字段跑出契约值域——这三种静默错数据能在
`ops.dq_results` 里留下 ERROR 证据并阻断 `quality` 作业。

#### 3.1.1 注册表字段（先扩契约，再加检查项）

`QualityCheck` 从「层名 + 资源路径」扩成能描述判定口径的完整记录：

```java
public enum QualityScope { DAY, FULL_TABLE }   // FULL_TABLE 在逐日模式只跑一次，logical_date 写 NULL

public record QualityCheck(
        String name,            // 检查名（唯一）
        String label,           // 中文展示名
        QualitySeverity severity,
        QualityScope scope,
        String source,          // bronze/silver/gold：定位快照用（取更下游一侧）
        String resource,        // sql/quality/ 下模板
        String table,           // 湖表全名（silver_orders / gold_daily_revenue …）：查 owner 用，不能用层名猜
        double threshold,       // 阈值单一事实源（模板里用 ${threshold}，不再写死字面量）
        int lookbackDays) {}    // 1 = 单日；2 = 两日窗口（当日 + 前一日）
```

- `QualityJob` 里两处 `QualityChecks.GOLD_ROW_COUNT.equals(check)` 改成读 `check.scope()`；
- `table` 是**精确表名**而不是层名，`GovernanceCatalog.get(table)` 才能命中，且
  PRODUCTION_GAP G05.4 之后把目录降级成只留 gold 时，只需换 owner 解析实现（§3.4.1）；
- `lookbackDays` 让「两日窗口」进注册表（§3.1.1），范围谓词统一推导，不靠按检查名的特例。

#### 3.1.2 新增检查项与判定口径

沿用既有约定：SQL 外置 `../../platform-common/src/main/resources/sql/quality`、只返回
`observed / threshold / detail` 三列、`observed` 越大越差、`observed > threshold` 即失败。

| 文件 | name | severity | scope | source | observed（越大越差） | threshold | detail |
|---|---|---|---|---|---|---|---|
| `08_silver_bronze_reconcile.sql` | `silver_bronze_reconcile` | ERROR | DAY | silver | `least(max(b_bronze / max(s,1), s / max(b_bronze,1)), threshold * 100)`，`b_bronze` = bronze 当日 `event_time` 内 `count(DISTINCT order_id)`、`s` = silver 当日订单数（同样按 `event_time`）；两侧都为 0 时 observed=0 | 1.2 | 两侧计数 + 双向缺失量（bronze 有 silver 无 / silver 有 bronze 无，各 ≤5 个 order_id）+ `empty_side=silver`（有的话） |
| `09_silver_gold_reconcile.sql` | `silver_gold_reconcile` | ERROR | DAY | gold | `abs(Σ silver.amount − Σ gold.gmv) / Σ gold.gmv`（两侧都有数据时不封顶；仅 `gold = 0` 时用 `threshold * 100` 哨兵；两侧都为 0 → 0） | 0.001 | `dt` + 两侧金额 |
| `10_silver_status_domain.sql` | `silver_status_domain` | ERROR | DAY | silver | `status` 不在 `{PAID, REFUNDED, CANCELLED}` 的行数 | 0 | 前 5 个非法取值示例 |
| `11_silver_lookup_domain.sql` | `silver_lookup_domain` | WARN | DAY | silver | `category` / `currency` 不在白名单的行数（白名单为契约常量） | 0 | 前 5 个非法取值示例 |
| `12_gold_share_anomaly.sql` | `gold_share_anomaly` | WARN | DAY（`lookbackDays=2`） | gold | 当日单商户 gmv 占比相对前一日的最大倍数；前一日无可比商户或当日无数据时 observed=0（不报） | 3.0 | 商户与两日占比 |

几条刻意的选择：

- **对账用去重键，不用原始行数**：`bronze` 是纯追加，合法重投会把同日行数整倍叠加
  （`07_bronze_duplicate_rate.sql` 注释与 G01.7「同一夹具重投两次行数翻倍」的验收）；
  用 `count(*)` 作分子会让一次合法重投把该日 ratio 永久钉在 ≥2，之后每天 ERROR 直到保留期删分区。
  改用 `count(DISTINCT order_id)` 后，比值只反映「bronze 有的 silver 没有（transform 漏收敛）」
  与「silver 有的 bronze 没有（越权写入）」两种真实偏差。原始重复量仍由 `07` 观测。
- **口径定稿：保留对称比值，不做绝对缺失行数**：绝对值没法跨天/跨表设统一 threshold
  （固定行数阈值小表太宽、大表太严）；比值无量纲、适合趋势，缺失的绝对量已在 `detail`。
  **阈值先 1.2（demo），真源接入 30 天后按契约收紧（目标 1.02~1.05）**，改阈值走 §3.3.3 流程。
- **逐日模式的天取 `silver ∪ bronze`**：`QualityJob.daysWithSilverData` 目前只看 silver
  （`QualityJob.java:129`），某天 transform 完全没产出时该日不在循环里，「bronze 有、
  silver 整天为空」在**日常链路**里永远不会被 `08` 检查。逐日窗口改为对
  `bronze_orders ∪ silver_orders` 按 `event_time` 取 `distinct` 天；整天空的 silver
  由 `08` 的空侧哨兵报 ERROR（`assertDayHasData` 只在回填/显式日期模式跑，不受影响）。
- **`09` 两侧谓词必须与 gold 口径逐字对齐**：gold 的日常装载是
  `WHERE status <> 'CANCELLED' GROUP BY dt, merchant_id, category`（`TransformSql.java:88` / `:101`），
  而 `silver.dt = CAST(event_time AS DATE)`（`bronze_to_silver.sql:26`）。所以模板写死：
  silver 侧 `dt = D AND status <> 'CANCELLED'`，gold 侧 `dt = D`——**不要**用
  `range.eventTimeFilter("event_time")` 混用，否则 CANCELLED 与舍入会变成恒定非零差额，天天 ERROR。
  占位符不按检查项命名：`QualitySql` 统一按 `scope` / `source` / `lookbackDays` 推导裸范围谓词，
  再由模板自己选用形状（`${range_prefix}` = `""` 或 `"范围 AND "`；`${quality_where}` / `${range_where}` =
  `" WHERE 范围"`；`${range_and}` = `" AND 范围"`；`${touched_filter}` 唯一性半连接；
  `${range_label}` = `'2026-12-01'` / `'2026-11-30~2026-12-01'` / `'all'`；白名单 `${status_domain}` /
  `${category_domain}` / `${currency_domain}`）。**业务谓词写在模板里**（`WHERE ${range_prefix}(…谓词…)`），
  `QualitySql` 不再按检查名 switch；detail 的证据谓词也用 `${threshold}`（与判定阈值同源，
  改阈值不会出现「判定用新值、证据用旧值」）。`09` 的 silver 侧写 `WHERE status <> 'CANCELLED'${range_and}`，
  日常渲染就是 `WHERE status <> 'CANCELLED'`，回填时自动变成 `WHERE status <> 'CANCELLED' AND dt = DATE 'D'`。
- **两条域完整性检查拆开**：`status` 是三态封闭枚举，新值一定是 bug（或上游契约破坏）→ ERROR；
  `category` / `currency` 会随业务合法增长，直接 ERROR 会把「新增一个品类」变成停整条链路 → 先 WARN
  观察 30 天。真源接入后换成 `LEFT JOIN dim_*` 守引用完整性，`name` / 阈值不动（只改模板与契约表）。
- **`12` 的观察期**：保持 WARN 观察 **30 个业务日**，阈值 3.0 为起点；升 ERROR 的门槛写死为
  「连续 30 天 0 误报 + 业务方确认」，不自动升级。误报多时先考虑换口径（对比基线中位数），
  不是先调数字。
- **`10/11` 白名单来源定稿**：先写成 platform-common 里的契约常量 `QualityDomainCatalog`
  （与 `QualityCheck` 同包），进 `../INGEST_CONTRACT.md` 质量契约表；字典文件要新格式 + 校验 +
  fail-closed 语义，属独立工程，留给 PR F（真源接入）再换 join，本设计不做。
- **`12` 定 WARN 且 `lookbackDays=2`**：分布本来就会变（大促、结构性变化），先观察；
  前一日商户不存在或占比为 0 时用 `nullif(...)` 防除零，缺前日的商户不计入 `max`。
- **`09` 用 0.1% 容差**：gold 是 `DECIMAL(12,2)` 聚合，舍入误差不该报 ERROR；
  `05_gold_net_revenue.sql` 管 gold 内部自洽（`gmv - refund = net`），这条管**跨层**。

#### 3.1.3 「越大越差」怎么套到对账上（关键约束）

`QualityJob.countFailures` 与页面的 `DqResultView.passed` 都写死 `observed > threshold`——
这是**单边**比较，不是 `abs()`。对账类必须单边化：

```
observed = |实际 − 期望| / max(期望, 0.01)        // 双边偏差 → 单边倍数
observed = max(期望 / 实际, 实际 / 期望)           // 两侧都可能缺时
```

**空侧哨兵要同量纲且封顶**：`silver = 0` 且 `bronze > 0` 时不要写 `999`（和 threshold 1.2 差三个数量级，
在趋势里会是一个洗掉整条纵轴的尖峰）。`08` 用 `least(max(...), threshold * 100)` 封顶（`08` 就是 120），
`09` 在 `gold.gmv = 0` 时同样把 observed 封顶到 `threshold * 100`；并在 `detail` 里写
`empty_side=silver` / `empty_side=gold`。两侧都为 0 时 observed=0。

改造比较语义（双边/带宽）要同步改 `QualityJob`、`DqResultView`、`GovernanceMetrics`、前端
`failed` 计算与配色，收益只是省一个 `max()`，**明确不做**。

#### 3.1.4 范围谓词、两日窗口与两处登记

`QualitySql` 现在**不认识任何具体检查项**（业务谓词写在模板里，范围谓词按注册表字段统一推导），
所以每加一项只需改两处 + 写模板（`QualityContractGuardTest` 守卫三处一一对应）：

1. `QualityChecks` 注册常量 + 加入 `QualityChecks.ALL`（顺带填 `scope` / `source` / `table` /
   `threshold` / `lookbackDays`）；
2. `SqlResources` 资源常量 + 加入注册表列表；
3. 在 `sql/quality/` 写模板，自己拼业务谓词并选用通用占位符（`${range_prefix}` / `${range_where}` /
   `${range_and}` / `${touched_filter}` / `${range_label}` / `${threshold}` / 白名单占位符）。

范围谓词按注册表的 `scope` / `source` / `lookbackDays` 统一推导，**不再有按检查名的 switch**，
新增带谓词的检查项也不用改 Java：

| 项 | 谓词 |
|---|---|
| silver/bronze 的 DAY 项 | `range.eventTimeFilter("event_time")` |
| gold 的 DAY 项（`lookbackDays=1`） | `dt = D` |
| gold 的 DAY 项（`lookbackDays=2`） | `dt BETWEEN D-1 AND D`，模板里按 `max(dt)` 区分当日、其余为前日 |
| silver 的 DAY 项（`lookbackDays=2`，若将来有） | `event_time` 两日半开区间 |

`range = null` 渲染（全表口径 / 单测默认）时 08–12 都不给范围谓词；日常逐日模式下它们带
`range = D`，只有 `FULL_TABLE` 项（`gold_row_count`）走 `range = null`。新增的 5 项全为 `DAY`。

#### 3.1.5 快照、证据与成本

- `source` 语义收紧为「定位快照的那张表」，跨层检查取**更下游一侧**（bronze↔silver 取 silver，
  silver↔gold 取 gold）——`QualityJob.snapshotId` 的 `switch` 不用加分支。
- `detail` 只放可人工复核的短证据（前 5 个异常键/取值），单行字符串；不塞整段 diff。
- **成本（按实际算）**：登记后共 12 项 → 11 项 DAY × 7 天 + 1 项 FULL_TABLE = **78 条/次**
  （改造前是 6 × 7 + 1 = 43）。本设计不做窗口批量优化，先承受线性成本，但要有预算闸门：
  - 作业日志打印总耗时，并出一个 gauge/指标（或从 `ops.batch_runs` 耗时取）可持续观察；
  - **预算：日常 `quality` 作业 P50 ≤ 5 分钟、P95 ≤ 10 分钟**（以生产数据量为准，写进 §8 复核）；
  - **触发条件：连续两周超预算**才启动「按窗口分组的批式检查」（每条检查一条 SQL 扫窗口
    + `GROUP BY day`），它是内部实现替换，不改 `ops.dq_results` 契约。

#### 3.1.6 故障注入与验收

- 现有 `--inject-faults`（重复单 + 负金额）保留，但其注入行是 `dt = 昨天, event_time = now`
  （`QualityJob.java:287-292`）——注入日与 `event_time` 日不同天，自己注释也提醒过。
- 新增 `--inject-missing-rows <n>`（默认 0）：删掉 silver 最近一日**按 `event_time` 选天**
  （不是按 `dt`）范围内的 n 行，例如
  `DELETE FROM silver WHERE order_id IN (SELECT order_id FROM silver WHERE event_time 落在昨日半开区间 ORDER BY order_id LIMIT n)`。
  按 `dt` 删会删到不在检查窗口里的那一天，验收时「注入了但没变红」。
- `--inject-faults` 同时把注入行的 `dt` 与 `event_time` 对齐（都为昨日）——否则 `09`
  的两侧口径不一致会平白产生差额。

验收：带 `--inject-faults --inject-missing-rows 600` 跑 quality（夹具 2000 单/天，阈值 1.2 意味着
缺失超过 20% 才变红）→ `silver_bronze_reconcile` observed > 1.2 且 ERROR → 作业 FAILED，
`ops.dq_results` 留 detail；不带注入跑 → 全绿。

### 3.2 G07.3 质量趋势

**目标**：能回答「某检查项过去 30 天的 observed 曲线」，并说清某天为什么变差。

#### 3.2.1 读侧现在有两个坑（先修）

1. `DqResultService.SELECT` 没选 `logical_date`，且 `ORDER BY checked_ms DESC LIMIT 100`。
   逐日模式一次就写 78 行，回填日再加 12 行；两次运行就能顶掉整个 100 行窗口。
2. `GovernanceMetrics.collectQuality` 的 `latest.putIfAbsent(check, row)` 靠这 100 行兜着取
   「每 check 最新一条」——一旦窗口被顶掉，某个 check 的 gauge 会停在旧值或凭空消失。

#### 3.2.2 按 `scope` 选区（读侧统一规则）

不靠 `logical_date IS NULL` 猜口径，按注册表的 `scope` 决定取哪类行：

| 读者 | DAY 项 | FULL_TABLE 项 |
|---|---|---|
| 趋势接口 | 只认 `logical_date IS NOT NULL` 的行 | **不支持**（无日期轴）：接口明确 400/404 说明，不返回空曲线 |
| `GovernanceMetrics` | 只认 `logical_date IS NOT NULL` 的最新一行 | 只认 `logical_date IS NULL` 的最新一行 |
| 治理页列表 | 不过滤（保持现状） | 不过滤 |

这条同时解决了回填跳过行污染：G02 决定回填模式给 `gold_row_count` 写一条
`observed=0 / logical_date=D` 的跳过证据（`QualityJob.java:151`，`DqQualityJobTest.java:160` 守着），
它 **`logical_date` 非空但属于 FULL_TABLE**，于是被上面两条规则自动排除在趋势与 gauge 之外，
既不违背 G02 的决定，也不会把回填日画成「0 通过」。

`GovernanceMetrics` 的取数改写成一条窗口查询，不再靠 `MAX_DQ_RESULTS=100` 兜。
注意**分区键必须带「`logical_date` 是否为空」**：`gold_row_count` 是 `FULL_TABLE`，但回填时
跳过证据行的 `logical_date=D` 非空，若只按 `check` 分区取最新一行，拿到的可能正是这条跳过行，
Java 侧按 `scope` 一筛就把它丢掉，gauge 永远拿不到新值：

```sql
SELECT run_id, snapshot_id, "check", severity, observed, threshold, detail, checked_ms, logical_date
FROM (
  SELECT *, row_number() OVER (
    PARTITION BY "check", (logical_date IS NULL)
    ORDER BY checked_ms DESC, run_id DESC
  ) AS rn
  FROM <catalog>.ops.dq_results
) WHERE rn = 1
```

每个 check 最多返回两行（空日期 / 非空日期各一），Java 侧按
`QualityChecks.get(check).scope()` 选对应的那条：`DAY` 只要 `logical_date IS NOT NULL`，
`FULL_TABLE` 只要 `logical_date IS NULL`；注册表里查不到的名字跳过（不抛异常），
避免把注册表语义抄进 SQL。`run_id DESC` 是 `checked_ms` 同毫秒时的稳定次级键。

#### 3.2.3 趋势接口

```
GET /api/governance/dq/trend?check=silver_bronze_reconcile&days=30
→ 200 {
    "check": "silver_bronze_reconcile",
    "threshold": 1.2,
    "points": [ { "logicalDate": "2026-12-01", "observed": 1.03, "passed": true, "runId": "…" }, … ]
  }
```

- `days` 默认 30、上限 90；`check` 必填且必须能在 `QualityChecks.get(name)` 命中，
  `scope != DAY` 的名字返回 404（不让任意字符串进 SQL，也不给无日期轴的口径编日期）；
- 每个 `logical_date` 取**最新一次运行**的那一行（窗口回填会重写同一天，旧行不进曲线），
  排序用 `checked_ms DESC, run_id DESC`，同毫秒并列时结果稳定；
- 窗口内没有点返回空数组，不合成 0，此时响应里的 `threshold` 为 `null`（不回头读注册表常量，
  保持 C 只依赖 A）；
- **`threshold` 取窗口内最新一行的 `threshold` 列，不读 `QualityChecks` 常量** —— 这样 PR C
  只依赖 PR A 就能合入；PR B1 把阈值上移后，`QualityContractGuardTest` 保证两处同值。

- 每个点带 `runId`，页面拿它跳回作业详情看证据（低成本、直接回答「为什么这天变差」）；
- **不做 `severity` 过滤**：severity 是注册表按 check 固定的，不是查询维度；
- **不做「对比两次运行」视图**，等有真实使用方再做；
- 命名与分层按现有约定：`DqTrendView`（model）/ `DqResultService.trend(...)`（service）；
  GET 只有 2 个业务参数，不改动词。

#### 3.2.4 页面与指标

- `GovernanceView.vue` 在质量表加一列「趋势」：只有 `scope === 'DAY'` 的检查项才有按钮（全表口径项显示 `—`
  且不请求，避开 404）；点开弹窗看 30 天折线（阈值横线）+ 每个点的日期/observed/`runId` 链接（点圆点或文字
  都跳 `#/jobs?run=…` 看该日证据），读失败时弹窗内可重试。默认视图只列失败项，因此正常状态下入口只出现在
  失败行；不做独立 BI 页面——平台自身的质量可观测性归平台，业务看板不做（PRODUCTION_GAP §5）。
- `<check>` gauge 保持「每 check 最新一次检查结果」语义，并在注释与
  [OBSERVABILITY.md](../OBSERVABILITY.md) 里写死，避免以后有人拿 gauge 当趋势。

### 3.3 G07.1 数据契约

**目标**：上游字段/值域/阈值变更需要双方确认，破坏性变更被拒；阈值只有一处事实源。

#### 3.3.1 与 G01.3 的分工

| 面 | 载体 | 拒绝时机 |
|---|---|---|
| 形状（列名、类型、新增列） | `IngestSchemaGuard` + `../INGEST_CONTRACT.md` §schema | 写 bronze 之前（已落地） |
| 语义（允许取值、对账口径、阈值、责任人） | 质量契约表 + `QualityChecks` 阈值 | 入湖后质量作业（ERROR 阻断） |

两条不合并：形状检查必须在写数据前（G01.3 已如此），语义检查需要数据才能算。

#### 3.3.2 阈值单一事实源

现状阈值是 `sql/quality/*.sql` 里的字面量（`01`–`07` 全是 `x AS threshold`），
且 `QualityJob.java:151` 的回填跳过证据行还写死了一个 `2.0`。上移到 `QualityChecks`：

- 模板统一写 `${threshold} AS threshold`，由 `QualitySql` 注入；落库列不变、页面不变、告警不变
  （Prometheus 仍比 `observed > threshold`，阈值不重复维护）；
- `QualityJob` 的跳过证据行改成 `RowFactory.create(0.0, check.threshold(), "回填模式跳过：…")`，
  不再出现第二个 `2.0`；
- **`platform-common/src/test/resources/golden/quality/*.sql` 会全量变化**（7 份全文快照，
  `QualitySqlTest.java:25-27` 用 `GOLDEN_UPDATE=1` 重生成）。这一步要单独一个 PR、
  单独说明「这是占位符替换的机械 diff」，别和新检查项的语义 diff 混在一起审。

守卫（`platform-common`，`QualityContractGuardTest`）：

- 渲染 `range = null` 与 `range != null` 两种结果，`threshold` 列的值必须等于注册常量；
- 模板里出现 `${threshold}` 之外的字面量 `AS threshold` 直接判失败（防止绕过注册表）；
- `sql/quality/` 文件数、`SqlResources.all()` 注册表、`QualityChecks.ALL` 三处一一对应。

#### 3.3.3 变更确认流程

`../INGEST_CONTRACT.md` 增加「质量契约」表：

| 检查项 | 表 | 口径一句话 | 阈值 | 责任人 | 上游确认 | 确认日期 |
|---|---|---|---|---|---|---|

- 阈值/值域变更必须**同一 PR** 改 `QualityChecks` 常量与契约表的「上游确认」列；
- 破坏性变更（阈值收紧、值域收窄、新增 ERROR 项）在 PR 描述里写明影响的作业与回滚方式；
- 上游字段变更仍走 G01.3 的 fail-closed。

### 3.4 G07.4 告警路由与阻断

**目标**：注脏数据后，对应责任人收到告警、下游 DAG 不运行。

#### 3.4.1 责任人解析（不要用层名猜表）

`QualityCheck.source` 只是 `bronze/silver/gold` 层名，而 `GovernanceCatalog.get(table)` 要精确表名
（`bronze_orders` / `silver_orders` / `gold_daily_revenue`）；一层多张表之后按层名猜必崩，
G05.4 还要把目录降级成只留 gold。因此：

- owner 从 `QualityCheck.table` 精确查 `GovernanceCatalog.get(table).getOwner()`；
- 解析逻辑收在新增的 `QualityOwnerService`（`server/governance/service/`）里，查不到返回 `-`
  （不抛异常——指标采集不能因为目录缺项挂掉）；G05 目录落地后只换这一个类的数据源；
- `GovernanceMetrics` 的 gauge 标签加 `owner`：

```java
Tags tags = Tags.of("check", safe(row.check()), "severity", safe(row.severity()),
        "owner", safe(ownerService.ownerOf(row.check())));
```

#### 3.4.2 告警规则外置

`../../infra/prometheus/rules/lake-slo.yml` 的两条质量规则把 `owner` 透传：

```yaml
- alert: LakeQualityCheckFailed
  expr: lake_governance_dq_failed{severity="ERROR"} == 1
  labels:
    severity: critical
    slo: quality
  annotations:
    summary: "质量检查 ERROR 失败（{{ $labels.check }}，责任人 {{ $labels.owner }}）"
```

路由（`owner` → 邮件 receiver）写在 Alertmanager 侧配置，**不在本仓库实现发信**：
服务不引入 SMTP/webhook 客户端，也不新建通知表。本地演示用 Alertmanager 的 UI 看到
`owner` 标签即可验收。

- **label 用 `GovernanceCatalog` 的 owner 原值**（当前是中文「数据平台组 / 经营分析组」，
  Prometheus label 支持 UTF-8），不另造 slug 字段——多一份映射就多一处漂移；
- 路由示例放 `../../infra/alertmanager/alertmanager.yml.example`：按 `slo="quality"` + `owner`
  匹配 receiver，**第一通道用邮件**（email receiver）；**`owner="-"` 必须有默认兜底
  receiver**，否则缺目录 owner 的告警会静默丢；具体收件人地址是部署配置（不入库）。

#### 3.4.3 阻断链路（不新建机制，只补配置）

- **本作业阻断**：ERROR → `BlockingJobException` → `BatchApp` 落 FAILED 终态（现状）；
- **下游阻断**：Airflow DAG 已是 `readiness >> ingest >> transform >> quality >> publish`
  （`scheduler/airflow/dag_lakehouse_daily.py:197`，`publish` 映射 `show`），所以调度侧已经阻断。
  服务侧提交的韧性校验靠依赖门 `lake.batch.dependencies`（在 `application.yml`，未配置时
  `BatchDependencyGuard.java:84` **直接跳过校验**）。注意**键必须是湖仓作业名 `show` 而不是
  `publish`**：`publish` 是 Airflow 的 task_id，依赖门只认 `LakeJobs.CHOICES`，写 `publish` 会被白名单拒。
  它与 `application.yml` 里「不配 show/all」的既有约定冲突，所以本次以注释态写进
  `application.yml`（`# show: quality`）并补 `BatchDependencyGuardTest` 验证写法合法；
  demo 靠 Airflow DAG 阻断，要收紧服务侧时取消注释即可；
- 就绪闸门（G01.7 / G02.2）管「数据到没到」，不由质量项越界承担。

#### 3.4.4 验收

注入脏数据 → `quality` FAILED →
`lake_governance_dq_failed{severity="ERROR",check="…",owner="数据平台组"}` == 1
→ Alertmanager（按 `../../infra/alertmanager/alertmanager.yml.example` 的 owner 路由）收到告警
→ 当天 `publish` 不运行（Airflow DAG 已阻断；取消 `# show: quality` 注释后依赖门也拦）→
移除注入重跑恢复，gauge 归 0。

> `owner` 标签直接取 `GovernanceCatalog` 的 owner 值（当前是中文「数据平台组 / 经营分析组」，
> Prometheus label 支持 UTF-8，不映射英文 slug）；路由渠道见 §8.1。

## 4. 变更清单汇总

### 4.1 SQL 模板（`../../platform-common/src/main/resources/sql/quality`）

| 文件 | 内容 | 状态 |
|---|---|---|
| `08_silver_bronze_reconcile.sql` | bronze（去重订单数）↔silver 双向比值对账 | 新增 |
| `09_silver_gold_reconcile.sql` | silver（`dt` + 非 CANCELLED）↔gold 金额对账 | 新增 |
| `10_silver_status_domain.sql` | `status` 三态白名单（ERROR） | 新增 |
| `11_silver_lookup_domain.sql` | `category` / `currency` 白名单（WARN） | 新增 |
| `12_gold_share_anomaly.sql` | 单商户占比相邻天突变（WARN，两日窗口） | 新增 |
| `01`–`07` | 阈值由字面量改为 `${threshold}` | 改（B1 单独 PR） |

同步：`SqlResources` 登记 5 个新常量并加入注册表（`all()`）；`SqlResourcesTest` /
`QualityContractGuardTest` 守卫。**不在 Java 里写 SQL 文本。**

### 4.2 测试资源（关键：golden 会红）

| 文件 | 内容 | 状态 |
|---|---|---|
| `platform-common/src/test/resources/golden/quality/*.sql`（7 份） | 日常渲染全文快照；B1 改占位符后必须 `GOLDEN_UPDATE=1` 重生成 | 改（B1） |
| `QualitySqlTest` | 新增 5 项的 `range=null` / `range!=null` 渲染断言 | 改 |
| `QualityContractGuardTest` | 新增：阈值渲染等于注册常量、禁止字面量阈值兜底 | 新增 |
| `DqQualityJobTest` | 回填跳过证据行阈值改读 `check.threshold()`；注入对齐 `dt`/`event_time`；改为逐日窗口取 `silver ∪ bronze` 后，硬编码 `7` 行的断言（`:84` / `:153` / `:176`）改为 12 | 改 |

### 4.3 Java

| 类型 | 位置 | 角色 |
|---|---|---|
| `QualityScope` | `platform-common/.../quality/` | 新增枚举 `DAY` / `FULL_TABLE` |
| `QualityChecks` | `platform-common/.../quality/` | 值对象增 `scope` / `table` / `threshold` / `lookbackDays`；注册 5 项 |
| `QualityDomainCatalog` | `platform-common/.../quality/` | 新增：`status` / `category` / `currency` 白名单契约常量（名字待评审，避免 `Helper/Util`） |
| `QualitySql` | `platform-common/.../quality/` | **不认识任何具体检查项**：业务谓词在模板里；范围谓词统一按 `scope`/`source`/`lookbackDays` 推导；注入 `${threshold}`、`${range_prefix}`、`${quality_where}`/`${range_where}`、`${range_and}`、`${touched_filter}`、`${range_label}`、`${status_domain}`/`${category_domain}`/`${currency_domain}` |
| `QualityJob` | `spark-batch/.../job/` | `check.scope()` 替代名字比较；跳过行用 `check.threshold()`；`--inject-missing-rows`；注入行 `dt` 对齐 `event_time`；逐日窗口取 `silver ∪ bronze`；打总耗时 |
| `DqResultService` | `server/governance/service/` | SELECT 补 `logical_date`；新增 `trend(...)`；`page(limit, offset, failedOnly)` 历史明细分页；`latest()` 每项检查最新观测（按 scope 校选区，治理页「最新状态」与徒标） |
| `DqResultService` / 新窗口查询 | 同上 | `latestPerCheck()`：`row_number() OVER (PARTITION BY check, (logical_date IS NULL))`，替代 100 行窗口 |
| `DqResultView` | `server/governance/model/` | 增 `logicalDate` 与 `scope`（由注册表现算）；页面按 `scope === 'DAY'` 才给趋势入口 |
| `DqTrendView` | `server/governance/model/` | 趋势响应（check / threshold / points） |
| `GovernanceController` | `server/controller/` | 新增 `GET /api/governance/dq/trend` |
| `QualityOwnerService` | `server/governance/service/` | 检查项 → owner（经 `QualityCheck.table` → `GovernanceCatalog`） |
| `GovernanceMetrics` | `server/observability/service/` | gauge 增 `owner` 标签；按 `scope` 选区；改用 `latestPerCheck()` |
| `application.yml` | `../../lake-service/src/main/resources` | 注释态补 `# show: quality`（`publish` task 映射到作业 `show`；键不能写 `publish`） |

命名遵守 [NAMING.md](../NAMING.md)：不新增 `Manager/Helper/Util/Impl`；读侧模型用 `*View`，
表名/检查项不缩写。

### 4.4 配置

| 配置 | 默认 | 说明 |
|---|---|---|
| `--inject-missing-rows <n>` | 0 | CLI 注入开关，仅演示/验证；生产不设置 |
| 趋势查询 `days` | 30（上限 90） | 趋势接口窗口 |
| `lake.batch.dependencies.show=quality` | 注释态（未启用） | key 是作业名 `show`（`publish` task 映射而来），写 `publish` 会被白名单拒；未配置时依赖门跳过校验（`BatchDependencyGuard.java:84`） |
| `owner` 标签 | 由 `QualityCheck.table` → `GovernanceCatalog` 派生 | 不新增配置项；查不到填 `-` |

阈值不进 `../../conf`——单一事实源在 `QualityChecks`，改阈值改常量 + 契约表。

### 4.5 脚本与文档

`../../infra/prometheus/rules/lake-slo.yml`（`owner` 透传）、`infra/alertmanager/alertmanager.yml.example`
（按 `owner` 路由 + `-` 兜底）、`infra/README.md`、`docs/INGEST_CONTRACT.md`（质量契约表 §6）、
`lake-service/src/main/resources/application.yml`（注释态 `# show: quality`）、`lake-ui`（治理页趋势展开 + `runId` 跳作业）、
[OBSERVABILITY.md](OBSERVABILITY.md)（gauge 语义、按 `scope` 选区、告警路由）、
[G02_BACKFILL_DESIGN.md](G02_BACKFILL_DESIGN.md)（补一句：跳过证据行被按 `scope` 排除在读侧之外）、
[ARCHITECTURE.md](ARCHITECTURE.md)（质量检查流一节）、[GLOSSARY.md](GLOSSARY.md)、
[README.md](../README.md)（quality 注入开关）、本文件。

## 5. PR 拆分与顺序

| PR | 内容 | 依赖 | 独立验收 | 状态 |
|---|---|---|---|---|
| A | `08`（去重键对账）+ `QualityScope` + `QualityCheck` 新字段 + 逐日窗口 `silver ∪ bronze` + `--inject-missing-rows` | — | 注入少行 → ERROR 阻断；**合法重投后不报 ERROR**；整天缺 silver 也能被 `08` 报出 | 已落地 |
| B1 | 阈值上移 `${threshold}`（`01`–`07` + `QualityJob:151` + golden 重生成 + `QualityContractGuardTest`） | A | 阈值改常量即生效；golden 只有占位符机械 diff | 已落地 |
| B2 | `10` / `11` / `12` 新检查 + 通用范围占位符（`range_where` / `range_and` / `range_label`） | B1 | 三条各自有注入/构造数据的失败证据（`10/11` 非法 status/category/currency 用例） | 已落地 |
| C | G07.3 趋势：`trend(...)` + `/dq/trend` + `latestPerCheck()` + 页面展开 | A | 30 天窗口不被截断；同日多运行取最新；FULL_TABLE 不进趋势 | 已落地 |
| D | G07.1 契约表 + 变更流程入库 | B1 | 契约表与常量不一致时单测失败 | 已落地 |
| E | G07.4 `owner` 标签 + 告警规则 + 依赖门配置 + 阻断链验证 | A | 注脏数据后带 owner 告警且下游不跑 | 已落地 |
| F | **跨源**对账（真源 vs 入湖）与契约化值域（join 维表） | 真实上游（G01.2） | 上游少投被对上 | 挂起 |

> 如果只能先做一条：先 A。它不依赖真实上游，却把「静默少数据」从「没人知道」变成
> 「ERROR + 证据 + 阻断」，而且不改任何既有判定语义。
> 两处顺序说明：**B1 与 B2 必须拆开**（golden 的机械大 diff 不能盖住新检查项的口径评审）；
> **C 紧跟 A**（不依赖 B），这样 A 的注入验收立刻能在趋势里看到那个尖峰，闭环更直观。

## 6. 回归与验收命令

```bash
# 门禁与单测
mvn -B -ntp validate
bin/test.sh -pl platform-common                    # QualityContractGuardTest / SqlResourcesTest / QualitySqlTest
bin/test.sh -pl spark-batch                        # JDK 17+ 可；QualityJob 真实建表
bin/test.sh -pl lake-service                        # 必须 JDK 21；DqResultService / GovernanceMetrics

# 改了 01–07 模板后重生成 golden（只应出现占位符替换的 diff）
GOLDEN_UPDATE=1 bin/test.sh -pl platform-common -Dtest=QualitySqlTest

# 真实链路：正常数据应全绿（顺手验一次合法重投不报 ERROR）
bin/build.sh
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties
# 重投：只跑 ingest 且落地文件 mtime 未变时，水位线会让作业按「无新增」成功跳过（IngestJob.java:142），
# 测不到重投；必须先重跑 fixture-source 刷新 mtime，或加 --days 1 强制重读窗口
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties
bin/dev-batch.sh --job ingest --conf conf/platform.fixture.properties        # 重读并重投同一批，bronze 行数翻倍
bin/dev-batch.sh --job quality --conf conf/platform.fixture.properties       # 应仍全绿（08 按去重订单数对账）

# 注入脏数据 + 少行（按 event_time 选天）：对账 ERROR 应阻断
# 夹具每天 2000 单，08 阈值 1.2 → 至少删 >20%（如 600 行）才会变红；
# 集成测试用 2 单夹具，`--inject-missing-rows 1` 即可（ratio=2）
bin/dev-batch.sh --job quality --conf conf/platform.fixture.properties \
  --inject-faults --inject-missing-rows 600

# 趋势接口
curl -u analyst:analyst 'http://localhost:8088/api/governance/dq/trend?check=silver_bronze_reconcile&days=30'
# 无日期轴的口径应被拒
curl -u analyst:analyst 'http://localhost:8088/api/governance/dq/trend?check=gold_row_count&days=30'

# 告警与阻断（compose；owner 路由见 infra/alertmanager/alertmanager.yml.example；
# 授权服务侧阻断再取消 application.yml 里 `# show: quality` 的注释）
bin/infra.sh up && curl -s http://localhost:9090/api/v1/alerts | jq '.data.alerts[].labels'
bin/smoke.sh
```

测试覆盖（重点）：

| 测试 | 覆盖 |
|---|---|
| `SqlResourcesTest` | 新模板登记、无残留占位符、文件数与注册表一致 |
| `QualityContractGuardTest` | 日常与带范围两种渲染的 `threshold` 列数值都等于注册常量；禁止字面量阈值兜底 |
| `QualitySqlTest` | 每项检查 `range=null` 与 `range!=null` 都能渲染；两日窗口由 `lookbackDays` 驱动（改回 1 则退化成单日）；`08`/`09` 证据字段与 09 不封顶公式；detail 谓词跟随注册表阈值 |
| `DqQualityJobTest` | 逐日/回填两种模式；`FULL_TABLE` 只跑一次；ERROR 阻断、WARN 只记录；合法重投不误报；逐日窗口含整天缺 silver 的 `bronze` 日；注入脏数据失败项均 ERROR 且 09 observed=真实偏差；域完整性非法 status / 品类 / 只错 currency 三类证据；注入开关拒绝非昨日；每个用例结束还原现场（无状态耦合） |
| `DqResultServiceTest` | 趋势聚合、同日多运行取最新、`scope != DAY` 被拒 |
| `GovernanceMetricsTest` / `QualityOwnerServiceTest` | `owner` 标签派生；按 `scope` 选区；读失败保留上次 gauge；未知检查项/空名返回 `-`（兜底路径） |
| `BatchDependencyGuardTest` | `publish` 依赖 `quality` 配置合法性与缺失时跳过校验的既有行为 |

## 7. 明确不做

- 不改 `observed > threshold` 的单边语义；不为对账引入 `abs()` 或带宽比较。
- 不删 G02 的回填跳过证据行（`observed=0`, `logical_date=D` 保留）；读侧按 `scope` 排除即可。
- 不放宽趋势接口去兼容 FULL_TABLE 项；不为它编日期轴。
- 不做质量分/健康分之类的合成指标；页面继续只表达「某一项过没过」。
- 不在服务里实现发信（SMTP/webhook/IM）；不建通知表，不引入 Alertmanager 之外的组件。
- 不做数据修复（自动回补/自动删脏行）；质量作业只判定与留证。
- 不为了本地演示去建 `dim_merchant` 等维度表来凑引用完整性；真源接入后再换 join。
- 不让质量作业承担「数据到没到」（G01.7 / G02.2 就绪闸门的职责）。
- 不把 `lake_governance_dq_failed` 当趋势用；趋势只走 `/api/governance/dq/trend`。
- 不在本设计里做「按窗口分组的批式质量检查」优化；先承受线性成本，只有连续两周超
  §3.1.5 的时长预算才启动（且是内部实现替换，不改契约）。

## 8. 决策记录与复核时点

### 8.1 告警渠道与 owner 规范（已定）

1. **渠道：先用邮件**（Alertmanager email receiver），不接 IM / 值班平台；
   收件人地址按 owner 在 `infra/alertmanager/alertmanager.yml` 里配，属部署配置、不入库，
   服务侧不实现发信。
2. **owner 不映射英文 slug**：Prometheus label 直接用 `GovernanceCatalog` 的 owner 原值
   （中文），路由按该原值匹配；`owner="-"` 落默认兜底 receiver。

### 8.2 已定技术决策（前版待确认项的结论）

| 原 # | 项 | 结论 | 位置 |
|---|---|---|---|
| 1 | 跨层行数对账口径 | 保留对称比值（去重订单键），不改成绝对缺失行数；阈值按契约收紧 | §3.1.2 |
| 2 | 两日窗口载体 | `QualityCheck.lookbackDays`，不做 FULL_TABLE + 特例日期轴 | §3.1.1 / §3.1.4 |
| 3 | 白名单 / 枚举来源 | 先落 `QualityDomainCatalog` 常量 + 契约表；字典文件留给 PR F | §3.1.2 |
| 6 | 趋势接口形态 | 最小 GET（`check` + `days`），点里带 `runId`；不做 severity 过滤与两次运行对比 | §3.2.3 |

### 8.3 数据驱动的复核时点（先定默认，到期复核）

| 项 | 当前默认 | 复核时点 / 条件 | 位置 |
|---|---|---|---|
| `08` 行数对账阈值 | 1.2 | 真源接入 30 天后按契约收紧（目标 1.02~1.05） | §3.1.2 |
| `12` 分布异常阈值与升级 | WARN / 3.0 | 连续 30 天 0 误报 + 业务方确认才考虑升 ERROR | §3.1.2 |
| 逐日检查成本 | 78 条/次，P50 ≤ 5 分钟、P95 ≤ 10 分钟 | 连续两周超预算才做窗口批量检查 | §3.1.5 |
