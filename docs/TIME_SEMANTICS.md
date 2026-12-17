# 时间口径（TIME_SEMANTICS）

本文件是**时间类型、时区、日界**的唯一权威口径。写任何一行跟时间有关的代码（Java、SQL、前端、脚本）之前先读它；
和它冲突的注释/惯例以本文件为准，改口径要同时改本文件。

先给结论，六条硬规则：

> 1. **存储与计算只用 UTC**。
> 2. **业务日 = UTC 日标签**（并写明它的墙钟窗口：北京时间 `D 08:00 → D+1 08:00`）。
> 3. **北京时间只做展示与「今天」日界**。
> 4. **JDBC 边界传无时区值，不传 `java.sql.Timestamp`**。
> 5. **绝对时刻用 epoch 毫秒（`bigint`）**。
> 6. **时区常量单一来源**（`PlatformConfig.DEFAULT_DISPLAY_ZONE` → `/api/config` 的 `display` 段 → 前端）。

**两种时间概念不是问题，双真相才是问题。** 一个存储真相（UTC）+ 一个展示时区（默认北京）+ 集中可测的转换，
就是本仓库的取舍；下面每条规则后面都跟着「违反了会怎样」，因为这类 bug 不报错、只静默偏 8 小时。

---

## 1. 存储与计算只用 UTC

- Spark 会话时区钉死 `spark.sql.session.timeZone=UTC`（`PlatformConfig.sparkConf()`，配置项 `platform.spark.timezone`）。
- Trino 会话时区钉死 `timezone=UTC`：服务端 Hikari 池（`LakeConfiguration`）与 CLI（`TrinoClient`）各设一次。
  **读写两侧同一个刻度**是下面所有规则的前提，删掉任一处，湖表里的 `TIMESTAMP` 就会换个刻度被解释。
- 湖表里的 `TIMESTAMP` 列是「UTC 墙钟」：`event_time`、`ingest_time`、`updated_at`、
  `ops.data_readiness.latest_event_time`。它们由 `CURRENT_TIMESTAMP()`（Spark，会话 UTC）或
  `Timestamp.from(Instant)` 写入，解释唯一的前提就是上面两句会话时区。
- 任何「按机器本地时区」的取值都是 bug：`LocalDate.now()`、`LocalDateTime.now()`、`ZoneId.systemDefault()`、
  `new SimpleDateFormat(...)`、`Calendar.getInstance()`。要「今天」就 `LocalDate.now(ZoneOffset.UTC)`，
  要「展示时区今天」就 `LocalDate.now(clock.withZone(显示时区))`。
- 门禁：`platform-common` 的 `TimeSemanticsGuardTest` 扫四个 Java 模块 + `lake-ui/src` 的所有源码，
  出现上述写法直接失败。

**违反了会怎样**：在 UTC 的 CI 容器里全绿，到了 +08:00 的开发机上「今天」多算或少算一天、窗口边界偏 8 小时。

## 2. 业务日 = UTC 日标签

- 业务日（`dt` / `source_dt` / `ops.*` 的 `logical_date`）是**UTC 自然日的日期标签**，不是北京自然日。
  `silver_orders.dt` 直接从 `event_time`（UTC）派生，两者取值一一对应（`sql/ddl/20_silver_orders.sql`）。
- 用北京时钟读这个标签，它覆盖的是**北京时间 `D 08:00 → D+1 08:00`** 这个窗口。页面图例写的就是这句。
- 因此**没有「北京时间自然日」这个报表口径**。要按北京自然日统计，只有两条路，选一条并写进文档：
  改分区口径（大改，重写历史分区），或者在查询层显式 `date_trunc`/`AT TIME ZONE 'Asia/Shanghai'`
  ——**但那时 `dt` 就不能再当日期轴用**，否则同一批数据会同时属于 `dt=D` 和报表的 `D+1`。
- 反过来，**`future`（这个业务日开始了没有）必须按 UTC 今天判**：北京 08:00 之前，北京时间的今天这一天
  事实上还没开始产生数据，标「未来」比标「未扫描」诚实（否则每天凌晨 0–8 点伪造一次缺口告警）。
- 到期期限 `platform.pipeline.arrival-deadline-hour` 也按 **UTC 小时**配（默认 `6` = 北京 14:00），
  判定用绝对时刻；换算成北京时间只发生在渲染层。

**违反了会怎样**：分区按 UTC 落、报表按北京切，北京 00:00–08:00 的数据天天算错，且两处数字互相对不上。

## 3. 北京时间只做展示与「今天」日界

哪些东西按展示时区走，只有三条（`PIPELINE_CALENDAR_DESIGN.md` §4.6 的同一张表）：

| 东西 | 口径 | 理由 |
|---|---|---|
| 绝对时刻的渲染（到达、扫描、运行起止、`generatedAt`、查询结果里的时刻） | **展示时区** | 墙钟问题，跟数据怎么切分区无关 |
| 日轴（`days[].date`、业务日、`dt` / `source_dt`、`future`） | **UTC 日标签** | 分区键就是 UTC 日 |
| 与「今天」绑定的日界（缺省窗口 `to`、`kpi.today`、`kpi.arrivalDays`、run id 的时间部分） | **展示时区** | 问的是「人看的今天」，答案得跟页面显示的时刻同一个日界 |

**展示格式**（前端统一走 `lake-ui/src/utils.js`，不要在页面里自己拼格式）：

- **绝对时刻**：`YYYY年MM月DD日 HH:mm:ss`（24 小时制，展示时区），由 `fmtTime` 渲染；原本不显示秒的紧凑位用 `YYYY年MM月DD日 HH:mm`（`fmtMinute`）；只要日期用 `YYYY年MM月DD日`（`fmtDate`）。
- **业务日 / 日期轴**：`YYYY-MM-DD` 原样展示或 `YYYY年MM月DD日`（`fmtDay`），不经过时区换算（它本来就是 UTC 日标签，不是时刻）。

**违反了会怎样**：北京 00:00–08:00 到货的批次挂在昨天的柱子上，柱子 tooltip 却写着今天的时刻。

## 4. JDBC 边界传无时区值，不传 `java.sql.Timestamp`

参数类型白名单：`LocalDate`、`LocalDateTime`、`java.sql.Date`、数字、字符串。

- `java.sql.Timestamp` / `java.util.Date` / `Instant` 是「时刻」，Trino JDBC 在 `setObject` 里用
  `Timestamp.toLocalDateTime()`（**JVM 默认时区**）把它转成 SQL 字面量：在 +08:00 的机器上
  `2026-12-11T00:00Z` 会被写成 `TIMESTAMP '2026-12-11 08:00:00'`，整个窗口平移 8 小时，
  换一台时区不同的机器结果就变。`QueryService` 因此在绑参处加了守卫（`jdbcParam`），传错直接报错。
- 已经踩过一次：`PipelineCalendarService.reconcileParams` 的事件窗口必须是 `LocalDateTime`，
  `PipelineCalendarServiceTest` 有断言守着（`reconcileParams[0]` 不能是 `Timestamp`）。
- 读侧同理：**不要用 `Timestamp.toString()`**（它按 JVM 默认时区渲染）。取绝对时刻用
  `((Timestamp) value).toInstant().toString()`；Trino 的 `TIMESTAMP` 列回来的是 `LocalDateTime`
  （无时区的 UTC 墙钟），输出时补 `Z` 才是字面的绝对时刻（`QueryService.format` / `TrinoClient.format`）。
- 例外（可以且只能用 `getTimestamp`）：源列本身带时区，比如 `dbNow()` 读的是 Postgres `clock_timestamp()`
  / H2 `CURRENT_TIMESTAMP`，类型是 `timestamptz`，`getTimestamp(1).getTime()` 取到的就是绝对时刻。

**违反了会怎样**：窗口少 8 小时，业务日桶只剩 16 小时（00:00–08:00 UTC 的事件被排除），
抽屉和矩阵关于同一天自相矛盾，而且只在某些机器上复现。

## 5. 绝对时刻用 epoch 毫秒

- 运行/元数据时间的权威表示是 `bigint` 毫秒，编进 schema，**不靠任何会话时区解释**：
  `ops.batch_runs.started_ms / finished_ms / queued_ms`、`ops.dq_results.checked_ms`、
  `ops.lineage_runs.recorded_ms`、`ops.layer_progress.first_done_ms / recorded_ms`、`ops.layer_writes.written_ms / recorded_ms`、
  `ops.data_readiness.checked_ms / arrived_ms`、状态库的 `*_ms` 列全部如此。
- 由 JVM 侧写：`Instant.toEpochMilli()` / `System.currentTimeMillis()`（唯一允许的「取当前时刻」写法）。
- 旧的 `started_at / finished_at` 墙钟列已标 `[已废弃]`，只保留给历史行；V1b 迁移把老墙钟回填成 epoch。
- 对外传输：**ISO-8601 绝对时刻**（`2026-12-10T02:37:00Z`）或 epoch 毫秒，两种都行；页面渲染成展示时区。
  不要传「裸墙上时间」当绝对时刻。

**违反了会怎样**：换个时区的机器读同一行，得到不同的「时刻」；排序、比较、跨系统对接全部出错。

## 6. 时区常量单一来源

链路只有一条，任何一环自己再写一个数字都是 bug：

1. `PlatformConfig.DEFAULT_DISPLAY_ZONE`（`Asia/Shanghai`，全仓唯一的时区字面量）+
   可配 `platform.display.timezone`；
2. `PlatformConfig.displayZone()` / `displayOffsetMinutes()` 给服务端自己用
   （`PipelineCalendarService` 的日界、`RunIds` 的 id 时间部分）；
3. `GET /api/config` 的 `display` 段（`zone` / `offsetMinutes`）下发给前端；
4. 前端 `lake-ui/src/utils.js` 的 `displayZone`（`reactive`）由 `configureDisplayZone()` 写入，
   渲染时刻与「今天」都读它；配置没拉到时用默认值，与默认配置一致。

**违反了会怎样**：柱子按北京日归集、tooltip 按 UTC 渲染，或者 run id 上的时间跟页面上的开始时间差 8 小时
——「时区还没改」的经典症状，最难查。

---

## 边界速查表

| 边界 | 允许 | 禁止 |
|---|---|---|
| HTTP 入参（body / path / query） | `LocalDate`（业务日期，`support/ApiDates` 解析）、ISO-8601 绝对时刻 | 无时区的时刻字符串冒充绝对时刻 |
| Service 内部计算 | `Instant`、`LocalDate`（UTC 业务日）、`clock`（可注入） | `LocalDate.now()` 等无参 now |
| 写 Spark / Iceberg | `LocalDate` + `days(...)` 分区、`CURRENT_TIMESTAMP()`（会话 UTC）、epoch 毫秒列 | 让 `TIMESTAMP` 承担「绝对时刻」职责 |
| 写状态库（Postgres / H2） | `bigint` 毫秒 | `TIMESTAMP` 列（现无，DDL 层已统一） |
| Trino 参数绑定 | `LocalDateTime` / `LocalDate` / `java.sql.Date` / 数字 / 字符串 | `Timestamp`、`Instant`、`Date`（`QueryService.jdbcParam` 拦） |
| Trino 结果 | `LocalDateTime`（UTC 墙钟，补 `Z` 输出）、`OffsetDateTime`/`ZonedDateTime` 转 `Instant` | `Timestamp.toString()` |
| HTTP 出参 | ISO-8601 带 `Z` / epoch 毫秒 | 本地化格式串 |
| 前端渲染 | `utils.js` 的 `fmtTime`（`YYYY年MM月DD日 HH:mm:ss`）/ `fmtMinute` / `fmtDate` / `todayDate` + `displayZone` | 页面里自己 `new Date()` 拼时区或自拼时间格式 |
| 调度器 / 脚本 | `--date` 传业务日（UTC 日标签），缺省 UTC 今天 | 用本机 `date +%F` 当业务日 |

## 自查

```bash
# 1) 机器门禁（20 秒）：JVM 默认时区、时区字面量、前端硬编码偏移
bin/test.sh -pl platform-common -Dtest=TimeSemanticsGuardTest

# 2) 手工兜底：有没有绕开白名单的时刻类型
grep -rn "ZoneId.systemDefault\|LocalDate.now()\|LocalDateTime.now()\|SimpleDateFormat\|Calendar.getInstance" \
  --include=*.java platform-common/src/main spark-batch/src/main lake-service/src/main lake-adhoc/src/main

# 3) Trino 读写两侧的会话时区还在（删了就会偏 8 小时）
grep -rn "session.timeZone\|timezone" --include=*.java platform-common/src/main lake-service/src/main lake-adhoc/src/main
```

改动时间口径后的验证顺序：`bin/test.sh -pl platform-common` → `bin/test.sh -pl lake-service`
→ `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties`（看 `dt` 与事件时间的对应不变）
→ `bin/smoke.sh`。

## 相关文档

- [ARCHITECTURE.md](ARCHITECTURE.md) §2「时间模型」：数据侧口径（会话时区、epoch 毫秒、隐藏分区）的出处。
- [PIPELINE_CALENDAR_DESIGN.md](PIPELINE_CALENDAR_DESIGN.md) §4.6 / §12.10：展示时区那三条分界线与真实案例。
- [CODING_STANDARDS.md](CODING_STANDARDS.md)「日期参数用 LocalDate」：HTTP 边界的参数类型约定。
- [INGEST_CONTRACT.md](INGEST_CONTRACT.md)：落地目录 `dt=` 与 `source_dt` 的语义（投递日 vs 业务日）。
