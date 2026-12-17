# G01_DESIGN — 真实数据接入与入湖契约的实施方案

> 本文是 [PRODUCTION_GAP.md](PRODUCTION_GAP.md) §3.1「G01」的配套实施稿，回答「怎么实现、怎么验收」；
> 验收口径仍以 gap 表为准。源表登记与待上游确认项在 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md)。
> 状态：主体已落地（2026-12，`93783e5` + `b90435f`）；G01.4 挂起，等真实到达规律。

## 1. 结论

旧 demo 的 `IngestJob` 自己造数：先覆盖写 `data/raw/orders/dt=YYYY-MM-DD/`，再追加进 bronze。
它把接入最难的三件事——上游长什么样、schema 变了怎么办、重投与回填怎么收敛——都绕过去了。

G01 的落点不是「换成更真实的假数据」，而是把边界钉死：

- 落地区归上游，`IngestJob` 只读；造数只留在 CLI 专用的 `fixture-source`；
- 契约列缺失或改类型在写数据之前拒绝；上游新增列自动 `ADD COLUMNS`，当次写入；
- 回填使用独立命名空间 `backfill-<key>`，同一把 key 重跑先删后写，不叠数；
- bronze 重复量进 `ops.dq_results` 观测，但不阻断——bronze 的幂等仍交给 silver 的 MERGE；
- `--days` 是显式读取窗口（覆盖水位线）；日常 `ingest` 从 bronze 的 `max(source_dt)` 水位线之后增量读。
  这只是「已经入湖到哪一天」的读窗口起点，不是「数据已齐」判定——G01.4 的到齐/迟到仍挂起。

### 1.1 职责边界（实现时不要越界）

| 层 | 负责 | 不负责 |
|---|---|---|
| 上游 / 落地区 | 按 `dt=YYYY-MM-DD/` 落 Parquet；决定何时到齐、是否重投、是否物理删除 | 湖内 schema 演进、bronze 去重 |
| 作业进程（spark-batch） | 列文件、schema 校验、自动加列、显式列写入、回填清理、用 `run_id` 溯源 | 生成落地区、判定「数据是否到齐」、跨表编排 |
| `fixture-source` | 本地/CI 生成显式契约夹具（测试替身） | 生产数据、被服务层触发 |
| lake-service | 页面/API 触发、按配置自动补落地区参数、运行态与日志 | 读写落地区、替作业决定 schema |
| 调度器 | 何时跑、依赖谁、重试几次 | 接入语义、回填清理规则 |

服务层可以在提交时补参数（纵深防御），但「读哪个落地区」的事实源仍是作业配置；
即使有人绕过页面直接调 CLI，接入语义也不变。

## 2. 现状与缺口（代码锚点）

| 子任务 | 本次落地 | 仍未覆盖 |
|---|---|---|
| G01.1 接入模式登记 | `../INGEST_CONTRACT.md` §2 的源表登记表 | 真实字段、delete 策略、一致性语义待上游评审 |
| G01.2 落地区解耦 | `IngestJob` 只读外部目录；缺目录/无文件/非目录明确失败；造数拆到 `FixtureSourceJob` | 真实上游目录的验收（需要数据） |
| G01.3 schema 契约 | `IngestSchemaGuard` + V4 自动加列 + 并发冲突重试 + 显式列清单 INSERT | 额外列不再提供时目前是「不写、读成 NULL」，不是硬拒绝；需上游契约确认 |
| G01.4 水位线 | 日常 `ingest` 用 `max(source_dt)` 定义读窗口起点（P1，2026-12-12） | 到齐判定、迟到阈值、异常区全部挂起 |
| G01.5 重复投递 | `bronze_duplicate_rate`（WARN）落 `ops.dq_results` | 真实重投/追平路径、阈值确认 |
| G01.6 回填隔离 | `--backfill --logical-date --backfill-key`，同 key 不跨逻辑日 | `DELETE` + `INSERT` 非同一事务；服务/调度入口依赖 G02.4 |

> G01.4 / G01.5 的机制可以先生效，但阈值必须等真实投递规律；不要用夹具的 3% 重复率当生产保证。

## 3. 逐项设计

### 3.1 G01.2 落地区与外部解耦（先做）

**目标**：作业只消费上游落地区；目录缺失就是失败，绝不生成空数据假装成功。

#### 3.1.1 两种来源模式

配置与 CLI 覆盖：

```properties
# 必填：外部落地根目录（本地可用相对路径或 file://）
platform.ingest.source.uri=s3a://lake/landing/orders
platform.ingest.mode=external          # external（默认）| fixture
platform.ingest.format=parquet         # 当前只支持 parquet
platform.ingest.allow-fixture=false    # 生产固定 false
```

| CLI 参数 | 作用 |
|---|---|
| `--ingest-source <uri>` | 覆盖 `platform.ingest.source.uri` |
| `--ingest-mode external\|fixture` | 覆盖 `platform.ingest.mode` |
| `--ingest-format parquet` | 覆盖 `platform.ingest.format` |
| `--allow-fixture` | 临时打开夹具通道（仅本地/CI） |

`IngestSourceGuard` 是唯一守卫：

- `external` 模式**不做来源白名单**，生产靠 `platform.ingest.source.uri` 指向真实落地区；
- `fixture` 模式必须同时满足：显式 `allow-fixture=true`、路径含 `fixtures/` 段、本地文件或
  `file://` URI、catalog 不是 hive / 对象存储；
- `source.uri` 缺失且 CLI 未覆盖时，按「缺少必填配置」直接失败。

> CI 与 `../../bin/stack.sh` 用 `external` 模式指向夹具目录，是为了验证「列文件 → 缺目录失败 → 写 bronze」
> 这条真实接入路径，不是把 `fixture` 通道混进生产配置。

#### 3.1.2 文件发现与失败语义

- 读取窗口：日常 `--days <n>`（默认 7，必须大于 0），按 UTC 自然日取最近 n 天；
- 回填：只读 `dt=<logical-date>` 一个分区，`--days` 不参与分区选择；
- 目录发现用 Hadoop `FileSystem`，同时支持 `file://` 与 `s3a://`；
- 只收非 `_` 开头的 `.parquet` 文件，递归列出；
- Iceberg 分区按 `days(event_time)` 路由，与落地目录的 `dt=` **故意不绑定**。

失败语义：

| 情况 | 行为 |
|---|---|
| 根目录不存在或不是目录 | `IllegalStateException`，作业失败 |
| 窗口内某个 `dt=` 分区缺失 | 打日志跳过，不生成空数据 |
| `dt=` 存在但不是目录 | `IllegalStateException`，作业失败 |
| 整个窗口一个 parquet 都没有 | `IllegalStateException`，作业失败 |
| schema 与契约不兼容 | 在写数据之前失败（见 §3.2） |

> 多日窗口里少一天不会失败，这是「窗口」而不是「就绪」的直接后果；是否算齐由 G01.4 / G02.2 的信号回答。

#### 3.1.3 夹具边界

`fixture-source` 是**显式测试替身**，与生产接入彻底分开：

- 名字常量在 `LakeJobs.FIXTURE_SOURCE`，但**不进** `NAMES / CHOICES / METAS`，服务层不能触发；
- 只在 `--job fixture-source` 时由 `BatchApp` 注册的 CLI 入口执行；
- 运行时要求 `platform.ingest.mode=fixture`，只写 `fixtures/` 下的本地目录；
- 生成规则确定：业务日期作随机种子，同一天重跑得到同一份数据；
- 默认 `--days 7` × `--orders-per-day 2000`，含约 3% 重复单与 10% 迟到记录。

已声明 schema 与目录约定登记在 [data/fixtures/orders/README.md](../../data/fixtures/orders/README.md)。

#### 3.1.4 页面触发自动补落地区

页面上的作业卡片不应要求人手填路径。`BatchJobService.withIngestSource(...)` 在提交时：

- 只对 `ingest` / `all` 生效；
- 读 `lake.batch.ingest-source`（默认 `../../data/fixtures/orders`，留空则完全不追加）；
- 命令模板里已经带 `--ingest-source` 时不重复追加；
- 追加值用双引号包住，兼容带空格的本地路径。

```properties
# 生产改成真实落地区，例如 s3a://lake/landing/orders；留空不追加
lake.batch.ingest-source=data/fixtures/orders
```

`/api/config` 回显生效值，前端不需要再写死默认路径。

**验收**：删掉落地区目录 → 页面触发 `ingest` 明确失败；补回目录 → 重跑成功；
命令模板已带参数时只出现一次 `--ingest-source`。

### 3.2 G01.3 schema 契约与兼容检查

**目标**：契约列缺失或改类型在写数据之前拒绝；上游新增列自动扩表，当次即可写入。

#### 3.2.1 契约定义

契约是 `bronze_orders` 的 8 个落地列（不含入湖生成列）：

| 列 | 类型 |
|---|---|
| `order_id` / `user_id` / `merchant_id` / `category` / `currency` / `status` | `STRING` |
| `amount` | `DECIMAL(12,2)` |
| `event_time` | `TIMESTAMP` |

入湖生成列固定为 `ingest_time` / `source_file` / `source_dt` / `run_id`，不接受上游同名列，避免污染溯源。

契约与 `sql/ddl/10_bronze_orders.sql` 的一致性由 `IngestGuardsTest` 的 DDL 漂移测试守卫。
当前只校验列名与类型，**不校验可空性和列顺序**。

#### 3.2.2 兼容规则

| 上游变化 | 处理 |
|---|---|
| 缺少契约列 | 拒绝（写数据之前） |
| 契约列类型变化 | 拒绝 |
| decimal 同 scale 且精度不超过契约 | 允许（值放得下） |
| `TIMESTAMP_NTZ` 对契约 `TIMESTAMP` | 允许（会话时区固定 UTC，语义等价） |
| 新增额外列 | 放行，走 V4 `ADD COLUMNS` |
| 已存在的额外列被改类型 | 拒绝（`evolutionViolations`） |
| 额外列不再提供 | 不拒绝；INSERT 不写该列，Iceberg 读成 NULL |
| 上游带生成列同名 | 忽略上游值，由作业生成 |

#### 3.2.3 自动加列与并发重试

上游新列在 bronze 里不存在时：

1. 校验「bronze 已有额外列」类型没变；
2. 按「源有、bronze 没有」生成 `` `col` TYPE `` 片段（`catalogString()`）；
3. 执行 V4：`ALTER TABLE ... ADD COLUMNS (...)`，纯元数据变更；
4. 刷新表元数据，当次 INSERT 就按新 schema 重新拼列清单。

多实例同时首次遇到同一新列时，后提交的 `ALTER` 会失败。`IngestJob.retryAddColumns(...)`
最多尝试 2 次（首次 + 1 次重试）：失败后刷新并重读 schema，若另一实例已补齐且类型兼容则继续，
否则才抛错。重试逻辑由 `IngestAddColumnsRetryTest` 覆盖。

#### 3.2.4 显式列清单写入

INSERT 模板固定在 `sql/ingest/bronze_orders_insert.sql`：

```sql
INSERT INTO ${bronze_table} (${columns})
SELECT ${expressions} FROM raw_orders
```

列清单由 `IngestJob` 按「源 schema ∩ bronze schema」生成，再补四个生成列：

- `ingest_time` → `CURRENT_TIMESTAMP()`
- `source_file` → `INPUT_FILE_NAME()`
- `source_dt` → `TRY_CAST(regexp_extract(INPUT_FILE_NAME(), '/dt=([0-9]{4}-[0-9]{2}-[0-9]{2})/', 1) AS DATE)`
- `run_id` → 本次运行 ID

`source_dt` 是「这行来自上游哪天的投递」的唯一判据：Iceberg 分区按 `days(event_time)` 走，
落地目录的 `dt=` 与分区故意不绑定，所以「上游某天入湖了没有」只能看这一列，不能看分区。
解析不出 `dt=` 段的行落成 NULL（迁移前的历史行由 V9b 从 `source_file` 回填），
入湖账会把它们单独列成一行，不并进任何一天。

**必须显式列**：bronze 被上游自动加列后，`INSERT *` 或位置匹配会直接挂。
`IngestSql` 只负责绑定模板，并断言渲染结果恰好一条语句。

**验收**：上游加列 → 不用重跑 init，当次入湖就写入；缺列/改类型 → 写前失败；
并发加列 → 一个实例加列成功，另一个重读后继续。

### 3.3 G01.6 回填独立路径

**目标**：历史回填与日常增量使用不同的 `run_id` 命名空间；同一把 key 重跑不叠数，也不误删其他逻辑日。

#### 3.3.1 参数与 run_id

```bash
bin/dev-batch.sh --job ingest --conf conf/platform.fixture.properties \
  --backfill --logical-date 2026-12-08 --backfill-key demo-1208
```

| 参数 | 规则 |
|---|---|
| `--backfill` | 打开回填模式 |
| `--logical-date` | 必填，`YYYY-MM-DD`；非回填模式传了直接报错 |
| `--backfill-key` | 必填，`[A-Za-z0-9][A-Za-z0-9_-]{0,127}` |
| `--run-id` | 回填禁止同时指定，避免和日常命名空间混用 |

`run_id = backfill-<key>`。`BatchApp` 在创建 SparkSession 前解析并回填到 `Args`，
保证 bronze 行上的 `run_id` 与 `ops.batch_runs.run_id` 是同一个值。

#### 3.3.2 只读单日

回填只列 `dt=<logical-date>` 一个分区；分区缺失导致窗口内无文件，按普通失败处理，
不会悄悄读 7 天或生成空数据。

#### 3.3.3 幂等：先删同键，再写

```text
count(run_id = 'backfill-<key>')
  > 0 -> DELETE FROM bronze WHERE run_id = 'backfill-<key>'
INSERT INTO bronze (...) SELECT ...
```

同一把 key、同一逻辑日重复执行，bronze 中该 key 的行数保持稳定；日常增量行不受影响。

**已知边界**：`DELETE` 与 `INSERT` 是两条独立 SQL，不在同一个 Iceberg 事务里。
若在两者之间失败，该 key 的行会短暂缺失，重跑即可恢复；不能把这条路径宣传成原子回填。
是否改成按 key 的 MERGE / 分区覆盖，见 §8。

#### 3.3.4 key 跨逻辑日校验

删除之前先读历史同键行的 `source_file`，它包含本次读取的落地文件路径（含 `dt=` 段）：

- 每个非空 `source_file` 都必须包含 `/dt=<logical-date>/`；
- 任何一个不匹配 → 拒绝，并提示换 `--backfill-key`；
- 没有历史行（首次回填，或上次失败在写入前）→ 无从冲突，继续。

这样「换日期复用 key」不会静默删掉上一次回填的数据。

**验收**：同 key 同日期跑两次 → 行数不变；同 key 换日期 → 明确拒绝；
日常 `ingest` 与回填并行后，日常行的 `run_id` 不被回填清理影响。

#### 3.3.5 入口现状

- CLI 已可用：`bin/dev-batch.sh --job ingest --backfill ...`，终态直接落 `ops.batch_runs`；
- 服务侧回填入口属于 G02.4：由 `logical_date` / `run_kind` 的提交契约决定，G01 只定义作业侧
  `--backfill` 参数；`../../bin/scheduled-batch.sh` 对业务写入作业按 `lake-<job>-<date>` 生成幂等键，
  对只读/审计作业按服务端语义不带键（每次都真跑）。详见 [G02_DESIGN.md](G02_DESIGN.md) §3.1。

### 3.4 G01.5 重复投递与恢复语义

**目标**：承认 bronze 是纯追加，重复量可观测；一致性由 silver MERGE 收敛，而不是在 ODS 上做去重。

- bronze 写入是 `INSERT INTO` 纯追加：同一批日期重投会叠出重复行；
- silver 的 `bronze_to_silver.sql` 用 `row_number() OVER (PARTITION BY order_id ORDER BY event_time DESC, ingest_time DESC)`
  只取最新一条，再按 `order_id` MERGE；
- 同一批数据重投两次，silver 行数应一致（夹具可验收）。

新增质量项 `bronze_duplicate_rate`：

```sql
observed = (total_rows - distinct_orders) / total_rows
threshold = 0.2   -- 占位值
severity = WARN
detail = total=..., distinct=..., duplicate_rows=...
```

- 是**整表累计观测**，不是单批次重复率；
- `observed > threshold` 记为失败，但 WARN 只落 `ops.dq_results`，不阻断作业；
- 阈值等真实投递规律确认后再收紧；夹具的 3% 重复是夹具属性，不是表的保证。

**验收**：同一夹具重投两次 → silver 行数一致；`ops.dq_results` 出现
`bronze_duplicate_rate` 一行且 `detail` 能看出总行数/去重订单数。

> 真实连接器故障后的追平与重放路径仍需真实上游场景，当前只把「重复可观测」补齐。

### 3.5 G01.4 水位线与迟到阈值（挂起）

日常 `ingest` 的**读取窗口**已改为从 bronze 的 `max(source_dt)` 水位线之后增量读（`--days` 保留为显式覆盖，
无水位线时回退 7 天；见 [PIPELINE_CALENDAR_DESIGN.md](../PIPELINE_CALENDAR_DESIGN.md) P1）。但这个水位线只是
「**已经入湖到哪一天**」的窗口起点，不是「数据已齐」判定：

- 水位线来自已提交的 bronze 行，回填 / 重投会改变它，不能当迟到阈值；
- 窗口内只要有一个 parquet 就继续，无法回答「某逻辑日到齐没有」；
- 迟到数据已经由 Iceberg 的 `days(event_time)` 隐藏分区自动归位，**不要**改成按落地日期分区。

要落地 G01.4，先拿到 [INGEST_CONTRACT.md](../INGEST_CONTRACT.md) §4 的六个答案：
到齐时间与时区、到齐信号（`_SUCCESS` / manifest / checkpoint / 通知）、迟到阈值与异常区策略、
一天内多次补投、物理删除/软删语义、历史回填的标记方式。

在此之前：

- 不为「到齐/迟到」新增默认阈值；
- 不把 `max(source_dt)` 当「数据已齐」或迟到阈值；
- 就绪信号与依赖门按 [G02_DESIGN.md](G02_DESIGN.md) §3.2 设计（尚未落地）。

## 4. 变更清单汇总

### 4.1 SQL 模板（`../../platform-common/src/main/resources/sql`）

| 文件 | 内容 | 状态 |
|---|---|---|
| `ingest/bronze_orders_insert.sql` | 显式列清单的 bronze 追加模板 | 新增 |
| `migrate/V3__bronze_add_run_id.sql` | 老表补 `run_id`，配合删除无归属旧行 | 沿用 |
| `migrate/V4__bronze_add_columns.sql` | 按上游新列 `ADD COLUMNS` | 新增 |
| `quality/07_bronze_duplicate_rate.sql` | bronze 重复率观测 | 新增 |

同步：`SqlResources` 登记、`Migrations.addBronzeColumns(...)`、`SqlResourcesTest` 守卫。

> 不在 Java 里手写 DDL / INSERT / MERGE；SQL 文本仍以资源文件为单一事实源。

### 4.2 Java

| 类型 | 位置 | 角色 |
|---|---|---|
| `IngestJob` | `spark-batch/.../job/` | 改写：只读 + schema 演进 + 回填 |
| `FixtureSourceJob` | `spark-batch/.../job/` | 显式夹具生成器（CLI 专用） |
| `IngestSourceGuard` | `spark-batch/.../` | 来源模式/路径守卫 |
| `IngestSchemaGuard` | `spark-batch/.../` | schema 契约与演进兼容 |
| `IngestSql` | `platform-common/.../catalog/` | 显式列 INSERT 渲染 |
| `RunIds.resolveBackfill` | `platform-common/.../batch/` | `backfill-<key>` 命名空间 |
| `BatchJobService.withIngestSource` | `server/batch/service/` | 页面触发补落地区参数 |
| `LakeProperties.Batch.ingestSource` | `server/config/` | 服务配置绑定 |

命名遵守 [NAMING.md](../NAMING.md)：不新增 `Manager/Helper/Util/Impl`；守卫用 `Guard`、
渲染入口用 `Sql`、服务层方法用动词开头。

### 4.3 配置

| 配置 | 默认 | 说明 |
|---|---|---|
| `platform.ingest.source.uri` | 无（必填） | 外部落地根目录 |
| `platform.ingest.mode` | `external` | `external` / `fixture` |
| `platform.ingest.format` | `parquet` | 当前只支持 parquet |
| `platform.ingest.allow-fixture` | `false` | 生产固定 false |
| `lake.batch.ingest-source` | `../../data/fixtures/orders` | 页面触发 `ingest` / `all` 自动追加；留空不追加 |

`../../conf/platform.properties.example` 固定 `external + allow-fixture=false`；
`conf/platform.fixture.properties` 是本地演示/测试专用。

### 4.4 脚本与文档

`../../bin/dev-batch.sh`（已有参数透传）、`conf/platform.fixture.properties`、
`data/fixtures/orders/README.md`、[README.md](../README.md)、[INGEST_CONTRACT.md](INGEST_CONTRACT.md)、
[ARCHITECTURE.md](ARCHITECTURE.md)、HLD 的入湖章节，以及本文件。

## 5. PR 拆分与顺序

| PR | 内容 | 依赖 | 独立验收 | 状态 |
|---|---|---|---|---|
| A | G01.2 边界：`IngestJob` 只读 + `IngestSourceGuard` + `fixture-source` 拆分 | — | 删掉造数后仍可跑；缺目录明确失败 | 已落地 `93783e5` |
| B | G01.3 schema 契约 + V4 自动加列 + 显式列 INSERT | A | 加列当次生效；缺列/改类型写前拒绝 | 已落地 `93783e5` |
| C | G01.6 回填 + 同 key 跨逻辑日校验 | A | 同 key 重跑不叠数；换日期复用被拒 | 已落地 `93783e5` |
| D | G01.5 bronze 重复率观测 | A | 重投两次 silver 一致；`dq_results` 有 WARN | 已落地 `93783e5` |
| E | 页面触发自动补 `--ingest-source` | A | 卡片免手填；模板含参不重复 | 已落地 `b90435f` |
| F | G01.4 就绪判定 + 迟到阈值 | 真实上游 / G02.2 | 能回答「某逻辑日何时算齐」 | 挂起 |

> 如果只能先做一条：先 A。它不依赖真实上游，却决定了 B/C/D 是否存在一个可信的输入边界。

## 6. 回归与验收命令

```bash
# 门禁与单测
mvn -B -ntp validate
bin/test.sh -pl platform-common
bin/test.sh -pl spark-batch               # JDK 17+ 可
bin/test.sh -pl lake-service              # 必须 JDK 21；自动补 -am

# 真实建表链路（本地）
bin/build.sh
bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties
bin/dev-batch.sh --job all --conf conf/platform.fixture.properties

# 回填幂等：同一条命令再执行一次，bronze 中该 key 的行数应不变
bin/dev-batch.sh --job ingest --conf conf/platform.fixture.properties \
  --backfill --logical-date 2026-12-08 --backfill-key demo-1208

# 跨逻辑日复用同一把 key：应明确拒绝
bin/dev-batch.sh --job ingest --conf conf/platform.fixture.properties \
  --backfill --logical-date 2026-12-09 --backfill-key demo-1208

bin/smoke.sh
```

失败语义手动验：

```bash
# 落地区不存在：应失败，不应生成空数据
bin/dev-batch.sh --job ingest --ingest-source data/fixtures/missing-orders \
  --conf conf/platform.fixture.properties
```

测试覆盖（重点）：

| 测试 | 覆盖 |
|---|---|
| `IngestGuardsTest` | 默认模式、fixture 路径/开关、契约缺列/改类型、DDL 漂移 |
| `IngestAddColumnsRetryTest` | 并发加列、补齐后继续、仍缺列抛错 |
| `IcebergLocalRoundTripTest` | 真实建表/加列、回填幂等、同 key 跨日拒绝 |
| `IcebergConcurrentWriteTest` | Iceberg 并发提交不丢数据（乐观锁冲突可见） |
| `RunIdsTest` | `backfill-<key>` 命名与拒绝 `--run-id` |
| `SqlResourcesTest` | 新模板登记、无残留占位符 |
| `BatchJobServiceTest` | `ingest` / `all` 自动补参、模板已带不重复 |

## 7. 明确不做

- 不在 `IngestJob` 里造数；不把 `fixture-source` 接进服务白名单或生产 DAG。
- 不用 `--days` 冒充水位线；G01.4 未确认前不拍迟到阈值。
- 不在 bronze 上做 MERGE 去重；去重仍由 silver MERGE 收敛。
- 不自动删列；上游不再提供的额外列保留为 NULL，删除需要独立迁移评审。
- 不为 `fixture` 打开 s3a/hive/对象存储通道。
- 不让 lake-service 读写落地区，也不替作业决定 schema。
- 不把回填的 `DELETE + INSERT` 宣传成原子；重跑可恢复，但不是事务保证。
- 不把回填混进日常 `run-*` 命名空间。

## 8. 待确认

1. 真实落地区路径与格式：`s3a://.../dt=`？`_SUCCESS` 还是 manifest？Parquet 之外是否要支持 Avro/JSON？
2. 主键、事件时间字段、物理删除/软删语义、CDC checkpoint —— 决定 G01.1 登记表的真实行。
3. 迟到多久仍算正常、超阈值进异常区还是告警后丢弃 —— 决定 G01.4 与分区路由。
4. 上游删列是否必须硬拒绝：当前契约列缺失会拒绝，额外列缺失读成 NULL；需要契约明确。
5. 回填原子性：是否值得改成按 key 的 MERGE 或分区覆盖，代价与并发语义要先评估。
6. 服务侧回填入口：等待 G02.4 的提交契约（`X-Logical-Date` / `X-Run-Kind` 与 `logical_date` / `run_kind`）稳定后，再决定页面是否开放回填。
