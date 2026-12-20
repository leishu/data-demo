# INGEST_CONTRACT — 入湖契约与 G01 拆分

面向「还没有上游真实数据，但要把 G01 往前推」的场景。本文是**契约登记 + 待确认问题清单**，
不是实施承诺；没有上游样本时不写臆测值，字段一律标「待确认」。
怎么实现、哪些已落地、边界在哪，见 [G01_DESIGN.md](gap/G01_DESIGN.md)。

## 1. 按「要不要真实数据」拆 G01

| 子任务 | 需要真实数据吗 | 当前可推进到哪 | 本次状态 |
|---|---|---|---|
| G01.1 接入模式与去重键登记 | 不需要 | 100% 做完，本质是文档/元数据表活动 | 已建登记表（§2），真实源行待上游填 |
| G01.3 schema 契约与兼容检查 | 不需要，只需字段清单 | 加列放行、缺列/改类型拒绝，纯逻辑 | 已实现 `IngestSchemaGuard` + V4 迁移：新列自动 `ADD COLUMNS`（纯元数据）并当次写入；已有列改类型在写数据前拒绝；并发加列冲突重读 schema 后重试一次，列已补齐则继续 |
| G01.6 回填独立路径 | 不需要 | 可做完，验证用任意一批重投 | 已实现 `--backfill` + `--backfill-key`，幂等键即 run_id；删除前按历史同键行的 `source_file` 校验逻辑日，跨日复用 key 直接拒绝 |
| G01.2 落地区与外部解耦 | 实现不需要，验收需要 | `IngestJob` 只读外部目录；用夹具验失败语义 | 已实现只读 + 缺目录/无文件即失败；真实上游验收待数据 |
| G01.4 水位线与迟到阈值 | 需要真实到达规律 | 实现机制；阈值等真实数据再定 | **读取窗口已改为 `max(source_dt)` 增量**（P1）；到齐/迟到阈值仍挂起，不把该水位线当「数据已齐」 |
| G01.5 重复投递与恢复语义 | 需要真实重投场景 | 可用同一批夹具重投两次验收敛 | 已加 `bronze_duplicate_rate` 质量项（WARN 观测、阈值占位）；另按 `source_dt` 出「入湖账」（`batch_cnt > 1` 即重投过，行数不能直接当业务量）；夹具侧可验；真实重投场景待上游 |
| G01.7 到达与分层进度的可见性 | 不需要（夹具目录即可） | 库存扫描 + 四层日历 + 单日详情；只有「应到未到」的期限等业务确认 | **已实现**（P0/P1，见 [PIPELINE_CALENDAR_DESIGN.md](PIPELINE_CALENDAR_DESIGN.md)）：`readiness-scan` 物化库存、`POST /api/pipeline/calendar` + `GET /api/pipeline/days/{date}`、`#/pipeline` 页面；「应到未到」期限仍等业务确认 |

排期顺序：G01.1 + G01.3 + G01.6 → G01.2（接口 + 失败语义）→ G01.4 / G01.5 阈值与真实验收挂起；
G01.7 可与 G01.2 并行（它读的是落地区目录，正好顺手把「目录在不在、有几个文件」变成事实）。
[PRODUCTION_GAP.md](gap/PRODUCTION_GAP.md) §4「第一阶段 G01.1–G01.5」说的是顺序，不是要求等数据齐了才开工。

## 2. 源表登记表（G01.1）

一行一个源表。没有数据时也先建表，待上游补「待确认」字段后评审。

| 源表 | 主键 | 事件时间字段 | delete 策略 | 一致性语义 | 落地路径 | 格式 |
|---|---|---|---|---|---|---|
| orders（契约夹具，非真实源） | order_id | event_time | 最新事件覆盖：`REFUNDED` 表示退款，不物理删除 | at-least-once：bronze 追加，silver 按 order_id MERGE 收敛 | `data/fixtures/orders/dt=YYYY-MM-DD/` | Parquet + snappy |
| orders（真实上游） | 待确认 | 待确认 | 待确认（是否物理 delete / 软删标记） | 待确认（CDC / 批拉 checkpoint） | 待确认（`s3a://lake/landing/orders/dt=...`） | 待确认（先按 Parquet） |

已声明 schema 见 [data/fixtures/orders/README.md](../data/fixtures/orders/README.md)。
真实源确认后直接改这张表，不要在代码里另建一份「事实源」。

## 3. 三种上游替身路线（按推荐度）

1. **契约夹具（推荐）** — `data/fixtures/orders/` 下按已声明 schema 生成样本；`platform.ingest.mode=fixture`
   且 `allow-fixture=true` 才可读，生产配置写死 `external + allow-fixture=false`。
   关键区别：夹具是显式标记的测试替身，不是隐藏在作业里的造数。
2. **向上游要最小三件套** — ① 字段清单/DDL（含类型、可空、主键候选）；② 约 1000 行脱敏样本；
   ③ 一句「数据什么时候算齐」（如 T+1 06:00 前到齐）。第三项是 G01.4 的唯一输入。
3. **公开数据集当外部系统** — 按真实落地格式放到外部目录，练接入边界与失败语义；诚实但只验接口，
   不能替代路线 2 的契约确认。

## 4. G01.4 待上游确认问题清单（不要自己拍阈值）

1. 一个逻辑日（如 `2026-12-08`）的订单，最晚什么时候到齐？ timezone 是 UTC 还是业务时区？
2. 到齐信号是什么：分区 `_SUCCESS`、manifest 清单、CDC checkpoint，还是上游通知？
3. 迟到多久仍算正常业务数据？超过阈值的记录应落正确分区、进异常区，还是告警后丢弃？
4. 一天内会不会多次补投？同一 `order_id` 的多次事件是否按 `event_time` 取最新？
5. 是否有物理 DELETE / 软删状态？退款是状态变更还是新事件？
6. 历史回填怎么标记：独立目录、独立文件前缀，还是同一批带 `backfill` 标记？

## 5. 接入配置

```properties
platform.ingest.source.uri=s3a://lake/landing/orders   # 必填，外部落地根目录
platform.ingest.mode=external                         # external(默认) | fixture
platform.ingest.format=parquet                        # 先只支持 parquet
platform.ingest.allow-fixture=false                   # 生产固定 false
```

CLI 覆盖：`--ingest-source <uri>` / `--ingest-mode <m>` / `--ingest-format <f>`。
回填：`--backfill --logical-date YYYY-MM-DD --backfill-key <key>`；run_id 形如 `backfill-<key>`，
重复执行先删同键行再写，silver 通过 MERGE 收敛。**同一把 key 只能对应同一个逻辑日**：
删除前会核对历史同键行的 `source_file`（含 `dt=` 段），换日期复用 key 会被拒绝，而不是静默删掉第一次的数据；
换日期请换 `--backfill-key`。

`fixture` 模式是**本地演示专用**的显式通道（要求 `allow-fixture=true`、路径含 `fixtures/`、本地 catalog）；
`external` 模式不做来源白名单，生产靠 `platform.ingest.source.uri` 指向真实落地区。
CI / `bin/stack.sh` 用 `external` 模式指向夹具目录，是为了验证「列文件 → 缺目录失败 → 写 bronze」
这条真实接入路径，不是把夹具当生产配置。两种模式下 `IngestJob` 都不创建落地区、不造数。

## 6. 质量契约（G07.1）

形状靠 §2 的 schema + `IngestSchemaGuard` 在写数据前拒；**语义**（允许取值、对账口径、阈值、责任人）
靠质量作业在入湖后判定。阈值只有一处事实源：
`platform-common/.../quality/QualityChecks`（模板用 `${threshold}` 渲染，
`QualityContractGuardTest` 守卫），**不要**直接改 `sql/quality/*.sql` 里的数字。

| 检查项 | 表 | 口径一句话 | 阈值 | 级别 | 责任人 | 上游确认 | 确认日期 |
|---|---|---|---|---|---|---|---|
| `silver_bronze_reconcile` | silver_orders | bronze 当日去重订单数 vs silver 行数的单边比值（去重是为了不把合法重投当异常） | 1.2 | ERROR | 数据平台组 | 待确认（需 G01.5 真实重投率） | — |
| `silver_gold_reconcile` | gold_daily_revenue | silver 当日非 CANCELLED 金额合计 vs gold.gmv 的相对偏差 | 0.001 | ERROR | 经营分析组 | 待确认（容差由业务拟合） | — |
| `silver_status_domain` | silver_orders | `status` 不在 `PAID/REFUNDED/CANCELLED` 的行数 | 0 | ERROR | 数据平台组 | 封闭三态（夹具口径） | — |
| `silver_lookup_domain` | silver_orders | `category` / `currency` 不在白名单的行数 | 0 | WARN | 数据平台组 | 待确认（真源字典 / 维表） | — |
| `gold_share_anomaly` | gold_daily_revenue | 单商户 gmv 占比相对前一日的最大倍数 | 3.0 | WARN | 经营分析组 | 待确认（先观察 30 天） | — |
| `bronze_duplicate_rate` | bronze_orders | bronze 多余副本占比 | 0.2 | WARN | 数据平台组 | 待确认（夹具属性） | — |
| `gold_row_count` | gold_daily_revenue | 相邻两天 gold 行数比值 | 2.0 | WARN | 经营分析组 | 待确认 | — |

白名单（`status` / `category` / `currency`）在 `QualityDomainCatalog` 里、与 `QualityChecks` 同包；
真源提供字典或维表后，把检查模板里的 `NOT IN (...)` 换成 `LEFT JOIN dim_*`，本表只改「上游确认」列。

**变更确认**：阈值 / 值域变更必须**同一 PR** 改 `QualityChecks` 常量与本表的「上游确认」「确认日期」列；
破坏性变更（阈值收紧、值域收窄、新增 ERROR 项）在 PR 描述里写明影响的作业与回滚方式。

其他检查项口径见 [G07_DESIGN.md](gap/G07_DESIGN.md) §3.1.2；这里只登记需要与上游确认的那些。
