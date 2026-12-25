# 外部调度接入（Airflow / DolphinScheduler / crontab）

外部调度器不直接跑 Spark，而是调 **lake-service 的批作业接口**。这样做的好处是：
作业仍走服务层统一的白名单校验、全局并发闸门、幂等去重、运行态库、日志搬运和审计；
调度器只负责「什么时候跑、依赖谁、失败重试」。

## 调用契约

统一入口：`bin/scheduled-batch.sh`

```bash
bin/scheduled-batch.sh --job ingest --date 2026-11-22 --wait --timeout 3600
bin/scheduled-batch.sh --job ingest --date 2026-11-01 --kind backfill --wait
bin/scheduled-batch.sh --job show --dry-run     # 不联网，只看会生成什么请求
```

| 参数 | 说明 |
|---|---|
| `--job` | 作业名，必须在 `LakeJobs` 白名单内（`init/ingest/transform/maintain/show/...`） |
| `--date` | **逻辑日期（数据日期）**，`YYYY-MM-DD`；默认今天（UTC）。Airflow 传 `{{ ds }}`，DS 传 `${bizdate}` |
| `--kind` | 运行类型 `daily`（默认）/ `backfill`；backfill 必须带 `--date` |
| `--wait` / `--no-wait` | 是否等到终态；默认等 |
| `--timeout` / `--poll` | 等终态的最长秒数与查询间隔（默认 1800s / 5s） |
| `--dry-run` | 只打印请求摘要，方便在调度器里核对幂等键 |

**幂等键推导**：

| 运行类型 | 幂等键 |
|---|---|
| `daily` | `lake-<job>-<逻辑日期>` |
| `backfill` | `lake-backfill-<job>-<逻辑日期>` |

通过请求体 JSON 的 `logicalDate` + `runKind` + 可选 `idempotencyKey` 传给服务（不读请求头）。
同一 `(job, date, kind)` 的重试只会拿到同一条运行记录，不会重复执行。
同一逻辑日的 daily 与 backfill 是两条独立运行（运行记录层互不覆盖；数据层见 `../docs/gap/G02_DESIGN.md` 3.6）。

「一天能跑几次」由作业的运行语义决定，不是由日期决定：

| 语义 | 作业 | 同日多次提交 |
|---|---|---|
| 只读 / 审计写入 / 幂等 DDL | `show`、`verify-sql`、`quality`、`readiness`、`readiness-scan`、`init` | 每次都新增一条运行记录 |
| 业务写入 | `ingest`、`transform`、`evolve`、`maintain`、`retention`、`audit-retention`、`all` | 返回原记录（同一天只跑一次） |

所以给只读巡检配 cron 时，`idempotencyKey` 不要写成固定的 `lake-<job>-<date>`——
那样第二次会被当成重放。不传键即可。`readiness-scan` 一天跑 4 次，属于这一类：
`bin/scheduled-batch.sh` 已按服务的 `repeatable` 语义自动不发键，手写 `curl` 时别自己加。

**退出码**（可直接当调度任务状态）：

| 码 | 含义 | 调度器行为 |
|---|---|---|
| 0 | 成功 | 继续下游 |
| 1 | MANUAL：数据异常/未知错误 | 不重试，转人工 |
| 2 | 参数/环境错误 | 不重试 |
| 3 | RETRYABLE：瞬时故障（网络/S3/锁冲突） | 有上限重试 |
| 4 | BLOCKING：质量门/口径破坏 | 不重试，阻断下游 |

失败时脚本会把作业 `message`、`failureClass` 和日志尾部打到 stderr。

**凭据**：HTTP Basic，默认 `operator/operator`；用环境变量覆盖：

```bash
export LAKE_BASE_URL=http://lake-service:8088
export LAKE_SCHED_USER=operator
export LAKE_SCHED_PASSWORD=******
```

> 脚本只负责触发和等待，**不改数据日期语义**：`--date` 用于幂等键和审计关联；作业本身处理哪几天的数据
> 仍由 `lake.batch.command-template` / 作业参数决定（例如 `ingest --days 3`）。

## Airflow

1. 把 `scheduler/airflow/dag_lakehouse_daily.py`、`dag_lakehouse_backfill.py`、`dag_lakehouse_maintain.py`
   和 `dag_lakehouse_inventory.py` 复制到 `$AIRFLOW_HOME/dags/`（或把它挂进 Airflow 的 dags 卷）。
2. 在 worker 上设置 `LAKEHOUSE_HOME`（仓库根目录）以及上面的 `LAKE_*` 变量。
3. 创建回填专用 pool：`airflow pools set lake_backfill 2 "回填专用池"`（资源闸门；数据层隔离由服务端的 `orders` 管道租约保证，不再依赖 pool 设为 1）。
4. 四个 DAG：

| DAG | 调度 | 任务链 | 说明 |
|---|---|---|---|
| `lakehouse_daily` | 每天 01:00 | `readiness(PythonSensor) → ingest → transform → quality → publish` | Sensor 未就绪时每轮重跑一次 `readiness` 刷新 `ops.data_readiness`，再继续等；`max_active_runs=1` |
| `lakehouse_backfill` | 手动触发 | `readiness → ingest → transform → quality` | 独立 pool `lake_backfill`；与日常可并行提交，但同一管道由服务端租约串行（写作业的 QUEUED 会等待，不会双写） |
| `lakehouse_maintain` | 每周日 04:00 | `maintain` | **单独跑**，不和写入作业抢资源 |
| `lakehouse_inventory` | 每 6 小时（`0 */6 * * *`） | `readiness-scan` | 刷新页面 LANDING 矩阵的库存行（`ops.data_readiness` 的 `check_kind='INVENTORY'`）；**不在日更链上**：不写业务表、不抢管道租约，失败不该挡住 ingest/quality |

`{{ ds }}` 是 Airflow 的数据间隔起始日期（例如 `2026-11-22`），正好作为 `--date`，
所以同一天的 backfill/重试幂等。

**重试策略**：`scheduled-batch.sh` 的退出码直接映射任务结果。
Airflow 的 `retries` 不能按退出码条件生效，所以 DAG 在 bash 命令里做有上限的重试循环：
只有 RETRYABLE(3) 重试，MANUAL(1)/BLOCKING(4) 立即返回；Airflow 层统一 `retries=0`。
需要就绪信号时用 `PythonSensor(mode="reschedule")`：未就绪时每轮 poke 重新跑一次 `readiness`
（`ops.data_readiness` 是时间序列，旧信号不会自己变），5xx/网络错误继续等而不是立刻判死。
quality 的 BLOCKING 退出码会经运行依赖阻断下游 publish。

**回填触发**：

```bash
airflow dags trigger lakehouse_backfill \
  --conf '{"logical_date": "2026-11-01"}'
```

同一逻辑日只允许一次回填：服务端唯一约束 `(job, logical_date, run_kind, run_seq)`
对业务写入作业恒为一条（`run_seq=1`），重复提交返回已有运行，换日期才是新回填。
回填作业的 `--logical-date` 由服务端通过 `BATCH_LOGICAL_DATE` 注入；transform / quality 按日收窄，
显式传 `--days` 会与逻辑日冲突报错。若用 `bin/dev-batch.sh` 直接跑写入作业而不经过服务端，
不会产生管道租约，请先确认没有服务实例在调度（见 `../docs/gap/G02_BACKFILL_DESIGN.md` §5.6）。

## DolphinScheduler

1. 在 worker 组里准备同样的 `LAKEHOUSE_HOME` / `LAKE_*` 环境变量。
2. 新建「Shell」任务，脚本内容：

```bash
cd "$LAKEHOUSE_HOME"
./scheduler/dolphinscheduler/run_lake_job.sh ingest ${bizdate}
# 回填：
./scheduler/dolphinscheduler/run_lake_job.sh ingest 2026-11-01 backfill
```

3. 工作流 `lakehouse_daily`：`ingest → transform → quality` 串行；
   工作流 `lakehouse_maintain`：单独一个 `maintain` 任务，定时错开每日链；
   工作流 `lakehouse_inventory`：单独一个 `readiness-scan` 任务，每 6 小时一次（与 Airflow 的
   `lakehouse_inventory` 同义；**不要**并进每日链，库存是观测链路）。
   备份是独立的 shell 任务（见下方「备份窗口」），**不要**并进每日链，也不要在备份过程中跑写入作业。
4. 任务超时设成略大于 `--timeout`（默认 1800s），失败重试策略同上。

`run_lake_job.sh` 接收三个参数：`$1=作业名`，`$2=业务日期`，`$3=运行类型(daily/backfill)`；
没传日期时用 UTC 今天，没传类型时用 daily。

## crontab（最小例子）

```cron
0 0 * * * cd /opt/lakehouse && bin/scheduled-batch.sh --job readiness --wait >> logs/scheduler.log 2>&1
0 1 * * * cd /opt/lakehouse && bin/scheduled-batch.sh --job ingest   --wait >> logs/scheduler.log 2>&1
0 2 * * * cd /opt/lakehouse && bin/scheduled-batch.sh --job transform --wait >> logs/scheduler.log 2>&1
0 3 * * * cd /opt/lakehouse && bin/scheduled-batch.sh --job quality   --wait >> logs/scheduler.log 2>&1
0 4 * * 0 cd /opt/lakehouse && bin/scheduled-batch.sh --job maintain  --wait >> logs/scheduler.log 2>&1
0 */6 * * * cd /opt/lakehouse && bin/scheduled-batch.sh --job readiness-scan --wait --timeout 900 >> logs/scheduler.log 2>&1
# G03 冷备份：每日 05:00 全量（RPO 24h），先备份后清理；05:30 可选元数据高频点（15–60 min 一次）
0 5 * * * cd /opt/lakehouse && bin/backup.sh --scope full >> logs/backup.log 2>&1
# 清理类作业必须排在新鲜备份之后（--cleanup / --execute 带 --approval 过备份门；没备份会退出码 4）
30 5 * * 0 cd /opt/lakehouse && bin/dev-batch.sh --job maintain --cleanup --approval "$OPS_TICKET" >> logs/scheduler.log 2>&1
0 6 * * 0 cd /opt/lakehouse && bin/dev-batch.sh --job retention --execute --approval "$OPS_TICKET" >> logs/scheduler.log 2>&1
# G04 审计保留期清理：每周日 06:30，用维护账号（platform.audit-db.* / LAKE_AUDIT__DB_*），必带审批；默认 dry-run
30 6 * * 0 cd /opt/lakehouse && LAKE_AUDIT__DB_USER=lake_audit_maintenance \
  bin/dev-batch.sh --job audit-retention --execute --approval "$OPS_TICKET" >> logs/scheduler.log 2>&1
# 清理后校验审计链（断链退出码 4；因 audit.purged 记录边界，删前缀不会误报）
0 7 * * 0 cd /opt/lakehouse && bin/audit-verify.sh >> logs/scheduler.log 2>&1
```

> `audit-retention` 只跑在一处（不要服务侧与运维时各接一份），且**不与** 服务白名单重复：
> 它是 `cliOnly`、不进 `--job all`，服务页面只能看到灰按钮。密码不写进 crontab，
> 放 `/etc/lakehouse/audit.env` 或密钥注入（`source` 后再跑）。

**备份窗口**（G03_DESIGN §3.2.3 / [docs/BACKUP_RESTORE.md](../docs/BACKUP_RESTORE.md)）：
全量冷备份每天一次（`bin/backup.sh --scope full`，约数分钟，先暂停写入 → 检查无 `QUEUED`/`RUNNING` →
`pg_dump` → `s3 sync`（不带 `--delete`）→ sha256 → 原子发布）；元数据高频点
（`bin/backup.sh --scope metadata`，15–60 min 一次）是可选项，只备 Postgres 元数据点
（`metadata-<ts>/`，`metadata_id = <ts>`，没有 `batch`/`tables`/`metrics`）；它不能替代自带同批次元数据点的冷备份。
**先备份、后清理**：`maintain --cleanup` / `retention --execute` 都受新鲜备份门控，
备份失败（manifest 过期或未覆盖目标表）时它们会以退出码 4 被阻断，调度器应把这次失败当作「先修备份」的信号，
而不是绕过去。`bin/backup.sh` 自带暂停门，跑批窗口重叠时会直接失败，请让 cron 时间错开写入作业。
（文档 §5.2.1 给的是 `--no-wait` 版本：crontab 没有地方放退出码。这里重定向了日志、能看出结果，
所以用 `--wait`；没有日志落地的环境就换 `--no-wait`，别让 cron 邮件成为唯一线索。）

crontab 没有逻辑日期传参，幂等键按「执行当天」生成；若某天补跑历史数据，显式给 `--date`。
`readiness-scan` 一天 4 次，派生出来的键会是同一个（`lake-readiness-scan-<today>`），但它属于
「每次都新增一条运行记录」的巡检类，脚本实际不发键，不会被当成重放（见上面「一天能跑几次」）。

## 验证

```bash
# 1. 不联网，确认幂等键
bin/scheduled-batch.sh --job ingest --date 2026-11-22 --dry-run
bin/scheduled-batch.sh --job ingest --date 2026-11-22 --kind backfill --dry-run
# 1b. 库存扫描是 repeatable：dry-run 仍会打印派生键供核对，但 key_policy 说明实际不发
bin/scheduled-batch.sh --job readiness-scan --dry-run
# 2. 对已启动的 lake-service 真触发一次（服务要开批作业：local 模式）
bin/scheduled-batch.sh --job show --date 2026-11-22 --wait --timeout 120
# 3. 同一 (job,date,kind) 再跑一次：拿到的 runId 和上次相同，不会重复执行
# 4. 看运行记录
curl -u operator:operator http://localhost:8088/api/batch/runs?limit=5
# 5. 查就绪信号
curl -u operator:operator "http://localhost:8088/api/batch/readiness/ingest?date=2026-11-22"
```
