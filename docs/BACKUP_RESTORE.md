# 备份、恢复与容灾 runbook（G03 最小实现）

本文件是 G03_DESIGN §5.1「最小实现」的可执行 runbook：**每日一份冷备份 → 空环境能恢复 → 恢复后只读校验 → 清理类操作不会在没有备份时误删**。
设计取舍与背景见 [G03_DESIGN.md](gap/G03_DESIGN.md)，存储保留/生命周期见 [STORAGE.md](STORAGE.md)。

最小实现只覆盖三类恢复单元：**HMS 元数据库 / 服务状态库（同一 Postgres dump）**、**warehouse（湖表数据文件 + Iceberg metadata）**、**非密配置校验和**。
不做 HA、跨区复制、表级恢复、完整审批流和演练 CI；演练记录手工写入 `docs/drills/YYYY-MM-DD.md`。

---

## 1. 恢复目标（待业务 / 合规 / 运维签字）

| 恢复单元 | 备份方式 | 频率 | 建议 RPO | 建议 RTO | 产物 |
|---|---|---|---|---|---|
| HMS 元数据库 | `pg_dump -Fc`（一致性快照，不停 HMS） | 冷备每日 1 次；可选高频点 15–60 min | 24h（高频点可到 15–60 min） | ≤ 1h | `postgres/metastore.dump` / `metadata-<ts>/metastore.dump` |
| 服务状态库 `lake_batch` / `lake_audit` | 与 HMS 同实例时同一个 dump | 同上 | 24h（高频点 15–60 min） | ≤ 1h | 同上 |
| warehouse 湖表 + `ops.*` | 对象同步（`s3 sync`/`cp -a`，不带 `--delete`）+ 全量 manifest | 每日 1 次冷备 | 24h | ≤ 4h | `warehouse/` + `manifest.json` |
| 配置（非密） | Git + `config/checksums.txt` 校验和 | 随变更 | 变更即达 | ≤ 30 min | `config/checksums.txt` |
| 密钥 | **不进备份**，由 Vault/KMS 版本化 | 随密钥轮换 | — | — | 仅引用 |

**默认口径**：只支持**同批次冷备份**恢复——`metadata.metadata_id == metadata.batch == backup_id` 且 `metadata.dump` 指向本目录的 `postgres/metastore.dump`。
跨批次组合（例如热点元数据配旧 warehouse）在最小实现里**直接拒绝（退出码 4）**，需要完整版 `--allow-cross-batch --reason` 能力时再按 G03_DESIGN §3.2.6 扩展。
「元数据 15–60 min」的 RPO 只能由 §5 的高频元数据点撑起来，冷备份的 24h 顶不上。

签字版可另存 `docs/BACKUP_SLA.md`；本表是模板与当前实现口径。

---

## 2. 备份产物与 manifest

冷备份（`--scope full`）：

```
<backup-target>/
  latest.json                              # 最近一次完整冷备的 manifest 指针（原子写）
  <backup_id>/                             # backup_id = UTC YYYYMMDDTHHMMSSZ（与 started_ms 同源）
    manifest.json
    postgres/metastore.dump                # 本批次同批元数据点
    warehouse/                             # 与源 warehouse 同路径结构（不带 --delete）
    config/checksums.txt
```

高频元数据点（`--scope metadata`，不暂停、不碰 warehouse）：

```
<backup-target>/
  latest-metadata.json                     # metadata_id / dump / sha256 / hms_schema_version / started_ms / finished_ms
  metadata-<ts>/
    metastore.dump
    SHA256SUMS
```

`manifest.json` 关键字段（与 `bin/backup-manifest.py` 生成、`BackupManifest` 校验一致）：

- `backup_id` / `started_ms` / `finished_ms`：`backup_id` 必须等于 `UTC(started_ms)` 的 `YYYYMMDDTHHMMSSZ`；
- `catalog`：`type` / `name` / `database` / `uri`；`warehouse_uri`；`versions`；
- `postgres` / `metadata`：`dump`、`sha256`（两处必须相等）、`server_version`、`hms_schema_version`；冷备的 `metadata.metadata_id`/`batch` 等于 `backup_id`，`source=cold`；
- `tables[]`：三段式 `catalog.database.table`，每项含 `metadata_location`、`snapshot_id`、`row_count`、`partition_count`、`schema_hash`；
  空表还没有快照时 `snapshot_id=-1`，`restore-verify` 要求恢复后的表同样**没有**快照；`metadata_location` 必须在备份的 `warehouse/` 里存在；
- `metrics[]`：口径期望，最小实现至少保留 `gmv`（`sql_id=semantic:gmv`，`expected` 是备份时用语义层口径算出的值，`tolerance` 默认 0）；
- `retention`：`until`、`legal_hold`（`true` 时禁止 `retention --execute`）。

schema_hash 规范化：按列顺序拼 `name:canonical_type`，用 `\n` 连接（无尾换行），取 sha256 小写十六进制。`canonical_type` 规则见 `bin/backup-manifest.py::canonical_type` 与 `RestoreVerifyJob.canonicalType`（两者必须逐条一致，改一处必须同步另一处并跑 `RestoreVerifyJobTest`）。

---

## 3. 配置

模板：[conf/platform.restore.properties.example](../conf/platform.restore.properties.example)（复制为 `conf/platform.restore.properties` 使用；实际文件已被 `.gitignore` 忽略）。
主环境配置示例见 [conf/platform.properties.example](../conf/platform.properties.example)。

关键配置键：

```properties
# 备份 / 恢复目标
platform.backup.target-uri=file:///var/backups/lake      # 本地路径 / file:// / s3:// / s3a://
platform.backup.manifest-uri=s3a://lake-backup/prod/latest.json
platform.backup.env=prod
platform.backup.max-age-minutes=1440                     # 新鲜度门阈值，建议 = RPO
platform.backup.require-for=maintain,retention           # 哪些作业需要备份门
platform.backup.allow-force=false                        # --force 仅 break-glass，生产关闭
platform.restore.target=/tmp/lake-restore

# Postgres（备份与恢复可分别覆盖）
platform.backup.pg.host=localhost
platform.backup.pg.port=5432
platform.backup.pg.db=metastore
platform.backup.pg.user=hive
# 口令用环境变量 PGPASSWORD，不写进仓库；示例文件里的占位值仅用于本地演练

# 恢复环境只读
# lake-service 不读本文件里的 lake.*；用环境变量注入：
#   LAKE_CONF_FILE=conf/platform.restore.properties LAKE_BATCH_ENABLED=false bin/lake-service.sh start

# 表维护/保留
platform.maintain.snapshot-retention-days=7
platform.maintain.retain-last=10
platform.maintain.orphan-retention-hours=240             # 必须 >= snapshot-retention-days*24+24（7 天至少 192h）
```

备份机运行时只依赖：`bash`、`pg_dump` / `pg_restore` / `psql`、S3 客户端（`aws`）、`sha256sum`、`python3`。
**不依赖 JDK / Maven / Spark / `bin/dev-batch.sh`**；manifest 由 `bin/backup-manifest.py` 走 Trino HTTP 生成。
`pg_dump` 主版本必须 ≥ 服务端主版本；跨大版本恢复先在同版本 Postgres 验证。

---

## 4. 冷备份流程

### 4.1 预演与执行

```bash
# 预演（不连服务、不写文件）
bin/backup.sh --scope full --dry-run

# 真正执行（生产建议先暂停调度器写入 / 服务提交）
bin/backup.sh --scope full --conf conf/platform.properties
# 可选：指定目标、环境或 backup_id
bin/backup.sh --scope full --target file:///var/backups/lake --env prod
```

`bin/backup.sh` 的顺序（失败即退出，不发布残缺 manifest）：

1. **预检与备份锁**：目标目录不存在同名 `backup_id/` 才允许；`mkdir` 锁目录防并发（含 host/pid/started 信息），退出时清理未发布 staging。
2. **暂停写入**：调度器暂停日更 DAG；`LAKE_BATCH_ENABLED=false` 或停止服务提交。只暂停写入、不停止查询。
3. **暂停生效门（G1）**：
   ```sql
   SELECT count(*) FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING');
   ```
   必须为 0；非 0 打印明细并中止（不要「边跑边备」，否则 manifest 与快照对不上）。
4. **复制 warehouse**：`s3 sync` 或 `cp -a`，**不带 `--delete`**（备份桶只增不删）。
5. **`pg_dump -Fc --no-owner --no-privileges`**：写入 `postgres/metastore.dump`，生成 sha256，`pg_restore --list` 可用性自检，记录 `SHOW server_version` 与 `VERSION.SCHEMA_VERSION`。
6. **配置校验和**：只记录非密文件 sha256 与 `repo_commit`，不复制密钥。
7. **生成 manifest**：`python3 bin/backup-manifest.py` 查 Trino 的 snapshot / 行数 / 分区数 / schema_hash / gmv，写 `metadata` 段（`metadata_id == batch == backup_id`）与 `metrics` 段。
8. **轻量校验与原子发布**：断言 `backup_id`、批次绑定、dump sha256、tables/metrics 非空；staging 完整后 `mv` 到 `<backup_id>/`（远端先 sync 数据、最后写 `manifest.json` 与 `latest.json`）。
9. 解除暂停，记录备份完成；建议把 Prometheus 文本指标写到 node_exporter textfile / Pushgateway（最后成功时间、耗时、字节数）。

### 4.2 高频元数据点（可选，支撑元数据 15–60 min RPO）

```bash
# 每 15/30/60 分钟跑一次（cron / systemd timer / 备份服务）
bin/backup.sh --scope metadata --conf conf/platform.properties
# 或显式指定 id（UTC basic 时间戳），与冷备 --backup-id 互斥
bin/backup.sh --scope metadata --metadata-id "$(date -u +%Y%m%dT%H%M%SZ)"
```

- 不暂停、不碰 warehouse，只做 Postgres dump + sha256 + `pg_restore --list` 自检，发布到 `<target>/metadata-<ts>/` 与 `<target>/latest-metadata.json`。
- 热点只支撑**元数据单点恢复**（warehouse 未丢、catalog 挂了）或经批准的跨批次组合（最小实现禁止）；它没有 `tables`/`metrics`/`batch`，**不能**用于全量恢复验收。
- 热点不替代冷备份：对象侧丢了只能靠冷备份。

---

## 5. 恢复流程（空环境）

目标：**空环境 + 同批次冷备份 → 可查询、可校验的只读服务**。优先恢复到新环境，验证通过后再切流量；原环境保留现场。

### 5.1 准备隔离环境

1. 准备同版本 Postgres / HMS / MinIO(或 S3) / Trino / Spark / lake-service；对照 manifest 的 `versions` 与 `catalog`。
2. **HMS 自动升级陷阱**：`infra/hive/entrypoint.sh` 在 `IS_RESUME != true` 且 schema 已存在时会无条件执行 `-upgradeSchema`，不可回退。恢复旧备份必须二选一：
   - 用与 manifest `versions` 同版本的 HMS 镜像（推荐）；
   - 或显式 `IS_RESUME=true` 启动跳过 schematool。
   **不要**跑 `schematool -initSchema`。
3. 复制配置模板：`cp conf/platform.restore.properties.example conf/platform.restore.properties`，按恢复环境改 `platform.warehouse`、`platform.restore.target`、`platform.trino.*`、`platform.backup.pg.*` / `platform.restore.pg.*`。
4. 若备份在对象存储，先同步到本地可读目录（`bin/restore.sh` 最小实现只读本地备份目录、只回拷到本地空目录）。

### 5.2 恢复命令

```bash
# 先预演：校验 manifest / sha256、打印恢复计划（不写任何东西）
bin/restore.sh --backup <backup_id> --backup-root /var/backups/lake \
  --target /tmp/lake-restore --dry-run

# 确认执行
bin/restore.sh --backup <backup_id> --backup-root /var/backups/lake \
  --target /tmp/lake-restore --confirm --conf conf/platform.restore.properties

# 可选：恢复后以只读模式启动 lake-service 并体检 /actuator/health 与 /api/batch/runs
bin/restore.sh ... --confirm --start-service --port 8088
```

没有 `--confirm` 时脚本只给提示并以 2 退出，不做任何改动。若 `metadata.metadata_id` / `metadata.batch` 不等于 `backup_id` 或 dump 指向别处，脚本直接拒绝（「跨批次组合未授权」）。

`bin/restore.sh` 执行的步骤：

1. 校验 manifest：`--backup` 与 manifest 的 `backup_id` 一致、同批次、dump/sha256 与实际文件一致、`tables`/`metrics` 非空；
2. 校验目标 warehouse 为空，回拷 `<backup>/warehouse/` → `<target>/warehouse/`；
3. 目标库不存在时尝试 `CREATE DATABASE`，随后 `pg_restore --no-owner --no-privileges --clean --if-exists --exit-on-error`；
4. 执行 `lake-service/src/main/resources/sql/state/60_restore_reset.sql`（渲染 `${now_ms}`）重置临时状态：
   - `RUNNING → ABORTED + recoverable='Y'`（`updated_ms`/`heartbeat_ms` 刷 now，保证还在 360 分钟对账窗口内）；
   - `QUEUED → ABORTED + recoverable=NULL`（从未执行，与取消排队一致）；
   - 清空 `server_locks` / `query_leases` / `query_windows` / `query_counters` / `query_events`，`batch_counters.used=0`，释放 `batch_pipeline_locks`；
   - 保留 `idempotency`、`batch_log_lines`、`audit.query_text`、`batch_runs`（只 UPDATE 不删）；
5. 写 `<target>/restore-report.txt`；**到此结束，不启动 Spark**（`restore-verify` 由下一步单独触发）。

### 5.3 只读启动与体检

```bash
LAKE_CONF_FILE=conf/platform.restore.properties LAKE_BATCH_ENABLED=false PORT=8088 \
  bin/lake-service.sh start

curl -u operator:operator http://localhost:8088/actuator/health
curl -u operator:operator -X POST -H 'Content-Type: application/json' \
  -d '{"limit":5}' http://localhost:8088/api/batch/runs
```

- `lake.batch.enabled=false` 只关闭 `BatchJobService.submit()`（提交返回 403）；心跳/对账定时器仍会跑。恢复后步骤 4 标的 `recoverable='Y'` 里，**湖表有终态的那些**会被自动对账采纳（`ADOPT_TERMINAL` 清成 `NULL`）。
- 先让对账至少跑一轮再校验/放开提交；`SELECT COUNT(*) FROM lake_batch.batch_runs WHERE recoverable='Y'` 应只剩真正中断、湖表无终态的那些（或还没轮到，`recoverable-batch` 默认 50）。

### 5.4 只读校验（切流量前必须通过）

```bash
# 同批次恢复的全量验收：snapshot / 行数 / 分区数 / schema_hash / metrics（至少 gmv）
bin/dev-batch.sh --job restore-verify \
  --manifest /var/backups/lake/<backup_id>/manifest.json \
  --conf conf/platform.restore.properties

# 辅助巡检
bin/dev-batch.sh --job show --conf conf/platform.restore.properties
bin/dev-batch.sh --job verify-sql --sql-file sql/adhoc/01_daily_revenue.sql \
  --conf conf/platform.restore.properties
```

`restore-verify` 是只读作业（`RunSemantics.READ_ONLY`，不取管道锁、不进 `--job all`）：

- 退出码 0：全部一致；退出码 4（`BlockingJobException`）：manifest 不完整、跨批次未授权、表不存在、snapshot/行数/分区数/schema_hash 不一致或 metrics 超差；
- 恢复后允许的作业白名单是 `READ_ONLY` + `AUDIT_WRITE`（`show` / `verify-sql` / `restore-verify` / `readiness` / `quality`）；**禁止**先跑 `init`（会把缺表建空表掩盖恢复不完整）、`all`、`maintain`、`retention --execute`；
- 禁止顺序：先 init 再校验、先 maintain 再校验、带 QUEUED/RUNNING 启动、先放开提交再对账、先切流量再校验。

### 5.5 对账、重跑与切流量

1. 用 `ops.batch_runs` 归档对账状态库；重跑 `readiness` / `readiness-scan`、`quality`（旧 `ops.data_readiness` / `ops.dq_results` 可能代表灾难前状态）。
2. 校验通过后再切 DNS/LB、恢复调度器；观察一个调度周期。
3. 记录 RTO（到校验通过为止）与 RPO（备份点 → 事故发生点）；保存 manifest、恢复日志、`restore-report.txt`、校验输出、异常清单。
4. 原环境确认无取证价值后再清理。

---

## 6. 最小防护（破坏性操作门）

| 操作 | 要求 | 拒绝表现 |
|---|---|---|
| `retention --execute` | `--approval <ticket>` + 新鲜备份门（manifest 覆盖 bronze/silver/gold/`ops.data_readiness`，`finished_ms` 在 `max-age-minutes` 内，`legal_hold=false`） | `BlockingJobException`，退出码 4 |
| `maintain --cleanup` | `--approval <ticket>` + 新鲜备份门（覆盖 bronze/silver/gold）+ 保留参数校验 | `BlockingJobException`，退出码 4 |
| `maintain`（无参数 / `--compact`） | 只做安全压缩（`rewrite_data_files` + `rewrite_manifests`），不需要审批/备份门；`--job all` 默认走这条 | — |
| `bin/stack.sh clean` / `bin/infra.sh clean` | 必须显式 `--yes`；`LAKE_ENV=prod` 禁用 | 不带 `--yes` 以 2 退出，不删卷 |
| `bin/storage-lifecycle.sh` | 拒绝 `warehouse/` 的按天 `Expiration`（见 `STORAGE.md`） | fail fast |

备份门配置与 `--force`：

```properties
platform.backup.manifest-uri=s3a://lake-backup/prod/latest.json
platform.backup.max-age-minutes=1440
platform.backup.require-for=maintain,retention
platform.backup.allow-force=false
```

- manifest 不存在 / 解析失败 / 缺 `finished_ms` / 过期 / 未覆盖目标表 → 拒绝，脚本/作业打印原因后退出码 4；
- `--force --reason <ticket>` 只用于 break-glass：必须 `platform.backup.allow-force=true` 且写 `AUDIT event=backup.gate.force`；审批号 `--approval` 仍然必填并写进 `ops.retention_audit.detail` 与结构化日志；
- `maintain --cleanup` / `retention --execute` 参数非法（如 `orphan-retention-hours < snapshot-retention-days*24+24`，7 天窗口至少 192h，示例用 240）直接退出码 4，不进入 Spark 清理。

示例：

```bash
# 预期失败（退出码 4）：没有审批 / 没有新鲜备份
bin/dev-batch.sh --job maintain --cleanup --conf conf/platform.fixture.properties
bin/dev-batch.sh --job retention --execute --conf conf/platform.fixture.properties

# 正常清理：先完成一份新鲜冷备份，再带审批号执行
bin/backup.sh --scope full --conf conf/platform.properties
bin/dev-batch.sh --job retention --execute --approval OPS-1234 --conf conf/platform.properties
bin/dev-batch.sh --job maintain --cleanup --approval OPS-1234 --conf conf/platform.properties

# 清理数据卷：不带 --yes 不执行
bin/stack.sh clean            # 只打印警告并以 2 退出
bin/stack.sh clean --yes      # 确认删除（生产禁用）
```

---

## 7. 验收清单（最小实现）

- [ ] `bin/backup.sh --scope full --dry-run` 打印完整计划；实际执行后目标目录出现完整 `backup_id/`，`manifest.json` 可解析且 `tables`/`metrics` 非空；
- [ ] `manifest.json` 满足 `backup_id == UTC(started_ms)`、`metadata.metadata_id == metadata.batch == backup_id`、`metadata.sha256 == postgres.sha256`；
- [ ] `--scope metadata` 可在无 JDK 主机跑通，产出 `metadata-<ts>/` 与 `latest-metadata.json`；
- [ ] 空环境执行 `bin/restore.sh ... --confirm` 后服务可只读启动、`/actuator/health` 正常、`/api/batch/runs` 可查；
- [ ] 重置后 `SELECT COUNT(*) FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING')` 为 0；`RUNNING` 原行是 `ABORTED + recoverable='Y'` 且 `updated_ms` 为重置时刻；`QUEUED` 原行 `recoverable IS NULL`；`EPHEMERAL` 七张表归零、保留表未动；
- [ ] `restore-verify` 一致退出 0，不一致/跨批次/超差退出 4；
- [ ] 没有 `--approval` 或没有新鲜备份时 `retention --execute` / `maintain --cleanup` 退出码 4；
- [ ] `bin/stack.sh clean` / `bin/infra.sh clean` 不带 `--yes` 不执行；
- [ ] 每次手工演练留一份 `docs/drills/YYYY-MM-DD.md`（实测 RTO/RPO、校验结果、异常项）。

演练记录模板（放 `docs/drills/YYYY-MM-DD.md`）：

```markdown
# 恢复演练 YYYY-MM-DD

- backup_id / metadata_id：
- 恢复目标环境（隔离目录 / Postgres / Trino）：
- 备份完成时刻 / 事故发生时刻（模拟）：RPO 实测 = __
- 恢复开始 / 服务可用 / `restore-verify` 通过时刻：RTO 实测 = __
- `restore-verify` 结果（tables / metrics / 退出码）：
- `show` / `verify-sql` / `quality` 结果：
- 异常与整改项：
```

---

## 8. 排错

| 现象 | 排查 |
|---|---|
| `backup.sh`: 暂停门失败 | 查 `lake_batch.batch_runs` 是否有 `QUEUED/RUNNING`；等终态或先 abort，不要边跑边备 |
| `backup.sh`: 已有备份在运行 | 看备份锁目录（本地 `<target>/.backup-lock`，远端 `logs/backup-locks/<env>.lock`）里的 `owner`，确认无进程后清理 |
| `manifest.json` 校验失败 | 用 `python3 -m json.tool <manifest>` 看结构；检查 `backup_id` 与 `started_ms` 是否同源、`metadata.sha256` 与 `postgres.sha256` 是否一致 |
| `restore.sh --confirm` 拒绝覆盖 | 目标 `<target>/warehouse` 非空；换一个空目录（恢复优先新环境，不覆盖原现场） |
| 恢复后服务起不来 / 健康 DOWN | 看 `logs/lake-service.out`；确认 `platform.restore.properties` 里 warehouse/Trino/Postgres 指向恢复环境，且 `LAKE_CONF_FILE` 已注入 |
| `restore-verify` 报 `schema_hash 不一致` | 恢复环境表结构与 manifest 不一致（可能跑过 `init`/`evolve`）；核对两侧 `canonical_type` 规则与列序 |
| `restore-verify` 报 `metric 超差` | 表数据可读但口径不一致：确认恢复的是同批次冷备份，检查是否有写入/重跑污染 |
| `retention --execute` / `maintain --cleanup` 报退出码 4 | 是否带 `--approval`；`platform.backup.manifest-uri` 是否配置且 `finished_ms` 未过期；manifest `tables` 是否覆盖全部目标表；manifest 是否 `legal_hold=true` |

---

## 9. 代码锚点

- 备份/恢复脚本：`bin/backup.sh`、`bin/backup-manifest.py`、`bin/restore.sh`
- 恢复校验：`spark-batch/.../job/RestoreVerifyJob.java`、`BackupManifest.java`
- 破坏性门控：`spark-batch/.../BackupFreshnessGuard.java`、`job/MaintainJob.java`、`job/RetentionJob.java`
- 状态重置：`lake-service/src/main/resources/sql/state/60_restore_reset.sql`、`StateDbTables.EPHEMERAL`、`RestoreResetSqlTest`
- 配置模板：`conf/platform.restore.properties.example`、`conf/platform.properties.example`
- 清理二次确认：`bin/stack.sh clean --yes`、`bin/infra.sh clean --yes`
