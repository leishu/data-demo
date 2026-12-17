# bin/ — 项目便捷脚本

本目录是项目的操作入口。完整操作手册（跑第一步、接集群、排错）在 [README.md](../README.md)。
AI 助手改代码后需要重跑的命令见 [AGENTS.md「修改前的校验思路」](../AGENTS.md#6-修改前的校验思路最小可粘性)。

| 脚本 | 作用 | 典型用法 |
|---|---|---|
| `build.sh` | 全量构建（含测试）+ 预生成批处理/即席查询运行时 classpath | `bin/build.sh`；只构建一个模块 `bin/build.sh -pl spark-batch -am` |
| `test.sh` | 单模块跑测试（**自动补 `-am`**，`-Dtest=<类>` 时再补 `-Dsurefire.failIfNoSpecifiedTests=false`） | `bin/test.sh -pl platform-common`；`bin/test.sh -pl lake-service -Dtest=BatchJobServiceTest` |
| `dev-batch.sh` | 一键批作业（`java -cp`，依赖 build.sh 已生成 classpath） | 本地夹具：`bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties` + `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties`；真实源：`--job all --ingest-source s3a://lake/landing/orders` |
| `lake-service.sh` | 服务层打包/启动（JDK 21，默认 8088） | `bin/lake-service.sh build && bin/lake-service.sh start` |
| `smoke.sh` | 端到端冒烟（健康/鉴权/配置/查询/SSE/指标……） | `bin/smoke.sh` |
| `security-smoke.sh` | 安全冒烟（G04）：认证头契约 / 可信代理 / 角色允许列表 / 审计分页与链校验权限 | `bin/security-smoke.sh`；external 模式加 `SMOKE_SHARED_SECRET=<secret>`（可选 `SMOKE_TRUSTED_PROXY=1` 验 forwarded 归因、`SMOKE_RATE_LIMIT=1` 验错密钥 429，后者放最后会锁本机出口一个窗口） |
| `audit-verify.sh` | 审计哈希链校验（调 `GET /api/audit/verify`，需 AUDITOR；自动识别 local/external）：断链退出码 4 并打印断点 seq | `bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16`；external 加 `AUDIT_SHARED_SECRET=<secret> AUDIT_USER=auditor` |
| `audit-append-only-check.sh` | 审计只追加验收（G04.7）：以 `lake_audit_app` 验 `lake_audit.events` 只能 INSERT/SELECT，改历史被数据库拒绝；需先 `bin/infra.sh audit-roles` | `bin/infra.sh audit-roles && bin/audit-append-only-check.sh`（不通过退出 4） |
| `stack.sh` | 全栈模式（Docker infra + Trino + 服务容器） | `bin/stack.sh up` / `up --monitoring` / `smoke` / `batch --job all` / `down` / `clean --yes`（清数据卷必须显式 `--yes`，`LAKE_ENV=prod` 禁用） |
| `backup.sh` | G03 冷备份：暂停门（无 QUEUED/RUNNING）→ manifest → `pg_dump` → `s3 sync`（不带 `--delete`）→ sha256 → 原子发布 | `bin/backup.sh --scope full --dry-run`；`bin/backup.sh --scope metadata --dry-run`；`bin/backup.sh --scope full --target file:///tmp/lake-backup` |
| `restore.sh` | G03 恢复：只支持同批次冷备份，`pg_restore` + 对象回拷 + 状态重置 SQL + 只读启动 | `bin/restore.sh --backup <backup_id> --backup-root /tmp/lake-backup --target /tmp/lake-restore --confirm` |
| `backup-manifest.py` | 生成备份 manifest（被 `backup.sh` 调用；schema hash 规范化与 `RestoreVerifyJob` 逐字节对齐，只读 Trino 元数据） | `python3 bin/backup-manifest.py --help` |
| `infra.sh` | 起/停/诊断基础设施（Postgres + MinIO + HMS；Trino 按需）；`audit-roles` 建审计只追加角色 | `bin/infra.sh up trino`；`bin/infra.sh doctor`（端口/HTTP 自检）；`bin/infra.sh audit-roles` |
| `trino-query.sh` | 即席查询 CLI（`${var}` 占位符由 platform-common 替换） | `bin/trino-query.sh --list`；`--sql "select ..." --stats`；`--sql-file ... --params snapshot_id=123` |
| `init-views.sh` | 在 Trino 侧建/刷新脱敏视图（模板来自 platform-common） | `bin/init-views.sh --print-only`；`bin/init-views.sh --user etl`（security profile 需有 OWNERSHIP 的账号） |
| `submit-batch.sh` | 集群模式提交批作业（`spark-submit --packages` 拉 Iceberg runtime） | `SPARK_MASTER=yarn bin/submit-batch.sh --job all --catalog-type hive --warehouse s3a://lake/warehouse` |
| `scheduled-batch.sh` | 外部调度接入（业务写入作业以 `(job, 逻辑日期)` 为幂等键；只读/审计作业每次都是新运行） | 给 Airflow/DolphinScheduler 等调度器调用 |
| `storage-lifecycle.sh` | 配置了 bucket lifecycle 模板 | `bin/storage-lifecycle.sh` |
| `install-docker.sh` | 一次性安装 Docker Engine + Compose v2 | `bash bin/install-docker.sh` |
| `build-ui.sh` | 前端构建（Vite → `lake-service/src/main/resources/static/ui/`，随 jar 打包） | `bin/build-ui.sh`；或 `npm --prefix lake-ui run dev` 开发模式 |
| `load-test.sh` | 可选压测：分片配额直连 Postgres / 查询入口 HTTP（Python 标准库） | `bin/load-test.sh quota 32 300 64 16`；`bin/load-test.sh http 96 5`；资源在 `bin/load-test/`，用法 `bin/load-test.sh help` |

**危险参数**：`bin/stack.sh clean` / `bin/infra.sh clean` 清数据卷必须显式 `--yes`（缺了直接 `exit 2`，`LAKE_ENV=prod` 直接拒绝）；`bin/audit-verify.sh` 断链退出码 4（与 G03 阻断语义一致），**不会**自动修链；`bin/audit-append-only-check.sh` 只做 WHERE 命中 0 行的权限尝试（无副作用），不通过退出 4；`bin/restore.sh` 写目标环境必须带 `--confirm`（否则 `exit 2`）；`--job maintain --cleanup` 与 `--job retention --execute` 必须带 `--approval <ticket>` 且通过新鲜备份门，不通过退出码 4；`--job audit-retention --execute` 同样必须带 `--approval`。恢复目标与演练步骤见 [docs/BACKUP_RESTORE.md](../docs/BACKUP_RESTORE.md)。

**审计保留期清理**（G04）：`bin/dev-batch.sh --job audit-retention` 是唯一合法的删审计事件路径，默认 dry-run 只统计；`--execute --approval <ticket>` 才真删，用独立维护账号（`platform.audit-db.*` / `LAKE_AUDIT__DB_URL` / `LAKE_AUDIT__DB_USER` / `LAKE_AUDIT__DB_PASSWORD`，需先 `bin/infra.sh audit-roles`），按 `--retention-days`（默认 180 / `platform.audit.event-retention-days`）分批删 `legal_hold=false` 的旧事件，每批在同一事务里先写 `audit.purged` 证据行（记录被删区间的 `seq`/`hash`）再删，`legal_hold=true` 永不删（所在链整链暂缓清理以保证链连续，`audit.purged` 证据行自身不被后续清理删除）；删掉链前缀后 `bin/audit-verify.sh` 靠这条证据对齐。

**命令行直跑的日志**：`dev-batch.sh` 会自动编 run_id（尊重 `--run-id`），用 `tee` 把 stdout 同时写到终端和 `logs/batch/<runId>.log`，并通过 `BATCH_RUN_ID` / `BATCH_RUN_LOG` 传给 BatchApp。因此 `ops.batch_runs.log_file` 有值，控制台「日志尾部」可从该文件回放；日志目录可用 `LAKE_BATCH_LOG_DIR` 覆盖。`--run-id` / `BATCH_RUN_ID` 必须匹配 `[A-Za-z0-9][A-Za-z0-9_-]{0,127}`，否则脚本以 2 退出——它会拼进文件名，不能让 `../` 穿越。服务触发的作业由执行器接管日志与 run_id，脚本不会重复接管。注意共享表 `lake_batch.batch_log_lines` 仍只由服务执行器写入，CLI 直跑的日志跨实例不可见。

## AI 助手常用排查

| 现象/改动 | 应对命令 |
|---|---|
| 改了 Java 规则/工具 | `bin/test.sh -pl <模块>`（自动补 `-am`，不吃 `~/.m2` 里的旧快照）；改 `platform-common` 顺带 `bin/dev-batch.sh --job all` 再跑一轮 |
| 单模块测试报「找不到新增的类/方法」 | 八成是漏了 `-am`：用 `bin/test.sh -pl <模块>` 重跑；手工敲则 `mvn -pl <模块> -am test` |
| 运行报 `NoClassDefFoundError` | 先跑 `bin/build.sh` 确认 classpath 已生成 |
| 跑批报错/卡 | `bin/dev-batch.sh --job all --conf conf/platform.fixture.properties` 逐 job 归位：`init → ingest → transform → quality → maintain → show`；先看 `ingest` 的外部落地目录与 schema 契约 |
| 想看三层表/数据 | `bin/dev-batch.sh --job show`（同时打印四张 `ops` 元数据表行数）；`bin/trino-query.sh --list` 查表清单 |
| 语义层/审计异常 | `curl -u operator:operator http://localhost:8088/api/config` |
| 怀疑查询被拒 | `curl -u viewer:viewer -H 'Content-Type: application/json' -d '{"sql":"update t set x=1"}' http://localhost:8088/api/query` 应报只读拦截；注意 `bin/trino-query.sh` 直连 Trino，不经过 SqlGuard |
| 脱敏视图没建出来 | 先看服务日志的「脱敏视图仍未就绪」：Trino / 基础表晚就绪会后台退避补建，起来后采样自愈；一直失败再用 `bin/init-views.sh --print-only` 查渲染 SQL，安全 profile 下用 `--user etl` |
| 怀疑并发/配额瓶颈 | `bin/load-test.sh quota 64 200 64 16`（第 4 个参数换 4/32 对比池大小）；`bin/load-test.sh http 96 5` 看 429 是否卡在 `acquire-timeout-ms`。**quota 模式默认清空配额表，别在共享状态库上跑** |
