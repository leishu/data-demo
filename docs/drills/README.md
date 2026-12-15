# docs/drills — 恢复演练记录

每次从冷备份恢复到隔离环境后在这里留一份 `YYYY-MM-DD.md`（**记录入库、备份产物不入库**）。
模板与完整步骤见 [docs/BACKUP_RESTORE.md §7](../BACKUP_RESTORE.md#7-验收清单与演练记录)。

最低要求（G03_DESIGN §3.2.7 / §5.1）：

- 备份信息：`backup_id` / `env` / `manifest` 路径 / `tables` 数量 / `gmv` 期望值
- 演练环境：隔离目录与目标 PostgreSQL 库（**禁止**覆盖生产/共享环境）
- 时间线：备份开始、恢复开始、服务可用、`restore-verify` 通过（据此算实测 RPO / RTO）
- 校验结果：`restore-verify` 退出码（0 通过 / 4 不一致）、失败项明细
- 发现的问题与后续 issue，以及下一次演练日期

> `bin/stack.sh clean` / `bin/infra.sh clean` 删数据卷不是恢复手段；演练记录里不能把它写成恢复步骤。
