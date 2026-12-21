-- G04.7 审计 append-only 的数据库侧授权（docs/G04_DESIGN.md §3.7.2）。
--
-- 由**迁移 / DBA 账号**执行（表 owner 与迁移账号分离），应用账号 lake-service 用 lake_audit_app 连库：
--   GRANT USAGE  ON SCHEMA lake_audit TO lake_audit_app;
--   GRANT INSERT, SELECT ON lake_audit.events TO lake_audit_app;
--   REVOKE UPDATE, DELETE, TRUNCATE ON lake_audit.events FROM lake_audit_app;
--   REVOKE CREATE ON SCHEMA lake_audit FROM lake_audit_app;
--
-- 关键语义：
--   * append-only 是**权限问题**，不是代码问题：应用账号没有 UPDATE / DELETE，改历史必须用 DBA 账号；
--   * lake_audit.query_text 是既有原文保险箱，hold 接口要 UPDATE，清理要 DELETE，保持现状；
--   * lake_audit.events.legal_hold 由合规用独立账号 / 工单设置，应用账号无 UPDATE（服务不提供该接口）；
--   * 到期清理（AuditRetentionJob）用独立维护账号，只有它才有 DELETE；
--   * 本地 demo 的 application.yml 里 state.user=hive 是超级用户，**不能**用来验证 UPDATE/DELETE 被拒；
--     要在 CI 或预发起一个配了本脚本的 Postgres profile 才能算验收（见 §6 第 5 步）。
--
-- 用法（本地验证，一条命令）：
--   bin/infra.sh audit-roles          # 在 docker Postgres 里跑本脚本（建角色 + 授权/回收，密码从环境注入）
--   bin/audit-append-only-check.sh    # 以 lake_audit_app 逐项验收（改历史必须被拒；不通过退出 4）
--
-- 直接 psql 也可以（表必须已存在；由服务启动或迁移账号建）：
--   psql -h localhost -U hive -d metastore -f infra/postgres/audit_roles.sql
-- 服务切到该账号：lake.audit.db.{url,user,password} + lake.audit.auto-ddl=false
-- （或环境变量 LAKE_AUDIT_DB_URL / LAKE_AUDIT_DB_USER / LAKE_AUDIT_DB_PASSWORD / LAKE_AUDIT_AUTO_DDL）
-- 清理作业（spark-batch audit-retention）用维护账号：platform.audit-db.{url,user,password}
-- （或环境变量 LAKE_AUDIT__DB_URL / LAKE_AUDIT__DB_USER / LAKE_AUDIT__DB_PASSWORD）

-- 建表 / 建索引由迁移账号执行（service 启动前先跑 lake-service/src/main/resources/sql/state/51_*.sql 与 52_*.sql）
-- 应用账号：只能追加与读
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lake_audit_app') THEN
    CREATE ROLE lake_audit_app LOGIN PASSWORD 'change-me-in-secret-store';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lake_audit_maintenance') THEN
    CREATE ROLE lake_audit_maintenance LOGIN PASSWORD 'change-me-in-secret-store';
  END IF;
END
$$;

GRANT USAGE ON SCHEMA lake_audit TO lake_audit_app;
GRANT INSERT, SELECT ON lake_audit.events TO lake_audit_app;
REVOKE UPDATE, DELETE, TRUNCATE ON lake_audit.events FROM lake_audit_app;
REVOKE CREATE ON SCHEMA lake_audit FROM lake_audit_app;

-- 原文保险箱保持现状（hold 要 UPDATE，清理要 DELETE）。
-- query_text 只在 lake.audit.sql-capture-enabled=true 时才建（默认关闭），表不存在时跳过，
-- 否则全新库上跑本脚本会因 relation "lake_audit.query_text" does not exist 中断。
DO $$
BEGIN
  IF to_regclass('lake_audit.query_text') IS NOT NULL THEN
    GRANT INSERT, SELECT, UPDATE ON lake_audit.query_text TO lake_audit_app;
  END IF;
END
$$;

-- 维护账号：清理过期事件（AuditRetentionJob）要 DELETE，写 audit.purged 证据行要 INSERT，读链要 SELECT；
-- 它同样不能改历史（没有 UPDATE、没有 TRUNCATE）
GRANT USAGE ON SCHEMA lake_audit TO lake_audit_maintenance;
GRANT SELECT, INSERT, DELETE ON lake_audit.events TO lake_audit_maintenance;
REVOKE UPDATE, TRUNCATE ON lake_audit.events FROM lake_audit_maintenance;

-- 验证（用应用账号连库）：
--   SET ROLE lake_audit_app;
--   UPDATE lake_audit.events SET actor = 'tampered' WHERE event_id = '<id>';  -- 期望：permission denied
--   DELETE FROM lake_audit.events WHERE event_id = '<id>';                    -- 期望：permission denied
