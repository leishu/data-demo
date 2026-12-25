-- 集中审计事件表（G04.8 / G04_DESIGN §3.8.2，H2 / Postgres 双兼容）。
-- 与 lake_audit.query_text 同库同 schema；fields_json 用 TEXT 而不是 JSONB：状态库 DDL 要同时跑 H2 与 Postgres。
-- 链列（chain_id / seq / prev_hash / hash）在建表时一次到位：G04.8 写 chain_id + seq，G04.7 填 prev_hash + hash。
-- legal_hold 由独立维护账号设置，应用账号（lake_audit_app）只有 INSERT / SELECT，没有 UPDATE / DELETE。
CREATE TABLE IF NOT EXISTS lake_audit.events (
  event_id VARCHAR(64) PRIMARY KEY,
  chain_id VARCHAR(64) NOT NULL,
  seq BIGINT NOT NULL,
  at_ms BIGINT NOT NULL,
  event VARCHAR(96) NOT NULL,
  actor VARCHAR(200) NOT NULL,
  roles VARCHAR(200),
  client_ip VARCHAR(64),
  request_id VARCHAR(64),
  outcome VARCHAR(24),
  sql_fp VARCHAR(32),
  fields_json TEXT,
  instance_id VARCHAR(64),
  prev_hash VARCHAR(64),
  hash VARCHAR(64),
  legal_hold BOOLEAN NOT NULL DEFAULT FALSE,
  CONSTRAINT uk_audit_events_chain_seq UNIQUE (chain_id, seq)
);
