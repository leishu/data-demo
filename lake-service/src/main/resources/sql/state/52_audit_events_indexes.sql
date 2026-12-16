-- 审计事件查询索引（与 22_query_indexes.sql 同风格：老 H2 不支持 CREATE INDEX IF NOT EXISTS，
-- 调用方单独 try/catch 掉索引失败而保留建表成功）。
CREATE INDEX IF NOT EXISTS idx_audit_events_at ON lake_audit.events(at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_actor_at ON lake_audit.events(actor, at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_event_at ON lake_audit.events(event, at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_sql_fp ON lake_audit.events(sql_fp);
CREATE INDEX IF NOT EXISTS idx_audit_events_request ON lake_audit.events(request_id);
CREATE INDEX IF NOT EXISTS idx_audit_events_hold ON lake_audit.events(legal_hold, at_ms);
