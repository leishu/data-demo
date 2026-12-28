-- 导出审批列表按申请人 / 待审批状态查询，索引避免全表扫描。
CREATE INDEX IF NOT EXISTS idx_export_approvals_requester_created
  ON lake_batch.export_approvals(requester, created_ms);
CREATE INDEX IF NOT EXISTS idx_export_approvals_status_created
  ON lake_batch.export_approvals(status, created_ms);
