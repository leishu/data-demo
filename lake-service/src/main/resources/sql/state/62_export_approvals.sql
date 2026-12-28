-- 数据导出审批单（PRD Q7）：申请 -> 审批 -> 一次性带水印下载。
-- request_fp 绑定导出内容（即席 SQL 指纹 / 语义请求指纹），防止拿一张审批单导出别的数据；
-- 审批人是独立角色 EXPORT_APPROVER，不能审批自己的申请。落状态库、不进 EPHEMERAL，
-- 与 query.export / semantic.export 审计事件通过 approval_id 关联。
CREATE TABLE IF NOT EXISTS lake_batch.export_approvals (
  approval_id VARCHAR(64) PRIMARY KEY,
  requester VARCHAR(200) NOT NULL,
  approver VARCHAR(200),
  export_type VARCHAR(16) NOT NULL,
  request_fp VARCHAR(64) NOT NULL,
  request_meta VARCHAR(500) NOT NULL,
  reason VARCHAR(500) NOT NULL,
  decision VARCHAR(16) NOT NULL,
  status VARCHAR(16) NOT NULL,
  decision_note VARCHAR(500),
  created_ms BIGINT NOT NULL,
  decided_ms BIGINT,
  expires_ms BIGINT,
  consumed_ms BIGINT
);
