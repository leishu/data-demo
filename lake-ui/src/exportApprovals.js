/**
 * 导出审批单对应的导出请求本地暂存（PRD Q7）。
 *
 * 服务端只存请求指纹与脱敏摘要、不落 SQL 原文；审批通过后下载仍需要原始 SQL/maxRows，
 * 因此申请人提交时在 sessionStorage 里记一份，仅当前浏览器会话有效、关闭即清，
 * 不写进 localStorage（避免敏感 SQL 长期留在磁盘）。
 */
const KEY = 'lake.exportApproval.requests'
const MAX_ITEMS = 20

function readAll() {
  try {
    const raw = sessionStorage.getItem(KEY)
    const parsed = raw ? JSON.parse(raw) : {}
    return parsed && typeof parsed === 'object' ? parsed : {}
  } catch {
    return {}
  }
}

function writeAll(items) {
  try {
    sessionStorage.setItem(KEY, JSON.stringify(items))
  } catch {
    // 隐私模式或容量不足时静默降级：审批仍可正常提交，只是无法在本页一键下载
  }
}

export function rememberApprovalRequest(approvalId, payload) {
  if (!approvalId) return
  const items = readAll()
  items[approvalId] = { ...payload, createdMs: Date.now() }
  const keys = Object.keys(items)
  if (keys.length > MAX_ITEMS) {
    keys
      .sort((left, right) => (items[left].createdMs || 0) - (items[right].createdMs || 0))
      .slice(0, keys.length - MAX_ITEMS)
      .forEach((key) => delete items[key])
  }
  writeAll(items)
}

export function recallApprovalRequest(approvalId) {
  return readAll()[approvalId] || null
}
