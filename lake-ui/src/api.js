import { authHeader, onUnauthorized } from './auth'

const BASE = (import.meta.env.VITE_API_BASE || '').replace(/\/$/, '')

/** 受保护接口统一带 Basic 头；登录/健康/文档这类公开端点用不到 */
function authHeaders(extra = {}) {
  const headers = { ...extra }
  const auth = authHeader()
  if (auth) headers.Authorization = auth
  return headers
}

/** 网络层失败没有服务端 code，用本地伪码让 UI 只有一套分支 */
export const NETWORK_ERROR_CODE = 'CLIENT_NETWORK'
/** 极端情况下 SSE error 帧没带 code（老服务），用本地伪码兜底 */
const STREAM_ERROR_CODE = 'CLIENT_STREAM_ERROR'
/** 可以原样重试的错误：限流、依赖暂不可用、网络中断 */
const RETRYABLE_CODES = [
  NETWORK_ERROR_CODE,
  'QUOTA_EXCEEDED',
  'QUERY_ENGINE_UNAVAILABLE',
  'BATCH_QUEUE_FULL',
  'BATCH_STATE_DB_UNAVAILABLE',
  'SYS_UNAVAILABLE'
]

/**
 * 后端统一错误体 {code,status,message,hint,details,traceId}。
 * code 是唯一可编程判断的字段；message/hint 只给人看，不要拿去匹配。
 */
export class ApiError extends Error {
  constructor(message, {
    code = '',
    status = 0,
    hint = '',
    details = {},
    traceId = '',
    retryAfterSeconds = 0,
    body = null
  } = {}) {
    super(message)
    this.name = 'ApiError'
    this.code = code
    this.status = status
    this.hint = hint
    this.details = details || {}
    this.traceId = traceId
    this.retryAfterSeconds = retryAfterSeconds
    this.body = body
  }

  get retryable() {
    return RETRYABLE_CODES.includes(this.code) || this.status === 429 || this.status === 503
  }
}

/** 响应体 → ApiError：401 跳登录只看 code，旧服务没 code 时退回 status */
function errorFromResponse(res, data, text) {
  const code = (data && data.code) || ''
  const message = (data && data.message) || text || res.statusText
  const unauthorized = code
    ? code === 'AUTH_MISSING_CREDENTIALS' || code === 'AUTH_BAD_CREDENTIALS'
    : res.status === 401
  if (unauthorized) onUnauthorized()
  return new ApiError(message, {
    code,
    status: res.status,
    hint: (data && data.hint) || '',
    details: (data && data.details) || {},
    traceId: (data && data.traceId) || '',
    // 退避用 HTTP 原生 Retry-After，不往 body 里塞 retryable
    retryAfterSeconds: Number(res.headers.get('Retry-After')) || 0,
    body: data
  })
}

/**
 * ETag 缓存：命中 304 时直接复用上次响应，列表轮询不再反复传整份 JSON。
 * GET 默认开启；POST 查询接口（如 /api/batch/runs）传 etag: true 显式开启——
 * 这些接口虽改成了 POST + body，但仍是幂等查询，缓存协商语义不变。
 */
const etagCache = new Map()

async function request(path, { method = 'GET', body, headers, etag, signal } = {}) {
  const useEtag = etag === undefined ? method === 'GET' : etag
  let res
  try {
    const finalHeaders = authHeaders(headers || {})
    if (useEtag && etagCache.has(path)) {
      finalHeaders['If-None-Match'] = etagCache.get(path).tag
    }
    if (body !== undefined) finalHeaders['Content-Type'] = 'application/json'
    res = await fetch(BASE + path, {
      method,
      headers: Object.keys(finalHeaders).length ? finalHeaders : undefined,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal
    })
  } catch (e) {
    // 调用方主动取消（换窗口/刷新/切抽屉）不是网络故障，原样抛出让调用方静默忽略
    if (e?.name === 'AbortError') throw e
    throw new ApiError('请求发不出去：' + e.message, {
      code: NETWORK_ERROR_CODE,
      status: 0,
      hint: '确认 lake-service 还在运行，以及页面和接口同源'
    })
  }

  // 304 没有响应体：直接返回上次缓存的同一份对象，页面数据不变
  if (res.status === 304 && etagCache.has(path)) {
    return etagCache.get(path).body
  }

  const text = await res.text()
  let data = null
  if (text) {
    try {
      data = JSON.parse(text)
    } catch {
      data = null
    }
  }

  if (!res.ok) {
    throw errorFromResponse(res, data, text)
  }
  const result = data === null ? text : data
  if (useEtag) {
    const tag = res.headers.get('ETag')
    if (tag) etagCache.set(path, { tag, body: result })
    else etagCache.delete(path)
  }
  return result
}

/**
 * 不传 Idempotency-Key：键由服务端按作业语义决定，页面不替它做主。
 *
 * - 业务写入作业（ingest/transform/...）：服务端派生 `lake-<job>-<date>`，
 *   同一天重复提交返回同一条运行记录，失败重试（含响应丢失）也天然命中同一条。
 * - 只读/审计作业（show/quality/...）：服务端**不**派生键，每次提交都是一条新记录——
 *   这正是「同一天多看几次数据」需要的。如果这里硬塞一个键，第二次点击就会被当成重放。
 *
 * 早期这里发的是随机 `ui-<uuid>`，看似更「幂等」，实际把派生键挤掉了：
 * `lake_batch.idempotency` 里只剩客户端键，下游依赖门按派生键查前置作业时查不到，
 * 上游明明 SUCCEEDED 也会 409「前置作业未完成」。所以现在由服务端统一决定键的形态。
 */
async function submitJob(job, params = {}) {
  const body = {}
  if (params && typeof params === 'object') {
    for (const key of ['logicalDate', 'runKind', 'idempotencyKey']) {
      const value = params[key]
      if (value !== null && value !== undefined && value !== '') body[key] = value
    }
  }
  return request(`/api/batch/${encodeURIComponent(job)}`, { method: 'POST', body })
}

/** 从 Content-Disposition 里取附件文件名（没有就用兜底名） */
function filenameFromDisposition(disposition, fallback) {
  if (!disposition) return fallback
  const utf8 = /filename\*=UTF-8''([^;]+)/i.exec(disposition)
  if (utf8) {
    try {
      return decodeURIComponent(utf8[1])
    } catch {
      return fallback
    }
  }
  const plain = /filename="?([^";]+)"?/i.exec(disposition)
  return plain ? plain[1] : fallback
}

/** POST 返回二进制文件（Excel 导出）：失败时仍按统一 JSON 错误体转 ApiError */
async function requestDownload(path, body, fallbackFilename, extraHeaders = {}) {
  let res
  try {
    res = await fetch(BASE + path, {
      method: 'POST',
      headers: authHeaders({ 'Content-Type': 'application/json', ...extraHeaders }),
      body: JSON.stringify(body)
    })
  } catch (e) {
    if (e?.name === 'AbortError') throw e
    throw new ApiError('请求发不出去：' + e.message, {
      code: NETWORK_ERROR_CODE,
      status: 0,
      hint: '确认 lake-service 还在运行，以及页面和接口同源'
    })
  }
  if (!res.ok) {
    const text = await res.text()
    let data = null
    try {
      data = JSON.parse(text)
    } catch {
      data = null
    }
    throw errorFromResponse(res, data, text)
  }
  return {
    blob: await res.blob(),
    filename: filenameFromDisposition(res.headers.get('Content-Disposition'), fallbackFilename),
    truncated: res.headers.get('X-Truncated') === 'true'
  }
}

export const api = {
  submitJob,
  query: (sql, maxRows) => request('/api/query', { method: 'POST', body: { sql, maxRows } }),
  /** 导出查询结果 Excel：PRD Q7 需带已批准的 X-Export-Approval 审批单号 */
  queryExport: (sql, maxRows, approvalId) => requestDownload('/api/query/export', { sql, maxRows },
    'query.xlsx', approvalId ? { 'X-Export-Approval': approvalId } : {}),
  /** 导出审批单（PRD Q7）：申请 / 列表 / 决策 */
  exportApprovals: (limit = 50) => request(`/api/exports/approvals?limit=${limit}`),
  createExportApproval: (payload) => request('/api/exports/approvals', { method: 'POST', body: payload }),
  decideExportApproval: (id, payload) =>
    request(`/api/exports/approvals/${encodeURIComponent(id)}/decision`, { method: 'POST', body: payload }),
  /** 当前用户最近查询（query.execute 审计聚合）；data 为 {items,nextCursor,source,degraded} */
  queryHistory: ({ limit = 20, cursor = '' } = {}) => {
    const query = new URLSearchParams()
    query.set('limit', String(limit))
    if (cursor) query.set('cursor', cursor)
    return request(`/api/query/history?${query.toString()}`)
  },
  queryFavorites: () => request('/api/query/favorites'),
  addQueryFavorite: (payload) => request('/api/query/favorites', { method: 'POST', body: payload }),
  removeQueryFavorite: (id) =>
    request(`/api/query/favorites/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  queryTemplates: () => request('/api/query/templates'),
  renderQueryTemplate: (payload) =>
    request('/api/query/templates/render', { method: 'POST', body: payload }),
  tables: () => request('/api/tables'),
  governanceAssets: () => request('/api/governance/assets'),
  /** 治理总览聚合：资产健康度 + 质量失败 + 保留超期 + 审计异常，各子项独立降级 */
  governanceOverview: () => request('/api/governance/overview'),
  // 治理页三张表走服务端分页（offset/limit + total），信封字段见 GovernanceController
  dqResults: ({ limit = 50, offset = 0, failedOnly = false } = {}) =>
    request(`/api/governance/dq?limit=${limit}&offset=${offset}&failedOnly=${failedOnly}`),
  // 每项检查的最新一次观测（一级一项，不分页），治理页「最新状态」表格与徒标用
  dqLatest: () => request('/api/governance/dq/latest'),
  dqChecks: () => request('/api/governance/dq/checks'),
  dqThresholds: () => request('/api/governance/dq/thresholds'),
  updateDqThreshold: (check, payload) =>
    request(`/api/governance/dq/thresholds/${encodeURIComponent(check)}`, {
      method: 'PUT',
      body: payload
    }),
  resetDqThreshold: (check, reason = '') =>
    request(
      `/api/governance/dq/thresholds/${encodeURIComponent(check)}${reason ? `?reason=${encodeURIComponent(reason)}` : ''}`,
      { method: 'DELETE' }
    ),
  dqTrend: (check, days = 30) =>
    request(`/api/governance/dq/trend?check=${encodeURIComponent(check)}&days=${days}`),
  lineage: (table, { limit = 50, offset = 0 } = {}) =>
    request(`/api/governance/lineage?table=${encodeURIComponent(table)}&limit=${limit}&offset=${offset}`),
  retentionAudit: ({ limit = 50, offset = 0 } = {}) =>
    request(`/api/governance/retention?limit=${limit}&offset=${offset}`),
  sample: (table, limit = 50) =>
    request(`/api/tables/${encodeURIComponent(table)}/sample?limit=${limit}`),
  config: () => request('/api/config'),
  semantics: () => request('/api/semantics'),
  semanticRender: (payload) => request('/api/semantics/render', { method: 'POST', body: payload }),
  semanticQuery: (payload) => request('/api/semantics/query', { method: 'POST', body: payload }),

  /** 经营报表聚合：一次页面加载只发一次请求；payload 为 {rangeDays} 或 {from,to} + 可选筛选 */
  reportOverview: (payload, signal) =>
    request('/api/reports/overview', { method: 'POST', body: payload, signal }),
  /** 商户下拉：最近 90 天窗口 distinct，keyword/limit/offset 分页；不占查询配额 */
  reportMerchants: ({ keyword = '', limit = 50, offset = 0 } = {}, signal) => {
    const query = new URLSearchParams()
    if (keyword) query.set('keyword', keyword)
    query.set('limit', String(limit))
    query.set('offset', String(offset))
    return request(`/api/reports/merchants?${query.toString()}`, { signal })
  },
  /** 品类下拉：默认 100/上限 200，与商户同一窗口 */
  reportCategories: ({ keyword = '', limit = 100, offset = 0 } = {}, signal) => {
    const query = new URLSearchParams()
    if (keyword) query.set('keyword', keyword)
    query.set('limit', String(limit))
    query.set('offset', String(offset))
    return request(`/api/reports/categories?${query.toString()}`, { signal })
  },

  runs: (limit = 20) => request('/api/batch/runs', { method: 'POST', body: { limit }, etag: true }),
  run: (id, tail = 40) =>
    request(`/api/batch/runs/${encodeURIComponent(id)}?tail=${tail}`),
  cancelRun: (id) =>
    request(`/api/batch/runs/${encodeURIComponent(id)}/cancel`, { method: 'POST' }),

  /**
   * 到达与处理监控：from/to/source/axis/view 都可省略。
   * 全省略 → 服务端按角色取默认视图与窗口（矩阵近 14 天 / 月历整月），前端不自己算窗口。
   * POST + body：5 个业务参数收拢到请求类，空值不塞进 body（后端按缺省语义处理）。
   */
  pipelineCalendar: (params = {}, signal) => {
    const body = {}
    for (const [key, value] of Object.entries(params)) {
      if (value !== null && value !== undefined && value !== '') body[key] = value
    }
    return request('/api/pipeline/calendar', { method: 'POST', body, signal })
  },
  /** 告警历史：只读查询，不触发评估 */
  pipelineAlerts: (params = {}, signal) => {
    const body = {}
    for (const [key, value] of Object.entries(params)) {
      if (value !== null && value !== undefined && value !== '') body[key] = value
    }
    return request('/api/pipeline/alerts', { method: 'POST', body, signal })
  },
  /** 立即评估一次告警（BATCH） */
  evaluatePipelineAlerts: () => request('/api/pipeline/alerts/evaluate', { method: 'POST' }),
  /** 确认告警（BATCH） */
  ackPipelineAlert: (id) =>
    request(`/api/pipeline/alerts/${encodeURIComponent(id)}/ack`, { method: 'POST' }),
  /** 调度依赖图（QUERY，只读）：不传 date 时服务端按 UTC 今天 */
  dependencyGraph: (date) => {
    const query = date ? `?date=${encodeURIComponent(date)}` : ''
    return request(`/api/batch/dependency-graph${query}`)
  },
  /** 作业耗时与成功率看板（QUERY，只读）：days 默认 7，上限 90 */
  batchInsights: (days = 7) => request(`/api/batch/insights?days=${days}`),
  /** 回填批次列表（QUERY） */
  backfillBatches: (limit = 20) => request(`/api/batch/backfill-batches?limit=${limit}`),
  /** 创建回填批次并逐日提交（BATCH） */
  createBackfillBatch: (payload) =>
    request('/api/batch/backfill-batches', { method: 'POST', body: payload }),
  /** 单日详情：runs / dq / bronzeBatches / nextAction，只给文本不触发作业 */
  pipelineDay: (date, source, signal) => {
    const query = new URLSearchParams()
    if (source) query.set('source', source)
    const suffix = query.toString()
    return request(`/api/pipeline/days/${encodeURIComponent(date)}${suffix ? `?${suffix}` : ''}`, { signal })
  },

  /**
   * 审计事件分页查询（列表 QUERY / AUDITOR 均可；原文调阅/保全另需 AUDITOR）。
   *
   * @param {object} params limit / cursor / actor / event / outcome / eventId / from / to
   * @returns {Promise<{items: Array, nextCursor: ?string, source: string, degraded: boolean}>}
   */
  audit: (params = {}) => {
    const query = new URLSearchParams()
    for (const [key, value] of Object.entries(params)) {
      if (value !== null && value !== undefined && value !== '') query.set(key, value)
    }
    const suffix = query.toString()
    return request(`/api/audit${suffix ? `?${suffix}` : ''}`)
  },
  /** 哈希链校验（需 AUDITOR）：返回 {ok, chainsChecked, rowsChecked, chainId, seq, ...} */
  auditVerify: ({ from, to } = {}) => {
    const query = new URLSearchParams()
    if (from) query.set('from', from)
    if (to) query.set('to', to)
    const suffix = query.toString()
    return request(`/api/audit/verify${suffix ? `?${suffix}` : ''}`)
  },
  auditText: (eventId, reason = 'compliance-review') =>
    request(`/api/audit/sql/${encodeURIComponent(eventId)}?reason=${encodeURIComponent(reason)}`),
  auditHold: (eventId, hold) =>
    request(`/api/audit/sql/${encodeURIComponent(eventId)}/hold?hold=${hold}`, { method: 'POST' }),
  /** 合规报告导出（需 AUDITOR）：返回 { blob, filename, truncated } */
  auditReportExport: (payload) =>
    requestDownload('/api/audit/report/export', payload, 'compliance-report.json')
}

/**
 * 统一的 SSE 读取器：查询流与作业监控流共用。
 *
 * 不用 EventSource 的两个原因：SQL 走 POST 不能塞进 query string；而且
 * EventSource 带不了 Authorization 头，显式登录之后就没法鉴权。
 */
async function openSse(path, { body, signal, onEvent } = {}) {
  let res
  try {
    const headers = authHeaders({ Accept: 'text/event-stream' })
    const isPost = body !== undefined
    if (isPost) headers['Content-Type'] = 'application/json'
    res = await fetch(BASE + path, {
      method: isPost ? 'POST' : 'GET',
      headers,
      body: isPost ? JSON.stringify(body) : undefined,
      signal
    })
  } catch (e) {
    if (e.name === 'AbortError') throw e
    throw new ApiError('请求发不出去：' + e.message, {
      code: NETWORK_ERROR_CODE,
      status: 0,
      hint: '确认 lake-service 还在运行，以及页面和接口同源'
    })
  }

  if (!res.ok) {
    // 流没开起来时后端返回的还是统一错误体（JSON）
    const text = await res.text()
    let data = null
    try {
      data = JSON.parse(text)
    } catch {
      data = null
    }
    throw errorFromResponse(res, data, text)
  }

  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  for (;;) {
    const { value, done } = await reader.read()
    if (done) break
    buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, '\n')
    let cut = buffer.indexOf('\n\n')
    while (cut >= 0) {
      const frame = buffer.slice(0, cut)
      buffer = buffer.slice(cut + 2)
      const ev = parseFrame(frame)
      if (ev) onEvent?.(ev)
      cut = buffer.indexOf('\n\n')
    }
  }
}

/** 查询流（SSE）：meta → rows… → done，失败则 error */
export function streamQuery(sql, maxRows, { onEvent, signal } = {}) {
  return openSse('/api/query/stream', {
    body: { sql, maxRows },
    signal,
    onEvent(ev) {
      // 流已提交后服务端只能发 error 事件；字段与 JSON 错误体一致，这里统一转成 ApiError
      if (ev.event === 'error') {
        const data = ev.data || {}
        throw new ApiError(data.message || '查询失败', {
          code: data.code || STREAM_ERROR_CODE,
          status: data.status || 200,
          hint: data.hint || '',
          details: data.details || {},
          traceId: data.traceId || ''
        })
      }
      onEvent?.(ev)
    }
  })
}

/** SSE 帧：`event:rows` + `data:{...}`；冒号后的空格可有可无，注释帧（心跳）直接忽略 */
function parseFrame(frame) {
  let event = 'message'
  const data = []
  for (const line of frame.split('\n')) {
    if (!line || line.startsWith(':')) continue
    const sep = line.indexOf(':')
    const field = sep < 0 ? line : line.slice(0, sep)
    let value = sep < 0 ? '' : line.slice(sep + 1)
    if (value.startsWith(' ')) value = value.slice(1)
    if (field === 'event') event = value
    else if (field === 'data') data.push(value)
  }
  if (!data.length) return null
  const raw = data.join('\n')
  let payload = raw
  try {
    payload = JSON.parse(raw)
  } catch {
    payload = raw
  }
  return { event, data: payload }
}

/**
 * 作业监控流：status / log / ping / end。
 *
 * tail 是首帧回放的历史日志行数：服务端只从文件末尾往前读这么多，不从文件头回放。
 * 改为 fetch 流之后没有 EventSource 的自动重连：收到 end 或断流就 close()，
 * 重连交给调用方（JobsView 已有退避逻辑），这样作业结束后不会白建连接。
 */
export function watchRun(id, { tail = 80, onStatus, onLog, onEnd, onError } = {}) {
  const controller = new AbortController()
  let closed = false
  const close = () => {
    if (!closed) {
      closed = true
      controller.abort()
    }
  }

  openSse(`/api/batch/runs/${encodeURIComponent(id)}/events?tail=${tail}`, {
    signal: controller.signal,
    onEvent({ event, data }) {
      if (closed) return
      if (event === 'status') onStatus?.(data.run)
      else if (event === 'log') onLog?.(data.lines || [])
      else if (event === 'end') {
        close()
        onEnd?.(data.run)
      }
    }
  })
    .catch((e) => {
      if (closed) return
      close()
      onError?.(e)
    })
    .then(() => {
      // 服务端没发 end 就关流：按断线处理，交给调用方决定是否重连
      if (!closed) {
        close()
        onError?.()
      }
    })

  return { close }
}

/**
 * 运行列表流：event:runs 推完整 RunsView，内容不变时服务端不推。
 * 和 watchRun 一样用 fetch 流携带 Authorization 头；断线由调用方退避重连。
 */
export function watchRuns(limit = 20, { onList, onError } = {}) {
  const controller = new AbortController()
  let closed = false
  const close = () => {
    if (!closed) {
      closed = true
      controller.abort()
    }
  }

  openSse(`/api/batch/runs/events?limit=${limit}`, {
    signal: controller.signal,
    onEvent({ event, data }) {
      if (closed) return
      if (event === 'runs') onList?.(data)
    }
  })
    .catch((e) => {
      if (closed) return
      close()
      onError?.(e)
    })
    .then(() => {
      if (!closed) {
        close()
        onError?.()
      }
    })

  return { close }
}

/**
 * 回填批次列表流：event:batches 推完整 ListView，内容不变时服务端不推。
 * 与 watchRuns 一样用 fetch 流携带 Authorization 头，断线由调用方退避重连。
 */
export function watchBackfillBatches(limit = 20, { onList, onError } = {}) {
  const controller = new AbortController()
  let closed = false
  const close = () => {
    if (!closed) {
      closed = true
      controller.abort()
    }
  }

  openSse(`/api/batch/backfill-batches/events?limit=${limit}`, {
    signal: controller.signal,
    onEvent({ event, data }) {
      if (closed) return
      if (event === 'batches') onList?.(data)
    }
  })
    .catch((e) => {
      if (closed) return
      close()
      onError?.(e)
    })
    .then(() => {
      if (!closed) {
        close()
        onError?.()
      }
    })

  return { close }
}

/**
 * 健康检查：依赖挂掉时后端返回 503，但 body 里仍有组件状态，
 * 所以不能走 request()，否则拿不到 trino 的具体状态。
 */
export async function fetchHealth() {
  try {
    const res = await fetch(BASE + '/actuator/health', {
      headers: { Accept: 'application/json' }
    })
    const body = await res.json().catch(() => ({}))
    return {
      reachable: true,
      status: body.status || 'UNKNOWN',
      components: body.components || {}
    }
  } catch {
    return { reachable: false, status: 'DOWN', components: {} }
  }
}
