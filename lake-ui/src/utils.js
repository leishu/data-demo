import { reactive } from 'vue'

export function fmtDuration(ms) {
  if (ms === null || ms === undefined) return '—'
  if (ms < 1000) return `${ms} ms`
  if (ms < 60000) return `${(ms / 1000).toFixed(1)} s`
  const m = Math.floor(ms / 60000)
  const s = Math.round((ms % 60000) / 1000)
  return `${m}m ${s}s`
}

/**
 * 展示时区：页面上的**时刻**一律按北京时间（UTC+8）渲染。
 *
 * 数据侧契约不变——湖表分区 / 业务日 / `dt` / `source_dt` 仍然是 UTC 自然日
 * （`platform.spark.timezone=UTC`）。这里只决定「绝对时刻怎么画成人读的时间」：
 * 服务端一律发绝对时刻（ISO 带 Z 或 epoch ms），画成哪个时区是渲染层的事。
 *
 * 不跟浏览器时区漂：同一个分享链接在两台机器上显示不同的话，截图、工单、值班交接
 * 全对不上（`PIPELINE_CALENDAR_DESIGN.md` §12.10）。
 *
 * **偏移量不在前端写死**：`GET /api/config` 的 `display.offsetMinutes` 是唯一来源
 * （服务端 `platform.display.timezone` → 默认 `Asia/Shanghai`）。两个地方各写一个 +08:00，
 * 改了配置之后就会变成「柱子错位」这种最难查的 bug（`TIME_SEMANTICS.md` 规则 6）。
 * 下面的默认值只在配置还没拉到时持家，与默认配置一致。
 */
export const displayZone = reactive({
  zone: 'Asia/Shanghai',
  offsetMs: 8 * 60 * 60 * 1000,
  label: '北京时间（UTC+8）'
})

const ZONE_LABELS = { 'Asia/Shanghai': '北京时间' }

/**
 * 用后端下发的展示时区投影页面渲染：`offsetMinutes` 是相对 UTC 的分钟数。
 * 值不合法就保留当前值（宁可用默认，也不要拿 NaN 去渲染日界）。
 */
export function configureDisplayZone(zone, offsetMinutes) {
  if (!zone || typeof offsetMinutes !== 'number' || !Number.isFinite(offsetMinutes)) return
  displayZone.zone = zone
  displayZone.offsetMs = offsetMinutes * 60 * 1000
  displayZone.label = `${ZONE_LABELS[zone] || zone}（${formatOffset(offsetMinutes)}）`
}

function formatOffset(offsetMinutes) {
  const sign = offsetMinutes < 0 ? '-' : '+'
  const abs = Math.abs(offsetMinutes)
  const hours = Math.floor(abs / 60)
  const minutes = abs % 60
  return minutes === 0 ? `UTC${sign}${hours}` : `UTC${sign}${pad2(hours)}:${pad2(minutes)}`
}

/**
 * 解析成绝对时刻。裸时间串（没有 `Z`、也没有 `±hh:mm`）按 UTC 解释：
 * 服务端的线上格式是 UTC，跟着浏览器时区解析会静默偏 8 小时。
 */
function parseInstant(value) {
  if (value === null || value === undefined || value === '') return null
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value
  if (typeof value === 'number') {
    const fromNumber = new Date(value)
    return Number.isNaN(fromNumber.getTime()) ? null : fromNumber
  }
  const text = String(value).trim()
  const normalized = /^\d{4}-\d{2}-\d{2}$/.test(text)
    ? `${text}T00:00:00Z`
    : /([zZ]|[+-]\d{2}:?\d{2})$/.test(text)
      ? text
      : `${text.replace(' ', 'T')}Z`
  const date = new Date(normalized)
  return Number.isNaN(date.getTime()) ? null : date
}

/** 北京时间墙钟的各字段：先平移到 UTC+8，再用 UTC getter 读，彻底避开本机时区 */
function displayParts(value) {
  const instant = parseInstant(value)
  if (!instant) return null
  const shifted = new Date(instant.getTime() + displayZone.offsetMs)
  return {
    year: shifted.getUTCFullYear(),
    month: shifted.getUTCMonth() + 1,
    day: shifted.getUTCDate(),
    hour: shifted.getUTCHours(),
    minute: shifted.getUTCMinutes(),
    second: shifted.getUTCSeconds()
  }
}

const pad2 = (n) => String(n).padStart(2, '0')

/** `MM-DD HH:mm:ss`（北京时间）；解析不了就原样回显，别把「未扫描」渲染成 NaN */
export function fmtTime(value) {
  const p = displayParts(value)
  if (!p) return value === null || value === undefined || value === '' ? '—' : String(value)
  return `${pad2(p.month)}-${pad2(p.day)} ${pad2(p.hour)}:${pad2(p.minute)}:${pad2(p.second)}`
}

/** `MM-DD HH:mm`（北京时间）：看板里够用，且不给状态条撑宽 */
export function fmtMinute(value) {
  const p = displayParts(value)
  if (!p) return value === null || value === undefined || value === '' ? '—' : String(value)
  return `${pad2(p.month)}-${pad2(p.day)} ${pad2(p.hour)}:${pad2(p.minute)}`
}

/** `YYYY-MM-DD`（北京时间）：把一个时刻归到「北京时间的哪一天」 */
export function fmtDate(value) {
  const p = displayParts(value)
  if (!p) return value === null || value === undefined || value === '' ? '' : String(value)
  return `${p.year}-${pad2(p.month)}-${pad2(p.day)}`
}

/** 北京时间的今天：缺省窗口、日期控件锚点用它，别用 `toISOString()`（那是 UTC 今天） */
export function todayDate() {
  return fmtDate(Date.now())
}

const NUMERIC = /^(bigint|integer|int|smallint|tinyint|double|real|decimal|numeric|float)/i
export function isNumericType(type) {
  return NUMERIC.test(type || '')
}

/** 后端状态（RUNNING/SUCCEEDED/FAILED/TIMEOUT/ABORTED）映射到页面色调 */
export function statusTone(status) {
  switch (status) {
    case 'SUCCEEDED':
    case 'UP':
      return 'ok'
    case 'QUEUED':
    case 'RUNNING':
    case 'CHECKING':
      return 'warn'
    case 'FAILED':
    case 'TIMEOUT':
    case 'ABORTED':
    case 'DOWN':
      return 'err'
    default:
      return 'muted'
  }
}

/** 失败分级（RETRYABLE/MANUAL/BLOCKING）→ 页面文案 */
export function fmtFailureClass(failureClass) {
  const map = {
    RETRYABLE: '可重试',
    MANUAL: '转人工',
    BLOCKING: '阻断下游'
  }
  return map[failureClass] || failureClass || '—'
}

export function fmtJobStatus(status) {
  const map = {
    QUEUED: '排队中',
    RUNNING: '运行中',
    SUCCEEDED: '成功',
    FAILED: '失败',
    TIMEOUT: '超时',
    ABORTED: '已中止'
  }
  return map[status] || status || '—'
}

/** statusTone() 的语义色 → Element Plus 的 el-tag type（error 叫 danger，默认叫 info） */
export function tagType(tone) {
  return { ok: 'success', warn: 'warning', err: 'danger' }[tone] || 'info'
}

export function copyText(text) {
  if (navigator.clipboard && window.isSecureContext) {
    return navigator.clipboard.writeText(text)
  }
  // 非 https / localhost 场景下 clipboard API 不可用，退回到 textarea
  return new Promise((resolve, reject) => {
    const ta = document.createElement('textarea')
    ta.value = text
    ta.style.position = 'fixed'
    ta.style.opacity = '0'
    document.body.appendChild(ta)
    ta.select()
    try {
      document.execCommand('copy') ? resolve() : reject(new Error('复制失败'))
    } finally {
      document.body.removeChild(ta)
    }
  })
}
