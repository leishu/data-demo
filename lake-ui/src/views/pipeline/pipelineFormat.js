import { fmtMinute } from '@/utils'

export const WINDOWS = [7, 14, 30, 92]
export const FILTERS = ['all', 'done', 'gap', 'missing', 'partial', 'nodata', 'unknown', 'failed', 'overdue']
export const FILTER_LABEL = {
  all: '全部',
  done: '已完成',
  gap: '有缺口',
  missing: '断链',
  partial: '有残差',
  nodata: '无数据',
  unknown: '未扫描/读不到',
  failed: '运行失败',
  overdue: '应到未到'
}
export const STATUS_TEXT = {
  OK: '正常',
  PARTIAL: '有残差',
  MISSING: '断链',
  NO_DATA: '无数据',
  UNKNOWN: '未知'
}
export const VIEWS = [
  { key: 'MATRIX', label: '矩阵', hint: '按天铺开四层阶段：看哪一步坏了' },
  { key: 'CALENDAR', label: '月历', hint: '按周对齐成月网格：看这天能不能用' }
]
export const WEEKDAY_LABELS = ['一', '二', '三', '四', '五', '六', '日']
export const LAYERS = [
  { key: 'LANDING', prop: 'landing', label: 'LANDING', name: '上游落地' },
  { key: 'ODS', prop: 'ods', label: 'ODS', name: 'bronze' },
  { key: 'DWD', prop: 'dwd', label: 'DWD', name: 'silver' },
  { key: 'ADS', prop: 'ads', label: 'ADS', name: 'gold' }
]

export function overallStatus(day) {
  const states = (day.cells || []).map((cell) => cell.status)
  if (states.includes('MISSING')) return 'MISSING'
  if (states.includes('PARTIAL')) return 'PARTIAL'
  if (states.length && states.every((status) => status === 'OK')) return 'OK'
  if (states.length && states.every((status) => status === 'NO_DATA')) return 'NO_DATA'
  return 'UNKNOWN'
}

export function statusLabel(day) {
  if (day.future) return '未来'
  const overall = overallStatus(day)
  if (overall === 'OK') return '完成'
  const cells = day.cells || []
  const last = [...cells].reverse().find((cell) => cell.status !== 'OK')
  if (!last) return '完成'
  const layer = LAYERS.find((item) => item.key === last.layer)?.label || last.layer
  if (last.layer === 'LANDING' && last.status === 'UNKNOWN') return '未扫描'
  switch (last.status) {
    case 'MISSING':
      return `${layer} 断链`
    case 'PARTIAL':
      return `${layer} 有残差`
    case 'UNKNOWN':
      return `${layer} 读不到`
    case 'NO_DATA':
      return `${layer} 无数据`
    default:
      return STATUS_TEXT[last.status] || last.status || '—'
  }
}

export function statusText(status) {
  return STATUS_TEXT[status] || status || '—'
}

export function statusType(status) {
  switch (status) {
    case 'OK':
      return 'success'
    case 'PARTIAL':
      return 'warning'
    case 'MISSING':
      return 'danger'
    default:
      return 'info'
  }
}

export function statusClass(status) {
  return `is-${String(status || 'UNKNOWN').toLowerCase().replace('_', '')}`
}

export function statusGlyph(status) {
  switch (status) {
    case 'OK':
      return '✓'
    case 'PARTIAL':
      return '△'
    case 'MISSING':
      return '✕'
    case 'NO_DATA':
      return '·'
    default:
      return '?'
  }
}

export function layerName(key) {
  return LAYERS.find((item) => item.key === key)?.name || key
}

export function fmtNum(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number.toLocaleString('zh-CN')
}

export function fmtBytes(value) {
  if (value === null || value === undefined || value === '') return '—'
  let number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  if (number === 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let index = 0
  while (number >= 1024 && index < units.length - 1) {
    number /= 1024
    index += 1
  }
  const digits = index === 0 ? 0 : number >= 100 ? 0 : 1
  return `${number.toFixed(digits)} ${units[index]}`
}

export function fmtMoney(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
}

export function fmtSigned(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number > 0 ? `+${fmtNum(number)}` : fmtNum(number)
}

export function writeBasisLabel(basis) {
  if (basis === 'FIRST_DONE') return '首次完成'
  if (basis === 'REWRITE') return '重写'
  if (basis === 'EARLIEST_WRITE') return '最早留存写入'
  if (basis === 'LAST_WRITE') return '最近写入'
  return '—'
}

export function fmtSignedMoney(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number > 0 ? `+${fmtMoney(number)}` : fmtMoney(number)
}

export function cellSummary(cell) {
  if (!cell) return '—'
  switch (cell.layer) {
    case 'LANDING':
      if (cell.files === null || cell.files === undefined) return '没有库存行（未扫描）'
      return `${fmtNum(cell.files)} 文件 · ${fmtBytes(cell.bytes)}${cell.ready === false ? ' · 未就绪' : ''}${
        cell.reason ? ` · ${cell.reason}` : ''
      }`
    case 'ODS':
      if (cell.ingestRows === null && cell.bizRows === null) return '—'
      if (cell.bizRows === null || cell.bizRows === undefined) {
        return `入湖 ${fmtNum(cell.ingestRows)} 行（${fmtNum(cell.batches)} 批） · 业务日口径未取到`
      }
      return `入湖 ${fmtNum(cell.ingestRows)} 行（${fmtNum(cell.batches)} 批） · 业务日 ${fmtNum(
        cell.bizRows
      )} 行 · ${fmtNum(cell.distinctOrders)} 单`
    case 'DWD':
      return `${fmtNum(cell.rows)} 行`
    case 'ADS':
      return `${fmtNum(cell.rows)} 行 · ${fmtNum(cell.orderCnt)} 单 · GMV ${fmtMoney(cell.gmv)}`
    default:
      return '—'
  }
}

export function utcDayStart(ms) {
  const date = new Date(Number(ms))
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate())
}

export function fmtLag(ms) {
  const minutes = Math.round(Math.abs(Number(ms)) / 60000)
  const days = Math.floor(minutes / 1440)
  const hours = Math.floor((minutes % 1440) / 60)
  const mins = minutes % 60
  if (days > 0) return `${days}d ${hours}h`
  if (hours > 0) return `${hours}h ${mins}m`
  return `${mins}m`
}

export function cellTime(cell) {
  if (!cell) return '—'
  if (cell.layer === 'LANDING') {
    if (cell.arrivedMs === null || cell.arrivedMs === undefined) return '未见文件'
    // 次数是这一列真正要回答的事：同一天被重投过几批，比"最后一次是什么时候"重要
    // 单位用「批」不用「次」：这里的数按 arrived_ms 去重，同一批被扫多次只算一批
    return cell.rounds > 1 ? `到达 ×${cell.rounds} 批` : '到达'
  }
  if (cell.layer === 'ODS') {
    if (cell.lastIngestMs === null || cell.lastIngestMs === undefined) return '未入湖'
    return cell.rounds > 1 ? `入湖 ×${cell.rounds} 批` : '入湖'
  }
  // 本列口径是「次数 · 首末 · 相对到达」：第一行只给次数，口径（首次完成 / 推断 / 最近写入）
  // 放 tooltip 与图例，不能挤占第一行——那会让同列四层没法横向读。
  if (cell.rounds > 1) return `写入 ×${cell.rounds} 次`
  return '写入'
}

export function cellTimeTitle(cell) {
  if (!cell || (cell.layer !== 'DWD' && cell.layer !== 'ADS')) return ''
  if (cell.lastWriteBasis === 'FIRST_DONE') {
    return cell.layer === 'DWD'
      ? `DWD 有首次完成记账（ops.layer_writes）：完成时刻 ${fmtMinute(cell.lastUpdatedMs)}；`
        + '首末列取 silver 留存写入与账本事件的最早/最近时刻（MERGE 保留没被更新过的旧行，首可能早于完成）；'
        + '×N 次是可观测到的写入时刻数（账本事件 + 留存的不同 updated_at，取并集去重），只是下限'
      : `ADS 有首次完成记账（ops.layer_writes）：首 = 首次完成，近 = 最近一次写入；`
        + '×N 是可观测到的写入时刻数（账本事件 + 最近覆盖写，取并集去重），'
        + 'gold 是 INSERT OVERWRITE，中间次数只能靠账本补齐，N 仍是下限'
  }
  if (cell.lastWriteBasis === 'EARLIEST_WRITE') {
    return `${cell.layer} 无首次完成记账：首由 silver 留存旧行的 min(updated_at) 与账本里最早的写入事件推断，弱于首次完成记账；`
      + `×N 次是可观测到的写入时刻数下限`
  }
  if (cell.lastWriteBasis === 'LAST_WRITE') {
    return `${cell.layer} 无首次完成记账：ADS 是 INSERT OVERWRITE 覆盖写，只剩 max(updated_at)（以及账本里若有的事件），按可见时刻数次`
  }
  return ''
}

export function cellTimeRange(cell) {
  if (!cell) return ''
  const first = cell.firstTimeMs ?? null
  const last =
    cell.lastTimeMs ??
    (cell.layer === 'LANDING'
      ? cell.arrivedMs
      : cell.layer === 'ODS'
        ? cell.lastIngestMs
        : cell.lastUpdatedMs) ??
    null
  if (first !== null && last !== null && Number(first) !== Number(last)) {
    return `首 ${fmtMinute(first)} · 近 ${fmtMinute(last)}`
  }
  const single = first ?? last
  return single === null || single === undefined ? '' : fmtMinute(single)
}

export function runHref(runId) {
  return `#/jobs?run=${encodeURIComponent(runId || '')}`
}

export function runGlyph(row) {
  if (!row.run || !row.run.count) return '·'
  return row.run.failed ? '✗' : '✓'
}

export function runClass(row) {
  if (!row.run || !row.run.count) return 'sig-none'
  return row.run.failed ? 'sig-err' : 'sig-ok'
}

export function dqGlyph(row) {
  switch (row.dq?.status) {
    case 'PASS':
      return '✓'
    case 'WARN':
      return '!'
    case 'ERROR':
      return '✗'
    default:
      return '·'
  }
}

export function dqClass(row) {
  switch (row.dq?.status) {
    case 'PASS':
      return 'sig-ok'
    case 'WARN':
      return 'sig-warn'
    case 'ERROR':
      return 'sig-err'
    default:
      return 'sig-none'
  }
}

/**
 * 下面两个都是**纯日期标签**的加减（`YYYY-MM-DD` 当坐标轴用，不涉及时刻），
 * 所以统一用 `Z` 锚点 + UTC getter 做算术：与展示时区无关，也不会被浏览器的夏令时带偏。
 */
export function isoDate(date) {
  return date.toISOString().slice(0, 10)
}

export function dayOffset(iso, days) {
  return isoDate(new Date(new Date(`${iso}T00:00:00Z`).getTime() + days * 86400000))
}

/** 某一天所在的整月：月历的缺省窗口就是它 */
export function monthBounds(iso) {
  const day = new Date(`${iso}T00:00:00Z`)
  const first = new Date(Date.UTC(day.getUTCFullYear(), day.getUTCMonth(), 1))
  const last = new Date(Date.UTC(day.getUTCFullYear(), day.getUTCMonth() + 1, 0))
  return { from: isoDate(first), to: isoDate(last) }
}

export function extractCommand(text) {
  const lines = String(text || '')
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
  return [...lines].reverse().find((line) => line.startsWith('bin/')) || ''
}

