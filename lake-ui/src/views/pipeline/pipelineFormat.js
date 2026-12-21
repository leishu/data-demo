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
  if (!cells.length) return '—'
  // 同一最差状态可能落在多层（典型：DWD 有残差时 ADS 被上游封顶为有残差）。
  // 只报最靠后的那一层会把上游根因藏掉，所以把处于同一最差状态的层一起列出。
  // overall=UNKNOWN 时优先找 UNKNOWN 层（含读取失败），不能被排在后面的 NO_DATA 层
  // 覆盖成「无数据」；没有 UNKNOWN 层（如 OK + NO_DATA 混合）才退回最后一个非 OK 层。
  let target
  if (overall === 'MISSING' || overall === 'PARTIAL') {
    target = overall
  } else if (cells.some((cell) => cell.status === 'UNKNOWN')) {
    target = 'UNKNOWN'
  } else {
    const last = [...cells].reverse().find((cell) => cell.status !== 'OK')
    target = last?.status || 'UNKNOWN'
  }
  const layers = cells
    .filter((cell) => cell.status === target)
    .map((cell) => LAYERS.find((item) => item.key === cell.layer)?.label || cell.layer)
  if (!layers.length) return '未知'
  if (target === 'UNKNOWN') {
    if (layers.length === 1 && layers[0] === 'LANDING') {
      const landing = cells.find((cell) => cell.layer === 'LANDING')
      return landingReadFailed(landing) ? '读取失败' : '未扫描'
    }
    return `${layers.join('/')} 读不到`
  }
  if (target === 'MISSING') return `${layers.join('/')} 断链`
  if (target === 'PARTIAL') return `${layers.join('/')} 有残差`
  return STATUS_TEXT[target] || target || '—'
}

/**
 * LANDING 的 UNKNOWN 带原因 = 单目录读取失败（§4.3），不是「未扫描」。
 * 后端按库存行 ready=false && bytes IS NULL 分类并把 files/bytes/ready 置空，
 * API 格只剩 reason 可区分；按写入契约读取失败时 reason 必以「读取落地区失败」开头。
 */
export function landingReadFailed(cell) {
  return cell?.layer === 'LANDING' && cell?.status === 'UNKNOWN' && Boolean(cell?.reason)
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

/**
 * 一天/一层为什么被标成「有残差」（PARTIAL）——与后端判定逐条对齐，供抽屉、悬停提示复用。
 *
 * <p>残差不是单一数字，而是「已经处理过、但层间没对齐，或本日新到数据还没处理完」的状态。
 * 返回 `{ layer, text }[]`，只解释状态确实为 PARTIAL 的层；灰色差额（重复事件、搬日、
 * 宽限期内的迟到）不在这里，它们本来就不会把格子打成 PARTIAL。</p>
 */
export function residualReasons(day) {
  const cells = day?.cells || []
  const cellOf = (layer) => cells.find((cell) => cell.layer === layer) || null
  const landing = cellOf('LANDING')
  const ods = cellOf('ODS')
  const dwd = cellOf('DWD')
  const ads = cellOf('ADS')
  const reconcile = day?.reconcile ?? day?.reconciliation ?? null
  const isDefect = (status) => status === 'MISSING' || status === 'PARTIAL'
  const reasons = []
  const add = (layer, text) => reasons.push({ layer, text })

  if (landing?.status === 'PARTIAL') {
    add(
      'LANDING',
      `上游文件已到但不满足就绪条件${landing.reason ? `（${landing.reason}）` : '（ready=false）'}`
    )
  }

  if (ods?.status === 'PARTIAL') {
    if (isDefect(landing?.status)) {
      add('ODS', '上游 LANDING 有缺口，ODS 被封顶为有残差')
    } else {
      add('ODS', '入湖数据存在未消除的残差')
    }
  }

  if (dwd?.status === 'PARTIAL') {
    const staleMissing = Number(reconcile?.staleMissing || 0)
    const lateMissing = Number(reconcile?.lateMissing || 0)
    const dwdRows = Number(dwd.rows || 0)
    const ingestMs = ods?.lastTimeMs ?? ods?.lastIngestMs ?? null
    const dwdWriteMs = dwd.lastTimeMs ?? dwd.lastUpdatedMs ?? null
    const ingestedAfterProcess =
      ingestMs !== null &&
      ingestMs !== undefined &&
      (dwdWriteMs === null || dwdWriteMs === undefined || Number(ingestMs) > Number(dwdWriteMs))
    let explained = false
    if (isDefect(ods?.status)) {
      add('DWD', `上游 ODS ${ods.status === 'MISSING' ? '断链' : '有残差'}，DWD 被封顶为有残差`)
      explained = true
    }
    if (staleMissing > 0) {
      add(
        'DWD',
        `${fmtNum(staleMissing)} 个订单的最新事件在上次处理前就已到达，但 silver 没有这一天的行（staleMissing：该处理却没处理）——需要检查并重跑本日 transform`
      )
      explained = true
    }
    if (lateMissing > 0 && ingestedAfterProcess && dwdRows > 0) {
      add(
        'DWD',
        `本日投递批次 ${fmtMinute(ingestMs)} 入湖，晚于 silver 最近写入 ${fmtMinute(
          dwdWriteMs
        )}；${fmtNum(lateMissing)} 个订单尚未进 silver（已入湖未 transform）——重跑本日 transform/回填即可补齐`
      )
      explained = true
    } else if (lateMissing > 0) {
      const writeAt = dwdWriteMs === null || dwdWriteMs === undefined
        ? 'silver 尚无本日写入'
        : `silver 最近写入 ${fmtMinute(dwdWriteMs)}`
      add(
        'DWD',
        `${fmtNum(lateMissing)} 个订单的最新事件在 ${writeAt} 之后才入湖，silver 还没有这一天的行（lateMissing，已入湖未 transform）——之前的 transform 只处理了当时已有的数据，重跑本日 transform/回填即可补齐`
      )
      explained = true
    }
    if (!explained) {
      add('DWD', '本日 silver 与 bronze 对账仍有未消除的差额（见下方「跨层对账」）')
    }
  }

  if (ads?.status === 'PARTIAL') {
    const orderDelta = Number(reconcile?.goldOrderCntDelta || 0)
    const gmvDelta = Number(reconcile?.goldGmvDelta || 0)
    const goldBalanced = orderDelta === 0 && Math.abs(gmvDelta) <= 0.01
    let explained = false
    if (isDefect(ods?.status) || isDefect(dwd?.status)) {
      add(
        'ADS',
        `上游 DWD/ODS 有缺口，ADS 被封顶为有残差（先处理上游；gold 自身${goldBalanced ? '已平' : '也有差额，见下'}）`
      )
      explained = true
    }
    if (reconcile && orderDelta !== 0) {
      add(
        'ADS',
        `恒等式 1 不平：gold 订单数之和比 silver 非取消行数${orderDelta > 0 ? '多' : '少'} ${fmtNum(
          Math.abs(orderDelta)
        )}`
      )
      explained = true
    }
    if (reconcile && Math.abs(gmvDelta) > 0.01) {
      add(
        'ADS',
        `恒等式 2 不平：gold GMV 比 silver 非取消金额${gmvDelta > 0 ? '多' : '少'} ${fmtMoney(
          Math.abs(gmvDelta)
        )}`
      )
      explained = true
    }
    if (!explained) {
      add('ADS', 'gold 与 silver 之间存在未消除的残差（见下方「跨层对账」）')
    }
  }

  return reasons
}

/**
 * 四层状态「关键数字」列的逐行文案。
 *
 * <p>不把不同口径硬拼成一行：ODS 的「投递日入湖」按 source_dt 统计、「业务日事件」按
 * event_time 统计，二者本来就可能不相等（12-18 是 2,056 vs 2,058）；ADS 的 gold 行数
 * 是聚合结果行，不是订单数。拆行并带上口径词，避免读者把相邻数字当成同一口径。</p>
 */
export function cellSummaryLines(cell) {
  if (!cell) return ['—']
  switch (cell.layer) {
    case 'LANDING': {
      if (landingReadFailed(cell)) {
        return cell.reason ? ['读取失败', cell.reason] : ['读取失败']
      }
      if (cell.files === null || cell.files === undefined) return ['没有库存行（未扫描）']
      const lines = [`${fmtNum(cell.files)} 文件 · ${fmtBytes(cell.bytes)}`]
      if (cell.ready === false) lines.push('未就绪')
      if (cell.reason) lines.push(cell.reason)
      return lines
    }
    case 'ODS': {
      if (cell.ingestRows === null && cell.bizRows === null) return ['—']
      const lines = [`投递日入湖 ${fmtNum(cell.ingestRows)} 行 · ${fmtNum(cell.batches)} 批`]
      if (cell.bizRows === null || cell.bizRows === undefined) {
        lines.push('业务日口径未取到')
      } else {
        lines.push(
          `业务日事件 ${fmtNum(cell.bizRows)} 行 · ${fmtNum(cell.distinctOrders)} 单`
        )
      }
      return lines
    }
    case 'DWD':
      return [`${fmtNum(cell.rows)} 行`]
    case 'ADS':
      return [
        `gold ${fmtNum(cell.rows)} 行`,
        `订单 ${fmtNum(cell.orderCnt)} 单`,
        `GMV ${fmtMoney(cell.gmv)}`
      ]
    default:
      return ['—']
  }
}

export function cellSummary(cell) {
  return cellSummaryLines(cell).join(' · ')
}

export function cellSummaryTitle(cell) {
  if (!cell) return ''
  switch (cell.layer) {
    case 'LANDING':
      return '落地文件数与字节来自库存扫描；就绪状态取 ready 标志'
    case 'ODS':
      return '投递日入湖 = 按投递日 source_dt 统计（只含当天目录的批次，可能含其他业务日事件）；'
        + '业务日事件 = 按事件时间 event_time 落在当天统计（含早到/迟到批次）；两者口径不同，可以不相等'
    case 'DWD':
      return 'silver 当天留存行数（按业务日 dt）'
    case 'ADS':
      return 'gold 当天结果行数、覆盖订单数与 GMV；gold 行数不等于订单数'
    default:
      return ''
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
    if (cell.arrivedMs === null || cell.arrivedMs === undefined) {
      return landingReadFailed(cell) ? '读取失败' : '未见文件'
    }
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
        + '×N 次取 silver 留存的不同 updated_at 个数与账本事件时刻数的较大值（跨来源不按精确时刻取并集，'
        + '避免毫秒误差重复计数），只是下限'
      : `ADS 有首次完成记账（ops.layer_writes）：首 = 首次完成，近 = 最近一次写入；`
        + '×N 以账本事件时刻数为准，gold 最近覆盖写不在同一秒窗内再 +1（跨来源不按精确时刻取并集），'
        + 'gold 是 INSERT OVERWRITE，中间次数只能靠账本补齐，N 仍是下限'
  }
  if (cell.lastWriteBasis === 'EARLIEST_WRITE') {
    return `${cell.layer} 无首次完成记账：首由 silver 留存旧行的 min(updated_at) 与账本里最早的写入事件推断，弱于首次完成记账；`
      + `×N 次取留存 updated_at 个数与账本事件时刻数的较大值，只是下限`
  }
  if (cell.lastWriteBasis === 'LAST_WRITE') {
    return `${cell.layer} 无首次完成记账：ADS 是 INSERT OVERWRITE 覆盖写，只剩 max(updated_at)（以及账本里若有的事件），按同一秒匹配窗去重计次`
  }
  return ''
}

/** 时间列第二行按行拆开：首末两个带日期的时刻并排会撑破抽屉列宽、逼出横向滚动条 */
export function cellTimeRangeLines(cell) {
  if (!cell) return []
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
    return [`首 ${fmtMinute(first)}`, `近 ${fmtMinute(last)}`]
  }
  const single = first ?? last
  return single === null || single === undefined ? [] : [fmtMinute(single)]
}

export function cellTimeRange(cell) {
  return cellTimeRangeLines(cell).join(' · ')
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

