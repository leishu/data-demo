/** 经营报表的展示格式化与稳定配色（纯函数，便于单测） */

/** 品类 Top10 固定 10 色板；「其他」固定中性灰，不参与循环 */
export const CATEGORY_PALETTE = [
  '#5aa2f0',
  '#3ddc97',
  '#f0b74c',
  '#b18cff',
  '#ff8f6b',
  '#4dd0e1',
  '#f06292',
  '#aed581',
  '#ffd54f',
  '#9575cd'
]
export const OTHER_COLOR = '#5a6474'

/** 品类名 → 稳定颜色：同一品类名跨刷新、跨排序、跨分页永远同色 */
export function categoryColor(name) {
  if (name === null || name === undefined || name === '') return OTHER_COLOR
  const text = String(name)
  if (text === '其他') return OTHER_COLOR
  let hash = 0
  for (let i = 0; i < text.length; i++) {
    hash = (hash * 31 + text.charCodeAt(i)) >>> 0
  }
  return CATEGORY_PALETTE[hash % CATEGORY_PALETTE.length]
}

export function toNumber(value) {
  if (value === null || value === undefined || value === '') return null
  const number = Number(value)
  return Number.isFinite(number) ? number : null
}

function fixedHalfUp(
  value,
  digits) {
  const factor = 10 ** digits
  const rounded = Math.round((value + Number.EPSILON * value) * factor + 1e-9) / factor
  return rounded.toFixed(digits)
}

/** 大额卡片：万/亿缩写保留 1 位小数，如 ¥134.5 万；空值显示 — */
export function fmtCompactMoney(value) {
  const number = toNumber(value)
  if (number === null) return '—'
  const sign = number < 0 ? '-' : ''
  const abs = Math.abs(number)
  if (abs >= 100000000) return `${sign}¥${fixedHalfUp(abs / 100000000, 1)} 亿`
  if (abs >= 10000) return `${sign}¥${fixedHalfUp(abs / 10000, 1)} 万`
  return `${sign}¥${abs.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`
}

/** 明细/提示：完整金额，千分位 + 2 位小数 */
export function fmtMoneyFull(value) {
  const number = toNumber(value)
  if (number === null) return '—'
  const sign = number < 0 ? '-' : ''
  return `${sign}¥${Math.abs(number).toLocaleString('zh-CN', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2
  })}`
}

export function fmtNumber(value) {
  const number = toNumber(value)
  if (number === null) return '—'
  return number.toLocaleString('zh-CN')
}

/** 计数日均（后端已是 2 位小数字符串）按两位小数展示，空值 — */
export function fmtDecimal2(value) {
  const number = toNumber(value)
  if (number === null) return '—'
  return number.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
}

/** 比率 0~1 → 百分比；空值 — */
export function fmtPct(ratio, digits = 1) {
  const number = toNumber(ratio)
  if (number === null) return '—'
  return `${(number * 100).toFixed(digits)}%`
}

function directionOf(number) {
  if (number > 0) return { tone: 'up', glyph: '▲' }
  if (number < 0) return { tone: 'down', glyph: '▼' }
  return { tone: 'flat', glyph: '■' }
}

/** 环比比值：后端 deltaRatio 0~1，展示 ×100 保留 1 位小数 */
export function deltaRatioView(deltaRatio, previous) {
  const number = toNumber(deltaRatio)
  if (number === null) {
    const prev = toNumber(previous)
    const title = previous === null || previous === undefined
      ? '上一周期无数据'
      : prev === 0
        ? '上一周期为 0，无法计算环比'
        : '无法计算环比'
    return { tone: 'flat', glyph: '—', text: '—', title }
  }
  const direction = directionOf(number)
  const sign = number > 0 ? '+' : ''
  const text = `${sign}${(number * 100).toFixed(1)}%`
  return {
    tone: direction.tone === 'flat' ? 'flat' : direction.tone,
    glyph: direction.glyph,
    text,
    title: `较上一等长周期 ${text}`
  }
}

/** 退款率变化：后端 deltaPp 是百分点，展示保留 2 位小数 + pp */
export function deltaPpView(deltaPp, current, previous) {
  const number = toNumber(deltaPp)
  if (number === null) {
    let title = '无法计算退款率变化'
    if (previous === null || previous === undefined) title = '上一周期无数据'
    else if (current === null || current === undefined) title = '当前区间无数据'
    else if (toNumber(previous) === 0) title = '上一周期为 0，无法计算环比'
    return { tone: 'flat', glyph: '—', text: '—', title }
  }
  const direction = directionOf(number)
  const sign = number > 0 ? '+' : ''
  const text = `${sign}${number.toFixed(2)}pp`
  return { tone: direction.tone, glyph: direction.glyph, text, title: `较上一等长周期 ${text}` }
}

/** 趋势数组里完全无数据的日期区间（连续缺失日），用于 markArea 标记 */
export function missingRanges(trend) {
  const ranges = []
  if (!Array.isArray(trend)) return ranges
  let start = -1
  for (let i = 0; i <= trend.length; i++) {
    const item = trend[i]
    const missing = Boolean(item)
      && item.gmv === null
      && item.netRevenue === null
      && item.refundRate === null
    if (missing && start < 0) start = i
    if (!missing && start >= 0) {
      ranges.push({
        startIndex: start,
        endIndex: i - 1,
        startDate: trend[start].dt,
        endDate: trend[i - 1].dt
      })
      start = -1
    }
  }
  return ranges
}

/** 单商户/单品类筛选摘要；两个都没选时为空串 */
export function filterSummary(merchantId, category) {
  const parts = []
  if (merchantId) parts.push(`商户 ${merchantId}`)
  if (category) parts.push(`品类 ${category}`)
  return parts.length ? `当前筛选：${parts.join(' · ')}` : ''
}

/** 含首尾的自然日数：只用 UTC 日标签做算术，不涉及浏览器时区 */
export function spanDaysInclusive(
  from,
  to) {
  if (!from || !to) return 0
  const start = Date.parse(`${from}T00:00:00Z`)
  const end = Date.parse(`${to}T00:00:00Z`)
  if (!Number.isFinite(start) || !Number.isFinite(end)) return 0
  return Math.round((end - start) / 86400000) + 1
}

export function rangeLabel(rangeDays, customRange) {
  if (customRange && customRange.length === 2) return '自定义区间'
  if (rangeDays === 30) return '近 30 天'
  return '近 7 天'
}
