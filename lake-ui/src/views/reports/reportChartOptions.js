import {
  categoryColor,
  fmtCompactMoney,
  fmtMoneyFull,
  fmtPct,
  missingRanges,
  OTHER_COLOR,
  toNumber
} from './reportFormat.js'

/** 与 styles.css 的 --accent / --ok / --warn 保持一致；图表序列用固定色，坐标轴用解析后的主题色 */
export const SERIES_COLORS = {
  gmv: '#5aa2f0',
  netRevenue: '#3ddc97',
  refundRate: '#f0b74c'
}

const FALLBACK_THEME = {
  panel: '#11161e',
  border: '#232c3a',
  grid: '#1b2330',
  text: '#e7ecf4',
  muted: '#8b95a7',
  faint: '#5a6474',
  accent: '#5aa2f0'
}

/**
 * ECharts 不认 CSS 变量：统一在 JS 侧用 getComputedStyle 解析成具体色值再喂给 option。
 * 读取失败（测试环境/SSR）退回与 styles.css 相同的常量。
 */
export function readReportTheme() {
  if (typeof document === 'undefined' || !document.documentElement) return { ...FALLBACK_THEME }
  const styles = getComputedStyle(document.documentElement)
  const pick = (name, fallback) => {
    const value = (styles.getPropertyValue(name) || '').trim()
    return value || fallback
  }
  return {
    panel: pick('--panel', FALLBACK_THEME.panel),
    border: pick('--border', FALLBACK_THEME.border),
    grid: pick('--border-soft', FALLBACK_THEME.grid),
    text: pick('--text', FALLBACK_THEME.text),
    muted: pick('--muted', FALLBACK_THEME.muted),
    faint: pick('--faint', FALLBACK_THEME.faint),
    accent: pick('--accent', FALLBACK_THEME.accent)
  }
}

function escapeHtml(value) {
  return String(value)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
}

function seriesValue(seriesName, value) {
  if (seriesName === '退款率') return fmtPct(value, 2)
  return fmtMoneyFull(value)
}

/** 趋势图：GMV/净收入左轴、退款率右轴虚线；缺失日保持 null（connectNulls:false）并用 markArea 标出 */
export function buildTrendOption(
  trend,
  theme = FALLBACK_THEME) {
  const rows = Array.isArray(trend) ? trend : []
  const dates = rows.map((item) => item.dt)
  const gmv = rows.map((item) => toNumber(item.gmv))
  const netRevenue = rows.map((item) => toNumber(item.netRevenue))
  const refundRate = rows.map((item) => toNumber(item.refundRate))
  const showSymbol = dates.length <= 14
  const gaps = missingRanges(rows)
  const markArea = gaps.length
    ? {
        silent: true,
        itemStyle: { color: 'rgba(90, 162, 240, 0.06)' },
        label: { show: false },
        data: gaps.map((gap) => [
          { xAxis: gap.startDate },
          { xAxis: gap.endDate }
        ])
      }
    : undefined

  return {
    animation: false,
    grid: { left: 64, right: 64, top: 24, bottom: 36, containLabel: false },
    tooltip: {
      trigger: 'axis',
      backgroundColor: theme.panel,
      borderColor: theme.border,
      textStyle: { color: theme.text, fontSize: 12 },
      formatter(params) {
        if (!Array.isArray(params) || !params.length) return ''
        const title = escapeHtml(params[0].axisValue)
        const lines = params.map((item) => {
          const marker = item.marker || ''
          const name = escapeHtml(item.seriesName)
          const value = seriesValue(item.seriesName, item.value)
          return `${marker}${name}：<b>${value}</b>`
        })
        return `${title}<br/>${lines.join('<br/>')}`
      }
    },
    xAxis: {
      type: 'category',
      boundaryGap: false,
      data: dates,
      axisLine: { lineStyle: { color: theme.border } },
      axisTick: { show: false },
      axisLabel: {
        color: theme.faint,
        fontSize: 11,
        formatter(value) {
          return typeof value === 'string' && value.length >= 10 ? value.slice(5) : value
        }
      }
    },
    yAxis: [
      {
        type: 'value',
        axisLine: { show: false },
        axisTick: { show: false },
        splitLine: { lineStyle: { color: theme.grid } },
        axisLabel: {
          color: theme.faint,
          fontSize: 11,
          formatter(value) {
            return fmtCompactMoney(value)
          }
        }
      },
      {
        type: 'value',
        position: 'right',
        axisLine: { show: false },
        axisTick: { show: false },
        splitLine: { show: false },
        axisLabel: {
          color: theme.faint,
          fontSize: 11,
          formatter(value) {
            return fmtPct(value, 1)
          }
        }
      }
    ],
    series: [
      {
        name: 'GMV',
        type: 'line',
        yAxisIndex: 0,
        data: gmv,
        connectNulls: false,
        showSymbol,
        symbolSize: 6,
        lineStyle: { width: 2.2, color: SERIES_COLORS.gmv },
        itemStyle: { color: SERIES_COLORS.gmv },
        areaStyle: { color: 'rgba(90, 162, 240, 0.12)' },
        markArea
      },
      {
        name: '净收入',
        type: 'line',
        yAxisIndex: 0,
        data: netRevenue,
        connectNulls: false,
        showSymbol,
        symbolSize: 6,
        lineStyle: { width: 2, color: SERIES_COLORS.netRevenue },
        itemStyle: { color: SERIES_COLORS.netRevenue }
      },
      {
        name: '退款率',
        type: 'line',
        yAxisIndex: 1,
        data: refundRate,
        connectNulls: false,
        showSymbol,
        symbolSize: 5,
        lineStyle: { width: 1.6, type: 'dashed', color: SERIES_COLORS.refundRate },
        itemStyle: { color: SERIES_COLORS.refundRate }
      }
    ]
  }
}

/** 品类结构环形图：固定 Top10 + 其他，最多 11 扇区；颜色按品类名稳定映射 */
export function buildCategoryOption(
  categories,
  categoryOther,
  theme = FALLBACK_THEME) {
  const items = []
  for (const item of (categories || []).slice(0, 10)) {
    items.push({
      name: item.category,
      value: toNumber(item.gmv) || 0,
      itemStyle: { color: categoryColor(item.category) }
    })
  }
  if (categoryOther) {
    items.push({
      name: '其他',
      value: toNumber(categoryOther.gmv) || 0,
      itemStyle: { color: OTHER_COLOR }
    })
  }
  const total = items.reduce((sum, item) => sum + item.value, 0)
  return {
    animation: false,
    tooltip: {
      trigger: 'item',
      backgroundColor: theme.panel,
      borderColor: theme.border,
      textStyle: { color: theme.text, fontSize: 12 },
      formatter(param) {
        const share = total > 0 ? param.value / total : null
        return `${param.marker}${escapeHtml(param.name)}<br/>GMV <b>${fmtCompactMoney(param.value)}</b> · ${fmtPct(share, 1)}`
      }
    },
    series: [
      {
        name: '品类结构',
        type: 'pie',
        radius: ['58%', '84%'],
        center: ['50%', '50%'],
        minAngle: 2,
        avoidLabelOverlap: false,
        label: { show: false },
        labelLine: { show: false },
        itemStyle: { borderColor: theme.panel, borderWidth: 2 },
        emphasis: { scale: true, scaleSize: 4 },
        data: items
      }
    ]
  }
}
