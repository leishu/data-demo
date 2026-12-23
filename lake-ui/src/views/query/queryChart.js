import { isNumericType } from '@/utils'
import { readReportTheme } from '../reports/reportChartOptions'

const SERIES_COLOR = '#5aa2f0'
const MAX_CHART_POINTS = 200

/** 结果里可画图的数值列下标（类型为数值且至少有一个非空值） */
export function numericColumnIndexes(result) {
  const columns = result?.columns || []
  const rows = result?.rows || []
  const indexes = []
  columns.forEach((column, index) => {
    if (!isNumericType(column.type)) return
    if (rows.some((row) => row[index] !== null && row[index] !== undefined && row[index] !== '')) {
      indexes.push(index)
    }
  })
  return indexes
}

/** 第一个非数值列当横轴（日期/字符串），没有就用行号 */
function categoryIndex(columns) {
  return columns.findIndex((column) => !isNumericType(column.type))
}

function parseNumber(raw) {
  if (raw === null || raw === undefined || raw === '') return null
  const value = Number(raw)
  return Number.isFinite(value) ? value : null
}

function escapeHtml(value) {
  return String(value)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
}

/**
 * 查询结果图表 option（表格/柱状/折线切换用）。
 *
 * @param {object} result QueryResult
 * @param {object} options type: 'bar' | 'line'，measureIndex：数值列下标（原列下标）
 */
export function buildQueryChartOption(
  result,
  { type = 'bar', measureIndex = null, maxPoints = MAX_CHART_POINTS, theme = readReportTheme() } = {}
) {
  const columns = result?.columns || []
  const allRows = result?.rows || []
  const numericIndexes = numericColumnIndexes(result)
  if (!columns.length || !allRows.length || !numericIndexes.length) return null
  const valueIndex = numericIndexes.includes(measureIndex) ? measureIndex : numericIndexes[0]
  const categoryIndexValue = categoryIndex(columns)
  const rows = allRows.slice(0, maxPoints)
  const categories = rows.map((row, index) => {
    if (categoryIndexValue >= 0) {
      const raw = row[categoryIndexValue]
      return raw === null || raw === undefined ? '' : String(raw)
    }
    return String(index + 1)
  })
  const values = rows.map((row) => parseNumber(row[valueIndex]))
  const measureName = columns[valueIndex]?.name || 'value'
  const chartType = type === 'line' ? 'line' : 'bar'
  const rotate = categories.length > 12 && categories.some((item) => item.length > 6) ? 32 : 0
  return {
    animation: false,
    grid: { left: 72, right: 24, top: 24, bottom: rotate ? 64 : 40, containLabel: false },
    tooltip: {
      trigger: 'axis',
      backgroundColor: theme.panel,
      borderColor: theme.border,
      textStyle: { color: theme.text, fontSize: 12 },
      formatter(params) {
        if (!Array.isArray(params) || !params.length) return ''
        const item = params[0]
        const value = item.value === null || item.value === undefined ? 'NULL' : item.value
        return `${escapeHtml(item.axisValue)}<br/>${item.marker || ''}${escapeHtml(measureName)}：<b>${escapeHtml(value)}</b>`
      }
    },
    xAxis: {
      type: 'category',
      data: categories,
      axisLine: { lineStyle: { color: theme.border } },
      axisTick: { show: false },
      axisLabel: { color: theme.faint, fontSize: 11, rotate, interval: 'auto' }
    },
    yAxis: {
      type: 'value',
      axisLine: { show: false },
      axisTick: { show: false },
      splitLine: { lineStyle: { color: theme.grid } },
      axisLabel: { color: theme.faint, fontSize: 11 }
    },
    series: [
      {
        name: measureName,
        type: chartType,
        data: values,
        barMaxWidth: 42,
        showSymbol: rows.length <= 40,
        symbolSize: 5,
        lineStyle: { width: 2, color: SERIES_COLOR },
        itemStyle: { color: SERIES_COLOR },
        areaStyle: chartType === 'line' ? { color: 'rgba(90, 162, 240, 0.12)' } : undefined
      }
    ]
  }
}

export { MAX_CHART_POINTS }
