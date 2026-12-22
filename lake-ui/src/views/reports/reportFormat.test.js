import { describe, expect, it } from 'vitest'
import {
  CATEGORY_PALETTE,
  OTHER_COLOR,
  categoryColor,
  deltaPpView,
  deltaRatioView,
  filterSummary,
  fmtCompactMoney,
  fmtDecimal2,
  fmtMoneyFull,
  fmtNumber,
  fmtPct,
  missingRanges,
  spanDaysInclusive
} from './reportFormat.js'
import { buildCategoryOption, buildTrendOption, SERIES_COLORS } from './reportChartOptions.js'

const THEME = {
  panel: '#11161e',
  border: '#232c3a',
  grid: '#1b2330',
  text: '#e7ecf4',
  muted: '#8b95a7',
  faint: '#5a6474',
  accent: '#5aa2f0'
}

describe('reportFormat 展示口径', () => {
  it('金额、整数、计数日均与百分比按契约格式化，空值显示 —', () => {
    expect(fmtCompactMoney('134500')).toBe('¥13.5 万')
    expect(fmtCompactMoney('230000000')).toBe('¥2.3 亿')
    expect(fmtCompactMoney(null)).toBe('—')
    expect(fmtMoneyFull('1234567.8')).toBe('¥1,234,567.80')
    expect(fmtMoneyFull(undefined)).toBe('—')
    expect(fmtNumber(2841)).toBe('2,841')
    expect(fmtNumber(null)).toBe('—')
    expect(fmtDecimal2('405.86')).toBe('405.86')
    expect(fmtDecimal2(null)).toBe('—')
    expect(fmtPct(0.0281, 2)).toBe('2.81%')
    expect(fmtPct(null, 2)).toBe('—')
  })

  it('环比与百分点变化给出方向、颜色语义与不可比原因', () => {
    const up = deltaRatioView(0.1223, '100')
    expect(up.tone).toBe('up')
    expect(up.glyph).toBe('▲')
    expect(up.text).toBe('+12.2%')

    const down = deltaRatioView(-0.05, '100')
    expect(down.tone).toBe('down')
    expect(down.text).toBe('-5.0%')

    const zero = deltaRatioView(0, '100')
    expect(zero.tone).toBe('flat')
    expect(zero.glyph).toBe('■')
    expect(zero.text).toBe('0.0%')

    expect(deltaRatioView(null, null).title).toBe('上一周期无数据')
    expect(deltaRatioView(null, '0.00').title).toBe('上一周期为 0，无法计算环比')

    const pp = deltaPpView(-0.31, 0.0281, 0.0312)
    expect(pp.tone).toBe('down')
    expect(pp.text).toBe('-0.31pp')
    expect(deltaPpView(null, 0.02, null).title).toBe('上一周期无数据')
  })

  it('占比率日期区间与筛选摘要', () => {
    expect(spanDaysInclusive('2026-12-15', '2026-12-21')).toBe(7)
    expect(spanDaysInclusive('2026-12-15', '2026-12-15')).toBe(1)
    expect(filterSummary('M001', '数码家电')).toBe('当前筛选：商户 M001 · 品类 数码家电')
    expect(filterSummary('', '')).toBe('')
  })

  it('品类颜色按名字稳定映射到 10 色板，其他固定中性灰', () => {
    const first = categoryColor('数码家电')
    const second = categoryColor('数码家电')
    expect(first).toBe(second)
    expect(CATEGORY_PALETTE).toContain(first)
    expect(categoryColor('其他')).toBe(OTHER_COLOR)
    expect(CATEGORY_PALETTE).toHaveLength(10)
  })

  it('missingRanges 只把三项全为 null 的连续日期识别为缺失区间', () => {
    const trend = [
      { dt: '2026-12-15', gmv: '1', netRevenue: '1', refundRate: 0.1 },
      { dt: '2026-12-16', gmv: null, netRevenue: null, refundRate: null },
      { dt: '2026-12-17', gmv: null, netRevenue: null, refundRate: null },
      { dt: '2026-12-18', gmv: '0', netRevenue: '0', refundRate: null }
    ]
    expect(missingRanges(trend)).toEqual([
      { startIndex: 1, endIndex: 2, startDate: '2026-12-16', endDate: '2026-12-17' }
    ])
  })
})

describe('reportChartOptions 图表口径', () => {
  it('趋势图缺失日保留 null 不折行，并标记缺失区间与右轴退款率', () => {
    const trend = [
      { dt: '2026-12-15', gmv: '100', netRevenue: '90', refundRate: 0.05 },
      { dt: '2026-12-16', gmv: null, netRevenue: null, refundRate: null },
      { dt: '2026-12-17', gmv: '200', netRevenue: '180', refundRate: 0.02 }
    ]
    const option = buildTrendOption(trend, THEME)
    expect(option.series[0].data).toEqual([100, null, 200])
    expect(option.series[0].connectNulls).toBe(false)
    expect(option.series[0].markArea.data).toHaveLength(1)
    expect(option.series[1].data).toEqual([90, null, 180])
    expect(option.series[2].yAxisIndex).toBe(1)
    expect(option.series[2].data).toEqual([0.05, null, 0.02])
    expect(option.series[2].lineStyle.type).toBe('dashed')
    expect(option.series[0].itemStyle.color).toBe(SERIES_COLORS.gmv)
    expect(option.tooltip.backgroundColor).toBe(THEME.panel)
  })

  it('品类环形图最多 Top10 + 其他，其他使用中性灰', () => {
    const categories = Array.from({ length: 10 }, (_, index) => ({
      category: `c${index + 1}`,
      gmv: String(100 - index),
      share: 0.1
    }))
    const option = buildCategoryOption(categories, { gmv: '5.00', share: 0.01 }, THEME)
    expect(option.series[0].type).toBe('pie')
    expect(option.series[0].data).toHaveLength(11)
    expect(option.series[0].data[10].name).toBe('其他')
    expect(option.series[0].data[10].itemStyle.color).toBe(OTHER_COLOR)
    const withoutOther = buildCategoryOption(categories, null, THEME)
    expect(withoutOther.series[0].data).toHaveLength(10)
  })
})
