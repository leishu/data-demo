import { describe, expect, it } from 'vitest'
import { buildQueryChartOption, numericColumnIndexes } from './queryChart.js'

const RESULT = {
  columns: [
    { name: 'dt', type: 'date' },
    { name: 'gmv', type: 'decimal(18,2)' },
    { name: 'orders', type: 'bigint' }
  ],
  rows: [
    ['2026-12-21', '123.45', '10'],
    ['2026-12-20', null, '7'],
    ['2026-12-19', '88.00', '5']
  ]
}

describe('queryChart 结果图表', () => {
  it('识别可画图的数值列', () => {
    expect(numericColumnIndexes(RESULT)).toEqual([1, 2])
    expect(numericColumnIndexes({ columns: [{ name: 'dt', type: 'date' }], rows: [['2026-12-21']] }))
      .toEqual([])
  })

  it('按分类列生成柱状/折线 option，null 保留为空值', () => {
    const bar = buildQueryChartOption(RESULT, { type: 'bar', measureIndex: 1 })
    expect(bar.series[0].type).toBe('bar')
    expect(bar.series[0].data).toEqual([123.45, null, 88])
    expect(bar.xAxis.data).toEqual(['2026-12-21', '2026-12-20', '2026-12-19'])

    const line = buildQueryChartOption(RESULT, { type: 'line', measureIndex: 2 })
    expect(line.series[0].type).toBe('line')
    expect(line.series[0].data).toEqual([10, 7, 5])
    expect(line.series[0].name).toBe('orders')
  })

  it('没有可画图列时返回 null，没有分类列时用行号', () => {
    expect(buildQueryChartOption({ columns: [{ name: 'dt', type: 'date' }], rows: [['x']] }))
      .toBeNull()
    const option = buildQueryChartOption({
      columns: [{ name: 'gmv', type: 'decimal' }],
      rows: [['1'], ['2']]
    })
    expect(option.xAxis.data).toEqual(['1', '2'])
  })
})
