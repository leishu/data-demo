import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  semantics: vi.fn(),
  semanticRender: vi.fn(),
  semanticQuery: vi.fn(),
  error: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    semantics: (...args) => mocks.semantics(...args),
    semanticRender: (...args) => mocks.semanticRender(...args),
    semanticQuery: (...args) => mocks.semanticQuery(...args)
  }
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    warning: vi.fn(),
    error: (...args) => mocks.error(...args),
    success: vi.fn(),
    info: vi.fn()
  }
}))

import SemanticView from './SemanticView.vue'

const METRICS = [
  {
    name: 'gmv',
    label: '成交总额',
    description: '有效订单的 GMV 之和',
    source: 'gold_daily_revenue',
    measure: 'SUM(gmv)',
    dimensions: ['dt', 'merchant_id', 'category']
  }
]

function queryResult() {
  return {
    columns: [
      { name: 'gmv', type: 'decimal(38,2)', comment: null }
    ],
    rows: [['123.45']],
    rowCount: 1,
    truncated: false,
    elapsedMs: 12,
    stats: null
  }
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  mocks.semantics.mockResolvedValue(METRICS)
  mocks.semanticRender.mockResolvedValue({
    engine: 'trino',
    sql: 'SELECT SUM(gmv) AS "gmv" FROM iceberg.lake.gold_daily_revenue LIMIT 500'
  })
  mocks.semanticQuery.mockResolvedValue(queryResult())
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('SemanticView 指标语义', () => {
  it('目录加载失败时展示错误提示，重试会重新拉取目录', async () => {
    const error = new Error('目录加载失败')
    error.code = 'SYS_UNEXPECTED'
    error.status = 500
    mocks.semantics.mockRejectedValueOnce(error)

    wrapper = mount(SemanticView, {
      attachTo: document.body,
      global: { stubs: { transition: false } }
    })
    await flushPromises()

    expect(mocks.semantics).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('指标目录加载失败')
    expect(wrapper.text()).toContain('重试')

    const retryButton = wrapper.findAll('button').find((b) => b.text().includes('重试'))
    expect(retryButton).toBeTruthy()
    await retryButton.trigger('click')
    await flushPromises()

    expect(mocks.semantics).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('有效订单的 GMV 之和')
    expect(mocks.semanticQuery).not.toHaveBeenCalled()
  })

  it('执行查询固定 limit=500 且不带 engine；预览 SQL 标题用预览时的方言快照', async () => {
    wrapper = mount(SemanticView, {
      attachTo: document.body,
      global: { stubs: { transition: false } }
    })
    await flushPromises()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行指标查询'))
    await runButton.trigger('click')
    await flushPromises()
    expect(mocks.semanticQuery).toHaveBeenCalledWith({
      metric: 'gmv',
      dimensions: [],
      filters: [],
      limit: 500
    })
    expect(wrapper.text()).toContain('123.45')

    const previewButton = wrapper.findAll('button').find((b) => b.text().includes('预览 SQL'))
    await previewButton.trigger('click')
    await flushPromises()
    expect(mocks.semanticRender).toHaveBeenLastCalledWith({
      metric: 'gmv',
      dimensions: [],
      filters: [],
      limit: 500,
      engine: 'trino'
    })
    expect(wrapper.text()).toContain('生成的 SQL（trino 方言）')

    // 只切方言下拉、不重新预览：卡片标题保持预览时的方言，与卡片内旧 SQL 一致
    const engineSelect = wrapper.findAllComponents({ name: 'ElSelect' }).at(-1)
    engineSelect.vm.$emit('update:modelValue', 'spark')
    engineSelect.vm.$emit('change', 'spark')
    await flushPromises()
    expect(wrapper.text()).toContain('生成的 SQL（trino 方言）')
    expect(wrapper.text()).not.toContain('生成的 SQL（spark 方言）')

    // 再次预览后返回 spark 方言：标题随之更新
    mocks.semanticRender.mockResolvedValueOnce({
      engine: 'spark',
      sql: 'SELECT SUM(gmv) AS `gmv` FROM iceberg.lake.gold_daily_revenue LIMIT 500'
    })
    await previewButton.trigger('click')
    await flushPromises()
    expect(mocks.semanticRender).toHaveBeenLastCalledWith({
      metric: 'gmv',
      dimensions: [],
      filters: [],
      limit: 500,
      engine: 'spark'
    })
    expect(wrapper.text()).toContain('生成的 SQL（spark 方言）')
  })

  it('预览失败时错误文案指向预览，重试会重新预览而不是执行查询', async () => {
    const error = new Error('预览失败')
    error.code = 'QUERY_SQL_FAILED'
    error.status = 500
    mocks.semanticRender.mockRejectedValueOnce(error)

    wrapper = mount(SemanticView, {
      attachTo: document.body,
      global: { stubs: { transition: false } }
    })
    await flushPromises()

    const previewButton = wrapper.findAll('button').find((b) => b.text().includes('预览 SQL'))
    await previewButton.trigger('click')
    await flushPromises()

    expect(mocks.semanticRender).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('SQL 预览失败')

    const retryButton = wrapper.findAll('button').find((b) => b.text().includes('重试'))
    expect(retryButton).toBeTruthy()
    await retryButton.trigger('click')
    await flushPromises()

    expect(mocks.semanticRender).toHaveBeenCalledTimes(2)
    expect(mocks.semanticQuery).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('生成的 SQL（trino 方言）')
  })
})
