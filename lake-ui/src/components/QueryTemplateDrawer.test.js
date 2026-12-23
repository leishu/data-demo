import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  queryTemplates: vi.fn(),
  renderQueryTemplate: vi.fn(),
  error: vi.fn(),
  success: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    queryTemplates: (...args) => mocks.queryTemplates(...args),
    renderQueryTemplate: (...args) => mocks.renderQueryTemplate(...args)
  }
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    success: (...args) => mocks.success(...args),
    error: (...args) => mocks.error(...args),
    warning: vi.fn(),
    info: vi.fn()
  }
}))

import QueryTemplateDrawer from './QueryTemplateDrawer.vue'

const TEMPLATES = [
  {
    id: 'daily_revenue',
    name: '每日营收',
    description: '按业务日区间汇总',
    sourceFile: 'sql/adhoc/01_daily_revenue.sql',
    params: [
      { name: 'from', label: '起始业务日', type: 'DATE', example: '2026-12-01', description: '' },
      { name: 'to', label: '结束业务日', type: 'DATE', example: '2026-12-07', description: '' }
    ]
  },
  {
    id: 'channel_mix',
    name: '商户渠道结构',
    description: '按商户统计渠道',
    sourceFile: 'sql/adhoc/07_channel_mix.sql',
    params: [
      { name: 'merchant_id', label: '商户 ID', type: 'STRING', example: 'M001', description: '' }
    ]
  }
]

let wrapper = null

function deferred() {
  let resolve
  let reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

beforeEach(() => {
  vi.clearAllMocks()
  mocks.queryTemplates.mockResolvedValue(TEMPLATES)
  mocks.renderQueryTemplate.mockImplementation((payload) => {
    if (payload.templateId === 'channel_mix') {
      return Promise.resolve({
        templateId: 'channel_mix',
        sql: `SELECT channel FROM iceberg.lake.silver_orders WHERE merchant_id = '${payload.params.merchant_id}'`
      })
    }
    return Promise.resolve({
      templateId: payload.templateId,
      sql: `SELECT * FROM iceberg.lake.gold_daily_revenue WHERE dt >= DATE '${payload.params.from}' AND dt <= DATE '${payload.params.to}'`
    })
  })
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

function mountDrawer() {
  return mount(QueryTemplateDrawer, {
    props: { modelValue: true },
    global: { stubs: { transition: false, teleport: true } }
  })
}

function actionButton(wrapper, text) {
  return wrapper.findAll('button').find((b) => b.text().replace(/\s+/g, '').includes(text))
}

describe('QueryTemplateDrawer 参数化模板', () => {
  it('加载模板目录并自动渲染默认参数预览', async () => {
    wrapper = mountDrawer()
    await flushPromises()

    expect(mocks.queryTemplates).toHaveBeenCalled()
    expect(mocks.renderQueryTemplate).toHaveBeenCalledWith(
      expect.objectContaining({ templateId: 'daily_revenue' })
    )
    const payload = mocks.renderQueryTemplate.mock.calls[0][0]
    expect(payload.params.from).toMatch(/^\d{4}-\d{2}-\d{2}$/)
    expect(payload.params.to).toMatch(/^\d{4}-\d{2}-\d{2}$/)
    expect(wrapper.text()).toContain('每日营收')
    expect(wrapper.text()).toContain('SELECT * FROM iceberg.lake.gold_daily_revenue')
  })

  it('切换模板后按新参数重新预览，并支持填入并执行', async () => {
    wrapper = mountDrawer()
    await flushPromises()

    const item = wrapper.findAll('.tpl-item').find((node) => node.text().includes('商户渠道结构'))
    await item.trigger('click')
    await flushPromises()
    expect(mocks.renderQueryTemplate).toHaveBeenLastCalledWith({
      templateId: 'channel_mix',
      params: { merchant_id: 'M001' }
    })

    const runButton = actionButton(wrapper, '填入并执行')
    expect(runButton.attributes('disabled')).toBeUndefined()
    await runButton.trigger('click')
    await flushPromises()
    expect(wrapper.emitted('use-sql')[0][0]).toEqual({
      sql: "SELECT channel FROM iceberg.lake.silver_orders WHERE merchant_id = 'M001'",
      run: true
    })
  })

  it('切换模板后旧预览立即失效，新预览返回前不可提交', async () => {
    wrapper = mountDrawer()
    await flushPromises()
    expect(wrapper.text()).toContain('SELECT * FROM iceberg.lake.gold_daily_revenue')

    const pending = deferred()
    mocks.renderQueryTemplate.mockReturnValueOnce(pending.promise)
    const item = wrapper.findAll('.tpl-item').find((node) => node.text().includes('商户渠道结构'))
    await item.trigger('click')
    await flushPromises()

    // 旧模板 SQL 不再显示，按钮禁用不可提交旧值
    expect(wrapper.text()).not.toContain('SELECT * FROM iceberg.lake.gold_daily_revenue')
    expect(wrapper.text()).toContain('正在生成')
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeDefined()
    expect(actionButton(wrapper, '填入查询台').attributes('disabled')).toBeDefined()
    expect(actionButton(wrapper, '复制').attributes('disabled')).toBeDefined()
    await actionButton(wrapper, '填入并执行').trigger('click')
    expect(wrapper.emitted('use-sql')).toBeUndefined()

    pending.resolve({
      templateId: 'channel_mix',
      sql: "SELECT channel FROM iceberg.lake.silver_orders WHERE merchant_id = 'M001'"
    })
    await flushPromises()
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeUndefined()
  })

  it('修改参数后旧预览失效，需重新生成后才能提交', async () => {
    wrapper = mountDrawer()
    await flushPromises()

    const input = wrapper.findComponent({ name: 'ElInput' })
    input.vm.$emit('update:modelValue', '2026-12-31')
    await flushPromises()
    expect(wrapper.text()).not.toContain('DATE \'2026-12-07\'')
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeDefined()

    const pending = deferred()
    mocks.renderQueryTemplate.mockReturnValueOnce(pending.promise)
    input.vm.$emit('change', '2026-12-31')
    await flushPromises()
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeDefined()
    expect(actionButton(wrapper, '生成预览').attributes('disabled')).toBeDefined()

    pending.resolve({
      templateId: 'daily_revenue',
      sql: "SELECT * FROM iceberg.lake.gold_daily_revenue WHERE dt >= DATE '2026-12-31' AND dt <= DATE '2026-12-07'"
    })
    await flushPromises()
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeUndefined()
    expect(wrapper.text()).toContain('DATE \'2026-12-31\'')
  })

  it('渲染失败展示错误提示且禁用填入', async () => {
    const error = new Error('缺少模板参数: from')
    error.code = 'QUERY_SQL_INVALID'
    error.status = 400
    mocks.renderQueryTemplate.mockRejectedValueOnce(error)
    wrapper = mountDrawer()
    await flushPromises()

    expect(wrapper.text()).toContain('缺少模板参数: from')
    expect(actionButton(wrapper, '填入并执行').attributes('disabled')).toBeDefined()
  })
})
