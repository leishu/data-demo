import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  config: vi.fn(),
  queryFavorites: vi.fn(),
  addQueryFavorite: vi.fn(),
  removeQueryFavorite: vi.fn(),
  queryExport: vi.fn(),
  exportApprovals: vi.fn(),
  createExportApproval: vi.fn(),
  prompt: vi.fn(),
  streamQuery: vi.fn(),
  success: vi.fn(),
  error: vi.fn(),
  warning: vi.fn()
}))

const route = { query: {} }

vi.mock('vue-router', () => ({
  useRoute: () => route
}))

vi.mock('@/api', () => ({
  api: {
    config: (...args) => mocks.config(...args),
    queryFavorites: (...args) => mocks.queryFavorites(...args),
    addQueryFavorite: (...args) => mocks.addQueryFavorite(...args),
    removeQueryFavorite: (...args) => mocks.removeQueryFavorite(...args),
    queryExport: (...args) => mocks.queryExport(...args),
    exportApprovals: (...args) => mocks.exportApprovals(...args),
    createExportApproval: (...args) => mocks.createExportApproval(...args)
  },
  streamQuery: (...args) => mocks.streamQuery(...args)
}))

vi.mock('element-plus/es/components/message-box/index.mjs', () => ({
  ElMessageBox: {
    prompt: (...args) => mocks.prompt(...args)
  }
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    success: (...args) => mocks.success(...args),
    error: (...args) => mocks.error(...args),
    warning: (...args) => mocks.warning(...args),
    info: vi.fn()
  }
}))

import QueryView from './QueryView.vue'

const CONFIG = {
  catalog: 'iceberg',
  database: 'lake',
  display: { zone: 'Asia/Shanghai', offsetMinutes: 480 },
  query: { maxRows: 1000, timeoutSeconds: 60, allowWrites: false }
}

const RESULT_COLUMNS = [
  { name: 'dt', type: 'date' },
  { name: 'gmv', type: 'decimal(18,2)' },
  { name: 'orders', type: 'bigint' }
]

function emitStream() {
  mocks.streamQuery.mockImplementation((sql, maxRows, { onEvent } = {}) => {
    onEvent?.({ event: 'meta', data: { columns: RESULT_COLUMNS } })
    onEvent?.({ event: 'rows', data: { rows: [['2026-12-21', '123.45', '10']] } })
    onEvent?.({ event: 'done', data: { rowCount: 1, truncated: false, elapsedMs: 5, stats: '' } })
    return Promise.resolve()
  })
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  route.query = {}
  mocks.config.mockResolvedValue(CONFIG)
  mocks.queryFavorites.mockResolvedValue([])
  mocks.addQueryFavorite.mockResolvedValue({ id: 1, sql: 'select 9' })
  mocks.removeQueryFavorite.mockResolvedValue({ removed: true })
  mocks.queryExport.mockResolvedValue({
    blob: { size: 10 },
    filename: 'query-1.xlsx',
    truncated: false
  })
  mocks.exportApprovals.mockResolvedValue([])
  mocks.createExportApproval.mockResolvedValue({ approvalId: 'approval-1' })
  mocks.prompt.mockResolvedValue({ value: '周报' })
  emitStream()
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

function mountView() {
  return mount(QueryView, {
    attachTo: document.body,
    global: {
      stubs: {
        ResultTable: {
          props: ['result'],
          template: '<div class="result-stub">{{ result.rowCount }} 行</div>'
        },
        ReportChart: { template: '<div class="chart-stub" />', props: ['option'] },
        transition: false
      }
    }
  })
}

describe('QueryView 查询台（P1/P2）', () => {
  it('加载配置与收藏，执行后出现图表切换与导出按钮', async () => {
    wrapper = mountView()
    await flushPromises()

    expect(mocks.config).toHaveBeenCalled()
    expect(mocks.queryFavorites).toHaveBeenCalled()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行'))
    await runButton.trigger('click')
    await flushPromises()

    expect(mocks.streamQuery).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('1 行')
    expect(wrapper.find('.result-stub').exists()).toBe(true)
    expect(wrapper.text()).toContain('柱状图')
    expect(wrapper.text()).toContain('导出 Excel')
  })

  it('收藏当前 SQL 后再点一次取消收藏', async () => {
    wrapper = mountView()
    await flushPromises()

    const favoriteButton = () =>
      wrapper.findAll('button').find((b) => b.text().includes('收藏') && !b.text().includes('历史'))
    await favoriteButton().trigger('click')
    await flushPromises()
    expect(mocks.addQueryFavorite).toHaveBeenCalledTimes(1)
    expect(mocks.addQueryFavorite.mock.calls[0][0].sql).toContain('select')
    expect(mocks.success).toHaveBeenCalledWith('已收藏')

    // 收藏返回的 sql 与当前编辑器不一致时按钮回到「☆ 收藏」；再点一次仍是新增
    mocks.queryFavorites.mockResolvedValue([
      { id: 1, name: '', sqlFp: 'fp', sql: 'select 9', createdMs: 1 }
    ])
    await favoriteButton().trigger('click')
    await flushPromises()
    expect(mocks.addQueryFavorite).toHaveBeenCalledTimes(2)
  })

  it('当前 SQL 与收藏一致时显示已收藏并可取消', async () => {
    const defaultSql = `select dt,
       sum(order_cnt)     as orders,
       sum(gmv)           as gmv,
       sum(refund_amount) as refunded,
       sum(net_revenue)   as net_revenue
from iceberg.lake.gold_daily_revenue
group by dt
order by dt desc`
    mocks.queryFavorites.mockResolvedValue([
      { id: 1, name: '默认', sqlFp: 'fp', sql: defaultSql, createdMs: 1 }
    ])
    wrapper = mountView()
    await flushPromises()

    const cancelButton = wrapper
      .findAll('button')
      .find((b) => b.text().includes('已收藏'))
    expect(cancelButton).toBeTruthy()
    await cancelButton.trigger('click')
    await flushPromises()
    expect(mocks.removeQueryFavorite).toHaveBeenCalledWith(1)
    expect(mocks.success).toHaveBeenCalledWith('已取消收藏')
  })

  it('导出 Excel 先提交二次审批申请并提示等待批准', async () => {
    wrapper = mountView()
    await flushPromises()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行'))
    await runButton.trigger('click')
    await flushPromises()

    const exportButton = wrapper.findAll('button').find((b) => b.text().includes('导出 Excel'))
    await exportButton.trigger('click')
    await flushPromises()
    expect(mocks.prompt).toHaveBeenCalledTimes(1)
    expect(mocks.createExportApproval).toHaveBeenCalledTimes(1)
    expect(mocks.createExportApproval.mock.calls[0][0]).toMatchObject({
      exportType: 'QUERY',
      reason: '周报'
    })
    expect(mocks.createExportApproval.mock.calls[0][0].sql).toContain('select')
    expect(mocks.queryExport).not.toHaveBeenCalled()
    expect(mocks.success.mock.calls[0][0]).toContain('已提交')
  })

  it('已有同 SQL 的已批准审批单时直接带审批号下载', async () => {
    const { auth } = await import('@/auth')
    const { rememberApprovalRequest } = await import('@/exportApprovals')
    auth.user = 'viewer'
    mocks.exportApprovals.mockResolvedValue([{
      approvalId: 'approval-ok',
      status: 'APPROVED',
      exportType: 'QUERY',
      requester: 'viewer',
      expiresMs: Date.now() + 60000
    }])
    wrapper = mountView()
    await flushPromises()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行'))
    await runButton.trigger('click')
    await flushPromises()
    const sql = mocks.streamQuery.mock.calls[0][0]
    rememberApprovalRequest('approval-ok', { sql, maxRows: 500 })

    const exportButton = wrapper.findAll('button').find((b) => b.text().includes('导出 Excel'))
    await exportButton.trigger('click')
    await flushPromises()
    expect(mocks.queryExport).toHaveBeenCalledTimes(1)
    expect(mocks.queryExport.mock.calls[0][2]).toBe('approval-ok')
    expect(mocks.success).toHaveBeenCalledWith('已导出带水印 Excel')
  })

  it('切换到柱状图后渲染图表', async () => {
    wrapper = mountView()
    await flushPromises()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行'))
    await runButton.trigger('click')
    await flushPromises()
    expect(wrapper.find('.result-stub').exists()).toBe(true)

    const barLabel = wrapper.findAll('span').find((node) => node.text() === '柱状图')
    await barLabel.trigger('click')
    await flushPromises()
    expect(wrapper.find('.chart-stub').exists()).toBe(true)
  })

  it('抽屉 use-sql 事件会填入 SQL 并自动执行', async () => {
    wrapper = mountView()
    await flushPromises()

    const drawer = wrapper.findComponent({ name: 'QueryHistoryDrawer' })
    await drawer.vm.$emit('use-sql', { sql: 'select 9', run: true })
    await flushPromises()

    expect(mocks.streamQuery).toHaveBeenCalledTimes(1)
    expect(mocks.streamQuery.mock.calls[0][0]).toBe('select 9')
  })

  it('导出使用执行时的 SQL 与 maxRows 快照，不受之后改下拉影响', async () => {
    wrapper = mountView()
    await flushPromises()

    const runButton = wrapper.findAll('button').find((b) => b.text().includes('执行'))
    await runButton.trigger('click')
    await flushPromises()
    expect(mocks.streamQuery.mock.calls[0][1]).toBe(500)

    const select = wrapper.findComponent({ name: 'ElSelect' })
    select.vm.$emit('update:modelValue', 1000)
    await flushPromises()

    const exportButton = wrapper.findAll('button').find((b) => b.text().includes('导出 Excel'))
    await exportButton.trigger('click')
    await flushPromises()
    expect(mocks.createExportApproval.mock.calls[0][0].maxRows).toBe(500)
  })

  it('带注释与末尾分号的 SQL 也能匹配到已收藏状态并取消', async () => {
    route.query = { sql: '-- 我的注释\nselect 9;  ' }
    mocks.queryFavorites.mockResolvedValue([
      { id: 1, name: '', sqlFp: 'fp', sql: 'select 9', createdMs: 1 }
    ])
    wrapper = mountView()
    await flushPromises()

    const cancelButton = wrapper.findAll('button').find((b) => b.text().includes('已收藏'))
    expect(cancelButton).toBeTruthy()
    await cancelButton.trigger('click')
    await flushPromises()
    expect(mocks.removeQueryFavorite).toHaveBeenCalledWith(1)
  })

  it('收藏读取失败时工具栏提示状态未知并可重试', async () => {
    mocks.queryFavorites.mockRejectedValueOnce(new Error('收藏存储不可用'))
    wrapper = mountView()
    await flushPromises()

    const retryButton = wrapper.findAll('button').find((b) => b.text().includes('收藏状态未知'))
    expect(retryButton).toBeTruthy()
    expect(wrapper.findAll('button').some((b) => b.text().includes('☆ 收藏'))).toBe(true)

    mocks.queryFavorites.mockResolvedValueOnce([
      { id: 1, name: '默认', sqlFp: 'fp', sql: 'select 1', createdMs: 1 }
    ])
    await retryButton.trigger('click')
    await flushPromises()
    expect(mocks.queryFavorites).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).not.toContain('收藏状态未知')
  })

  it('查询执行中从抽屉再执行时提示等待，不静默丢弃', async () => {
    let resolveStream
    mocks.streamQuery.mockImplementationOnce(
      () => new Promise((resolve) => {
        resolveStream = resolve
      })
    )
    wrapper = mountView()
    await flushPromises()

    await wrapper.findAll('button').find((b) => b.text().includes('执行')).trigger('click')
    await flushPromises()
    const drawer = wrapper.findComponent({ name: 'QueryHistoryDrawer' })
    await drawer.vm.$emit('use-sql', { sql: 'select 9', run: true })
    await flushPromises()

    expect(mocks.streamQuery).toHaveBeenCalledTimes(1)
    expect(mocks.warning).toHaveBeenCalledWith('已填入查询台；当前查询仍在执行，请结束后再点执行')
    resolveStream()
    await flushPromises()
  })
})
