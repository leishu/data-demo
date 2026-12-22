import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  reportOverview: vi.fn(),
  reportMerchants: vi.fn(),
  reportCategories: vi.fn(),
  warning: vi.fn(),
  error: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    reportOverview: (...args) => mocks.reportOverview(...args),
    reportMerchants: (...args) => mocks.reportMerchants(...args),
    reportCategories: (...args) => mocks.reportCategories(...args)
  }
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    warning: (...args) => mocks.warning(...args),
    error: (...args) => mocks.error(...args),
    success: vi.fn(),
    info: vi.fn()
  }
}))

import ReportView from './ReportView.vue'

function overviewPayload() {
  return {
    from: '2026-12-15',
    to: '2026-12-21',
    previousFrom: '2026-12-08',
    previousTo: '2026-12-14',
    rangeDays: 7,
    latestDt: '2026-12-21',
    dataUpdatedAt: '2026-12-21T02:31:00Z',
    dataLagDays: 2,
    currency: 'CNY',
    kpis: {
      gmv: { value: '1345000.00', dailyAvg: '192142.86', previous: '1100000.00', deltaRatio: 0.2227 },
      netRevenue: { value: '1200000.00', dailyAvg: '171428.57', previous: '1050000.00', deltaRatio: 0.1429 },
      orders: {
        value: 2841,
        dailyAvg: '405.86',
        previous: 2650,
        deltaRatio: 0.0721,
        buyerVisits: 2103,
        buyerVisitsDailyAvg: '300.43'
      },
      refundRate: { value: 0.0281, previous: 0.0312, deltaPp: -0.31 }
    },
    trend: [
      { dt: '2026-12-15', gmv: '170000.00', netRevenue: '165000.00', refundRate: 0.031 },
      { dt: '2026-12-16', gmv: null, netRevenue: null, refundRate: null },
      { dt: '2026-12-21', gmv: '134500.00', netRevenue: '129800.00', refundRate: 0.035 }
    ],
    topMerchants: [{ merchantId: 'M001', gmv: '320000.00', share: 0.2593 }],
    categories: [
      { category: '数码家电', gmv: '520000.00', share: 0.4213 },
      { category: '服饰鞋包', gmv: '210000.00', share: 0.1702 }
    ],
    categoryOther: { gmv: '81000.00', share: 0.0656 },
    daily: [
      {
        dt: '2026-12-21',
        gmv: '134500.00',
        netRevenue: '129800.00',
        orders: 310,
        buyerVisits: 268,
        refundRate: 0.035
      },
      { dt: '2026-12-16', gmv: null, netRevenue: null, orders: null, buyerVisits: null, refundRate: null }
    ]
  }
}

let wrapper = null

function emitPickerChange(picker, value) {
  const handler = picker.vm.$?.vnode?.props?.onChange
  if (typeof handler === 'function') handler(value)
  else picker.vm.$emit('change', value)
}

beforeEach(() => {
  vi.clearAllMocks()
  mocks.reportOverview.mockResolvedValue(overviewPayload())
  mocks.reportMerchants.mockResolvedValue({ items: [{ merchantId: 'M001' }, { merchantId: 'M002' }], hasMore: false })
  mocks.reportCategories.mockResolvedValue({ items: [{ category: '数码家电' }], hasMore: false })
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('ReportView 经营总览', () => {
  it('首次进入请求近 7 天并渲染 KPI、趋势占位、排行、品类与明细', async () => {
    wrapper = mount(ReportView, {
      attachTo: document.body,
      global: {
        stubs: {
          ReportChart: { template: '<div class="chart-stub" />' },
          transition: false
        }
      }
    })
    await flushPromises()

    expect(mocks.reportOverview).toHaveBeenCalledTimes(1)
    expect(mocks.reportOverview.mock.calls[0][0]).toEqual({ rangeDays: 7 })
    expect(mocks.reportMerchants).toHaveBeenCalledWith({ keyword: '', limit: 50, offset: 0 })
    expect(mocks.reportCategories).toHaveBeenCalledWith({ keyword: '', limit: 100, offset: 0 })

    const text = wrapper.text()
    expect(text).toContain('GMV 成交总额')
    expect(text).toContain('¥134.5 万')
    expect(text).toContain('日均下单人次 300.43')
    expect(text).toContain('2.81%')
    expect(text).toContain('数据可能滞后（若存在停业/无业务日可忽略）')
    expect(text).toContain('M001')
    expect(text).toContain('数码家电')
    expect(text).toContain('其他')
    expect(text).toContain('2026-12-21')
    expect(text).toContain('下单人次为按分组人次求和，跨日/跨品类不去重')
    expect(wrapper.find('.chart-stub').exists()).toBe(true)

    // 明细表：缺失日 2026-12-16 六个指标都显示 —，不显示成 0
    const rows = wrapper.findAll('.el-table__body tbody tr')
    expect(rows.length).toBeGreaterThanOrEqual(2)
    const missingRow = rows.find((row) => row.text().includes('2026-12-16'))
    expect(missingRow).toBeTruthy()
    expect(missingRow.text()).toContain('—')
    expect(missingRow.text()).not.toContain('¥0.00')
  })

  it('报表查询失败展示错误提示与重试按钮，不暴露内部细节', async () => {
    const error = new Error('查询引擎暂不可用')
    error.code = 'QUERY_ENGINE_UNAVAILABLE'
    error.status = 503
    error.retryable = true
    mocks.reportOverview.mockRejectedValue(error)
    wrapper = mount(ReportView, {
      attachTo: document.body,
      global: {
        stubs: {
          ReportChart: { template: '<div class="chart-stub" />' },
          transition: false
        }
      }
    })
    await flushPromises()
    expect(wrapper.text()).toContain('经营报表查询失败')
    expect(wrapper.text()).toContain('QUERY_ENGINE_UNAVAILABLE')
    expect(wrapper.text()).toContain('重试')
  })

  it('自定义区间超过366天回退到上一个合法区间且不改变已加载数据', async () => {
    wrapper = mount(ReportView, {
      attachTo: document.body,
      global: { stubs: { ReportChart: { template: '<div class="chart-stub" />' }, transition: false } }
    })
    await flushPromises()
    const picker = wrapper.findComponent({ name: 'ElDatePicker' })
    expect(picker.exists()).toBe(true)

    emitPickerChange(picker, ['2026-12-01', '2026-12-20'])
    await flushPromises()
    expect(mocks.reportOverview).toHaveBeenLastCalledWith(
      { from: '2026-12-01', to: '2026-12-20' },
      expect.any(AbortSignal)
    )
    const callsAfterValid = mocks.reportOverview.mock.calls.length
    mocks.warning.mockClear()

    emitPickerChange(picker, ['2024-01-01', '2026-01-01'])
    await flushPromises()

    expect(mocks.warning).toHaveBeenCalledWith('自定义业务日区间最大 366 天，请缩短范围')
    expect(mocks.reportOverview.mock.calls.length).toBe(callsAfterValid)
    expect(picker.props('modelValue')).toEqual(['2026-12-01', '2026-12-20'])
    expect(wrapper.text()).toContain('2026-12-15 ~ 2026-12-21')
  })

  it('单商户筛选隐藏排行并展示筛选摘要', async () => {
    wrapper = mount(ReportView, {
      attachTo: document.body,
      global: { stubs: { ReportChart: { template: '<div class="chart-stub" />' }, transition: false } }
    })
    await flushPromises()
    const select = wrapper.findAllComponents({ name: 'ElSelect' })[0]
    select.vm.$emit('update:modelValue', 'M001')
    select.vm.$emit('change', 'M001')
    await new Promise((resolve) => setTimeout(resolve, 300))
    await flushPromises()

    expect(mocks.reportOverview).toHaveBeenLastCalledWith(
      { rangeDays: 7, merchantId: 'M001' },
      expect.any(AbortSignal)
    )
    expect(wrapper.text()).toContain('已按单商户筛选，隐藏商户排行')
    expect(wrapper.text()).toContain('当前筛选：商户 M001')
    expect(wrapper.find('.rank-list').exists()).toBe(false)
  })

  it('下拉限流返回429时给出提示且加载更多分页并缓存关键字结果', async () => {
    mocks.reportMerchants.mockImplementation(({ keyword, offset }) => {
      if (keyword === 'M') {
        return Promise.resolve({ items: [{ merchantId: 'M001' }], hasMore: false })
      }
      return Promise.resolve({
        items: offset === 0 ? [{ merchantId: 'M001' }, { merchantId: 'M002' }] : [{ merchantId: 'M003' }],
        hasMore: offset === 0
      })
    })
    wrapper = mount(ReportView, {
      attachTo: document.body,
      global: { stubs: { ReportChart: { template: '<div class="chart-stub" />' }, transition: false } }
    })
    await flushPromises()
    const select = wrapper.findAllComponents({ name: 'ElSelect' })[0]

    await wrapper.find('.filter-select .el-select__wrapper').trigger('click')
    await flushPromises()
    const moreButton = Array.from(document.body.querySelectorAll('button'))
      .find((button) => button.textContent.includes('加载更多'))
    expect(moreButton).toBeTruthy()
    moreButton.click()
    await flushPromises()
    expect(mocks.reportMerchants).toHaveBeenCalledWith({ keyword: '', limit: 50, offset: 2 })

    const callsBeforeSearch = mocks.reportMerchants.mock.calls.length
    select.props('remoteMethod')('M')
    await new Promise((resolve) => setTimeout(resolve, 300))
    await flushPromises()
    expect(mocks.reportMerchants.mock.calls.length).toBe(callsBeforeSearch + 1)
    select.props('remoteMethod')('M')
    await new Promise((resolve) => setTimeout(resolve, 300))
    await flushPromises()
    expect(mocks.reportMerchants.mock.calls.length).toBe(callsBeforeSearch + 1)

    mocks.warning.mockClear()
    mocks.reportMerchants.mockRejectedValueOnce(Object.assign(new Error('请求过于频繁'), {
      code: 'REQUEST_RATE_LIMITED',
      status: 429
    }))
    select.props('remoteMethod')('RATE')
    await new Promise((resolve) => setTimeout(resolve, 300))
    await flushPromises()
    expect(mocks.warning).toHaveBeenCalledWith('搜索过于频繁，请稍后再试')

    mocks.error.mockClear()
    mocks.reportMerchants.mockRejectedValueOnce(Object.assign(new Error('网络中断，请重试'), {
      code: 'CLIENT_NETWORK',
      status: 0
    }))
    select.props('remoteMethod')('FAIL')
    await new Promise((resolve) => setTimeout(resolve, 300))
    await flushPromises()
    expect(mocks.error).toHaveBeenCalledWith('网络中断，请重试')
  })
})
