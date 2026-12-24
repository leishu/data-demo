import { reactive } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  pipelineCalendar: vi.fn(),
  pipelineDay: vi.fn(),
  pipelineAlerts: vi.fn(),
  evaluatePipelineAlerts: vi.fn(),
  ackPipelineAlert: vi.fn(),
  replace: vi.fn(() => Promise.resolve()),
  success: vi.fn(),
  error: vi.fn(),
  info: vi.fn(),
  warning: vi.fn()
}))

const route = reactive({ path: '/pipeline', query: {} })

vi.mock('vue-router', () => ({
  useRoute: () => route,
  useRouter: () => ({ replace: mocks.replace })
}))

vi.mock('@/api', () => ({
  api: {
    pipelineCalendar: (...args) => mocks.pipelineCalendar(...args),
    pipelineDay: (...args) => mocks.pipelineDay(...args),
    pipelineAlerts: (...args) => mocks.pipelineAlerts(...args),
    evaluatePipelineAlerts: (...args) => mocks.evaluatePipelineAlerts(...args),
    ackPipelineAlert: (...args) => mocks.ackPipelineAlert(...args)
  }
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    success: (...args) => mocks.success(...args),
    error: (...args) => mocks.error(...args),
    info: (...args) => mocks.info(...args),
    warning: (...args) => mocks.warning(...args)
  }
}))

import PipelineView from './PipelineView.vue'
import { auth } from '@/auth'

function calendarPayload() {
  return {
    source: 'orders',
    from: '2026-12-01',
    to: '2026-12-10',
    generatedAt: '2026-12-11T08:00:00Z',
    view: 'MATRIX',
    kpi: { today: {}, range: { bizDates: 1 }, scan: {} },
    warnings: [],
    scanReminders: [],
    calendar: { weeks: [] },
    days: [
      {
        date: '2026-12-10',
        future: false,
        overdue: false,
        cells: [
          { layer: 'LANDING', status: 'OK', files: 1, bytes: 100, ready: true, rounds: 1, checkedAt: '2026-12-10T08:00:00Z', stale: false },
          { layer: 'ODS', status: 'OK', ingestRows: 1, batches: 1, bizRows: 1 },
          { layer: 'DWD', status: 'OK', rows: 1, lastUpdatedMs: 1700000000000 },
          { layer: 'ADS', status: 'OK', rows: 1, orderCnt: 1, gmv: 10, lastUpdatedMs: 1700000000000 }
        ],
        run: { count: 1, failed: false, lastStatus: 'SUCCEEDED' },
        dq: { status: 'PASS', checks: 12, failed: 0 }
      }
    ]
  }
}

function alertList() {
  return {
    source: 'orders',
    from: '2026-12-01',
    to: '2026-12-10',
    generatedAt: '2026-12-11T08:00:00Z',
    evaluateEnabled: true,
    evaluationSeconds: 300,
    warnings: [],
    counts: { total: 1, open: 1, acked: 0, resolved: 0, critical: 1, warning: 0 },
    alerts: [
      {
        id: 'alert-1',
        type: 'OVERDUE',
        severity: 'CRITICAL',
        source: 'orders',
        logicalDate: '2026-12-10',
        layer: 'LANDING',
        owner: 'data-ops',
        status: 'OPEN',
        message: '应到未到',
        detail: 'detail',
        firstSeenMs: 1700000000000,
        lastSeenMs: 1700000000000,
        notifyStatus: 'LOGGED'
      }
    ]
  }
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  route.query = {}
  auth.roles = ['QUERY', 'BATCH']
  mocks.pipelineCalendar.mockResolvedValue(calendarPayload())
  mocks.pipelineDay.mockResolvedValue({})
  mocks.pipelineAlerts.mockResolvedValue(alertList())
  mocks.evaluatePipelineAlerts.mockResolvedValue(alertList())
  mocks.ackPipelineAlert.mockResolvedValue({ ...alertList().alerts[0], status: 'ACKED', ackedBy: 'operator' })
  document.body.innerHTML = ''
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('PipelineView 告警历史卡片', () => {
  it('按当前日历窗口拉取告警并支持确认后刷新', async () => {
    wrapper = mount(PipelineView, { attachTo: document.body, global: { stubs: { transition: false } } })
    await flushPromises()

    expect(mocks.pipelineAlerts).toHaveBeenCalled()
    const firstCall = mocks.pipelineAlerts.mock.calls[0][0]
    expect(firstCall).toMatchObject({ from: '2026-12-01', to: '2026-12-10', source: 'orders', limit: 50 })
    expect(wrapper.text()).toContain('告警历史')
    expect(wrapper.text()).toContain('未确认 1')
    expect(wrapper.text()).toContain('应到未到')

    const ackButton = wrapper.findAll('button').find((button) => button.text().trim() === '确认')
    expect(ackButton).toBeTruthy()
    await ackButton.trigger('click')
    await flushPromises()
    expect(mocks.ackPipelineAlert).toHaveBeenCalledWith('alert-1')
    expect(mocks.pipelineAlerts.mock.calls.length).toBeGreaterThanOrEqual(2)
  })

  it('立即评估后按当前窗口重查，而不是套用评估接口默认窗口', async () => {
    wrapper = mount(PipelineView, { attachTo: document.body, global: { stubs: { transition: false } } })
    await flushPromises()
    const before = mocks.pipelineAlerts.mock.calls.length

    const evaluateButton = wrapper.findAll('button').find((button) => button.text().includes('立即评估'))
    expect(evaluateButton).toBeTruthy()
    await evaluateButton.trigger('click')
    await flushPromises()

    expect(mocks.evaluatePipelineAlerts).toHaveBeenCalledTimes(1)
    const reloadedCalls = mocks.pipelineAlerts.mock.calls.slice(before)
    expect(reloadedCalls.length).toBeGreaterThanOrEqual(1)
    expect(reloadedCalls[reloadedCalls.length - 1][0]).toMatchObject({
      from: '2026-12-01',
      to: '2026-12-10',
      source: 'orders'
    })
  })

  it('评估接口返回 warnings 时提示降级而不是成功', async () => {
    wrapper = mount(PipelineView, { attachTo: document.body, global: { stubs: { transition: false } } })
    await flushPromises()
    mocks.success.mockClear()
    mocks.warning.mockClear()
    mocks.evaluatePipelineAlerts.mockResolvedValueOnce({
      ...alertList(),
      warnings: ['监控部分层未读到，本次跳过告警归并（不消解已有告警）']
    })
    await wrapper.findAll('button').find((button) => button.text().includes('立即评估')).trigger('click')
    await flushPromises()
    expect(mocks.warning).toHaveBeenCalledWith(expect.stringContaining('评估已执行但存在降级'))
    expect(mocks.success).not.toHaveBeenCalled()
  })

  it('关闭告警评估时禁用立即评估按钮', async () => {
    mocks.pipelineAlerts.mockResolvedValue({ ...alertList(), evaluateEnabled: false })
    wrapper = mount(PipelineView, { attachTo: document.body, global: { stubs: { transition: false } } })
    await flushPromises()
    const evaluateButton = wrapper.findAll('button').find((button) => button.text().includes('立即评估'))
    expect(evaluateButton.attributes('disabled')).toBeDefined()
  })
})
