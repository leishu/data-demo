import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  governanceOverview: vi.fn(),
  push: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    governanceOverview: (...args) => mocks.governanceOverview(...args)
  }
}))

vi.mock('vue-router', () => ({
  useRouter: () => ({ push: (...args) => mocks.push(...args) })
}))

import OverviewView from './OverviewView.vue'

const PAYLOAD = {
  assets: {
    total: 3, registered: 3, unregistered: 0,
    ok: 1, warn: 1, breach: 1, unknown: 0,
    items: [
      {
        table: 'bronze_orders', owner: '数据平台组', sensitivityLabel: '敏感', registered: true,
        retentionDays: 90, freshnessSlaHours: 26, freshnessStatus: 'OK',
        hoursSinceUpdate: 6.2, lastUpdatedMs: 1766462700000,
        fileCount: 12, snapshotCount: 8, totalSizeBytes: 12288, description: '订单原始明细'
      },
      {
        table: 'gold_daily_revenue', owner: '数据平台组', sensitivityLabel: '公开', registered: true,
        retentionDays: 30, freshnessSlaHours: 26, freshnessStatus: 'BREACH',
        hoursSinceUpdate: 82.0, lastUpdatedMs: 1765800000000,
        fileCount: 4, snapshotCount: 3, totalSizeBytes: 4096, description: '日汇总'
      }
    ]
  },
  quality: {
    totalChecks: 12, passed: 10, failed: 1, unobserved: 1,
    failedChecks: [{ check: 'silver_unique', severity: 'ERROR', observed: 6, threshold: 0,
      detail: '重复订单号', runId: 'r-1', checkedMs: 1766462700000 }]
  },
  retention: {
    recentEvents: 4, dryRunEvents: 3, executedEvents: 1, affectedRows: 18420, latest: []
  },
  audit: {
    degraded: false, source: 'db', recentEvents: 200, recentErrors: 1, recentDenied: 2
  },
  alerts: [
    { severity: 'ERROR', source: '数据质量', title: 'silver_unique 检查失败', detail: '重复订单号', route: '/governance' },
    { severity: 'WARN', source: '资产新鲜度', title: 'gold_daily_revenue 偏旧', detail: '82.0h / 26h', route: '/governance' }
  ],
  degraded: { assets: false, quality: false, retention: false, audit: false }
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  mocks.governanceOverview.mockResolvedValue(PAYLOAD)
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('OverviewView 治理总览', () => {
  it('展示 KPI、进度条与异常清单，并支持下钻', async () => {
    wrapper = mount(OverviewView, {
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    const text = wrapper.text()
    expect(text).toContain('纳管资产')
    expect(text).toContain('新鲜度超期 / 偏旧')
    expect(text).toContain('质量检查失败')
    expect(text).toContain('保留清理执行')
    expect(text).toContain('审计异常')
    expect(text).toContain('3 条')
    expect(text).toContain('6.2h / 26h')
    expect(text).toContain('82.0h / 26h')
    expect(text).toContain('1 严重')
    expect(text).toContain('1 提醒')
    expect(text).toContain('silver_unique 检查失败')

    wrapper.vm.go('/audit')
    expect(mocks.push).toHaveBeenCalledWith('/audit')
  })

  it('按严重级别筛选告警', async () => {
    wrapper = mount(OverviewView, {
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    wrapper.vm.severityFilter = 'ERROR'
    await flushPromises()
    expect(wrapper.vm.alerts).toHaveLength(1)
    expect(wrapper.vm.alerts[0].severity).toBe('ERROR')
  })

  it('子项降级时展示提示且不影响其它卡片', async () => {
    mocks.governanceOverview.mockResolvedValue({
      ...PAYLOAD,
      audit: { degraded: true, source: 'buffer', recentEvents: 20, recentErrors: 0, recentDenied: 0 },
      degraded: { assets: false, quality: false, retention: false, audit: true }
    })
    wrapper = mount(OverviewView, {
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    expect(wrapper.text()).toContain('部分子项读失败已兜底为空')
    expect(wrapper.text()).toContain('审计库（降级到内存缓冲）')
    expect(wrapper.text()).toContain('降级')
    expect(wrapper.text()).toContain('纳管资产')
  })

  it('接口失败进入错误态', async () => {
    mocks.governanceOverview.mockRejectedValue(new Error('服务不可用'))
    wrapper = mount(OverviewView, {
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    expect(wrapper.text()).toContain('读不到治理总览')
  })
})
