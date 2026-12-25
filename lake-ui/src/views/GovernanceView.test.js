import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  dqLatest: vi.fn(),
  dqChecks: vi.fn(),
  dqResults: vi.fn(),
  dqTrend: vi.fn(),
  governanceAssets: vi.fn(),
  lineage: vi.fn(),
  retentionAudit: vi.fn(),
  dqThresholds: vi.fn(),
  updateDqThreshold: vi.fn(),
  resetDqThreshold: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    dqLatest: (...args) => mocks.dqLatest(...args),
    dqChecks: (...args) => mocks.dqChecks(...args),
    dqResults: (...args) => mocks.dqResults(...args),
    dqTrend: (...args) => mocks.dqTrend(...args),
    governanceAssets: (...args) => mocks.governanceAssets(...args),
    lineage: (...args) => mocks.lineage(...args),
    retentionAudit: (...args) => mocks.retentionAudit(...args),
    dqThresholds: (...args) => mocks.dqThresholds(...args),
    updateDqThreshold: (...args) => mocks.updateDqThreshold(...args),
    resetDqThreshold: (...args) => mocks.resetDqThreshold(...args)
  }
}))

import GovernanceView from './GovernanceView.vue'
import { auth } from '@/auth'

function checksPayload() {
  return Array.from({ length: 12 }, (_, index) => ({
    name: index === 0 ? 'silver_unique' : `check_${index}`,
    label: index === 0 ? '订单号唯一性' : `检查 ${index}`,
    severity: index === 0 ? 'ERROR' : 'WARN',
    scope: 'DAY',
    source: 'silver',
    table: 'silver_orders',
    threshold: 0,
    owner: '数据平台组'
  }))
}

function latestPayload() {
  return [
    {
      runId: 'r-1',
      snapshotId: '893',
      check: 'silver_unique',
      scope: 'DAY',
      severity: 'ERROR',
      observed: 6,
      threshold: 0,
      detail: '重复订单号：DQ-DUP×3',
      checkedMs: 1766462700000,
      logicalDate: '2026-12-23',
      passed: false
    },
    {
      runId: 'r-1',
      snapshotId: '893',
      check: 'silver_not_null',
      scope: 'DAY',
      severity: 'ERROR',
      observed: 0,
      threshold: 0,
      detail: '范围 2026-12-23',
      checkedMs: 1766462700000,
      logicalDate: '2026-12-23',
      passed: true
    }
  ]
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  mocks.dqLatest.mockResolvedValue(latestPayload())
  mocks.dqChecks.mockResolvedValue(checksPayload())
  mocks.dqResults.mockResolvedValue({ items: [], total: 0, offset: 0, limit: 20 })
  mocks.governanceAssets.mockResolvedValue([])
  mocks.lineage.mockResolvedValue({
    upstream: [],
    downstream: [],
    columns: [],
    runs: { items: [], total: 0, offset: 0, limit: 10 }
  })
  mocks.retentionAudit.mockResolvedValue({ items: [], total: 0, offset: 0, limit: 20 })
  mocks.dqThresholds.mockResolvedValue([
    {
      check: 'silver_unique',
      label: '订单号唯一性',
      severity: 'ERROR',
      scope: 'DAY',
      table: 'silver_orders',
      owner: '数据平台组',
      defaultThreshold: 0,
      effectiveThreshold: 0.05,
      overridden: true,
      reason: '允许上游少量重复',
      updatedBy: 'operator',
      updatedMs: 1766462700000
    }
  ])
  mocks.updateDqThreshold.mockResolvedValue({})
  mocks.resetDqThreshold.mockResolvedValue({})
  auth.roles = []
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('GovernanceView 质量看板', () => {
  it('汇总按注册表分母展示总数、通过、失败与未检查', async () => {
    wrapper = mount(GovernanceView, {
      attachTo: document.body,
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    const text = wrapper.text()
    expect(text).toContain('共 12 项')
    expect(text).toContain('通过 1')
    expect(text).toContain('失败 1')
    expect(text).toContain('未检查 10')
    expect(text).toContain('silver_unique')
    expect(text).toContain('重复订单号：DQ-DUP×3')
    expect(text).toContain('r-1')
  })

  it('/dq/checks 失败进入错误态，不渲染「共 0 项」的错误汇总', async () => {
    mocks.dqChecks.mockRejectedValueOnce(new Error('注册表读取失败'))
    wrapper = mount(GovernanceView, {
      attachTo: document.body,
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    expect(wrapper.text()).toContain('读不到质量检查结果')
    expect(wrapper.text()).not.toContain('共 0 项')
  })

  it('BATCH 角色可打开阈值设置并按理由保存覆盖阈值', async () => {
    auth.roles = ['BATCH']
    wrapper = mount(GovernanceView, {
      attachTo: document.body,
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    const openButton = wrapper.findAll('button').find((btn) => btn.text().includes('阈值设置'))
    expect(openButton).toBeTruthy()
    await openButton.trigger('click')
    await flushPromises()
    expect(mocks.dqThresholds).toHaveBeenCalled()
    expect(document.body.textContent).toContain('质量检查阈值设置')
    expect(document.body.textContent).toContain('允许上游少量重复')

    wrapper.vm.thresholdForm = {
      check: 'silver_unique',
      label: '订单号唯一性',
      threshold: '0.1',
      reason: '调高阈值'
    }
    await wrapper.vm.saveThreshold()
    expect(mocks.updateDqThreshold).toHaveBeenCalledWith('silver_unique', {
      threshold: 0.1,
      reason: '调高阈值'
    })

    // 正在编辑同一项时点「恢复默认」：成功后会清空残留表单，防止再点保存重新覆盖
    wrapper.vm.thresholdForm = {
      check: 'silver_unique',
      label: '订单号唯一性',
      threshold: '0.1',
      reason: '旧表单'
    }
    await wrapper.vm.resetThreshold({ check: 'silver_unique', label: '订单号唯一性', defaultThreshold: 0 })
    expect(wrapper.vm.thresholdForm.check).toBe('')
  })

  it('只有最新状态模式合并元信息列，历史明细逐行不合并', async () => {
    wrapper = mount(GovernanceView, {
      attachTo: document.body,
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    expect(wrapper.vm.dqSpanMethod({ rowIndex: 1, column: { property: 'runId' } }))
      .toEqual({ rowspan: 0, colspan: 1 })

    wrapper.vm.dqViewMode = 'history'
    await flushPromises()
    expect(wrapper.vm.dqSpanMethod({ rowIndex: 1, column: { property: 'runId' } }))
      .toEqual({ rowspan: 1, colspan: 1 })
  })

  it('资产档案表展示保留天数、SLA、文件数/快照数、大小与最近提交时间', async () => {
    mocks.governanceAssets.mockResolvedValue([{
      table: 'bronze_orders', owner: '数据平台组', domain: '交易', layer: 'ODS',
      sensitivity: 'SENSITIVE', sensitivityLabel: '敏感', retentionDays: 90,
      freshnessSlaHours: 26, description: '订单原始明细', exists: true, registered: true,
      metrics: {
        fileCount: 12, avgFileSizeBytes: 1024 * 1024,
        totalSizeBytes: 12 * 1024 * 1024, snapshotCount: 8, lastCommittedMs: 1766462700000
      },
      freshness: { status: 'OK', lastUpdatedMs: 1766462700000, hoursSinceUpdate: 6.2 }
    }])
    wrapper = mount(GovernanceView, {
      attachTo: document.body,
      global: { directives: { loading: {} } }
    })
    await flushPromises()

    const text = wrapper.text()
    for (const kw of ['保留天数', '90d', 'SLA', '26h', '文件数', '12', '快照数', '8',
      '平均文件大小', '1.0 MB', '总大小', '12.0 MB', '最近提交', '订单原始明细']) {
      expect(text).toContain(kw)
    }
  })
})
