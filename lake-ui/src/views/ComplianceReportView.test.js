import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  auditReportExport: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    auditReportExport: (...args) => mocks.auditReportExport(...args)
  }
}))

import ComplianceReportView from './ComplianceReportView.vue'
import { auth } from '@/auth'

function findButton(wrapper, label) {
  return wrapper.findAll('button').find((btn) => btn.text().includes(label))
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  auth.roles = ['AUDITOR']
  mocks.auditReportExport.mockResolvedValue({
    blob: new Blob(['{"events":[]}'], { type: 'application/json' }),
    filename: 'compliance-report-2026-12-01-2026-12-07.json',
    truncated: false
  })
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('ComplianceReportView 合规报告导出', () => {
  it('默认选中三章节并导出 json，展示生成结果', async () => {
    wrapper = mount(ComplianceReportView)
    await flushPromises()

    expect(wrapper.text()).toContain('审计事件明细')
    expect(wrapper.text()).toContain('哈希链校验结果')
    expect(wrapper.text()).toContain('原文访问记录')
    expect(wrapper.text()).toContain('不含 SQL 原文')
    expect(wrapper.text()).toContain('单章节各上限 5000 行')
    expect(wrapper.text()).toContain('哈希链校验结果不受该上限影响')

    await findButton(wrapper, '生成并下载报告').trigger('click')
    await flushPromises()

    expect(mocks.auditReportExport).toHaveBeenCalledWith(expect.objectContaining({
      parts: ['events', 'verify', 'textAccess'],
      format: 'json'
    }))
    expect(wrapper.text()).toContain('已生成合规报告')
    expect(wrapper.text()).toContain('compliance-report-2026-12-01-2026-12-07.json')
  })

  it('超 366 天窗口时禁用生成', async () => {
    wrapper = mount(ComplianceReportView)
    await flushPromises()

    wrapper.vm.from = '2025-01-01'
    wrapper.vm.to = '2026-12-01'
    await flushPromises()

    expect(wrapper.vm.windowValid).toBe(false)
    expect(findButton(wrapper, '生成并下载报告').attributes('disabled')).toBeDefined()
  })

  it('403 时给出 AUDITOR 权限提示并展示错误态', async () => {
    auth.roles = ['QUERY']
    mocks.auditReportExport.mockRejectedValue(
      Object.assign(new Error('没有权限'), { code: 'AUTH_INSUFFICIENT_ROLE', status: 403 }))
    wrapper = mount(ComplianceReportView)
    await flushPromises()

    expect(wrapper.text()).toContain('当前角色没有 AUDITOR')
    await findButton(wrapper, '生成并下载报告').trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('合规报告导出失败')
  })
})
