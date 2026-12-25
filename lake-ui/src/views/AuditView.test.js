import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  audit: vi.fn(),
  auditVerify: vi.fn(),
  auditText: vi.fn(),
  auditHold: vi.fn(),
  success: vi.fn(),
  error: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    audit: (...args) => mocks.audit(...args),
    auditVerify: (...args) => mocks.auditVerify(...args),
    auditText: (...args) => mocks.auditText(...args),
    auditHold: (...args) => mocks.auditHold(...args)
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

import AuditView from './AuditView.vue'

function apiError(code, status) {
  return Object.assign(new Error(code), { code, status })
}

function findButton(wrapper, label) {
  return wrapper.findAll('button').find((btn) => btn.text().includes(label))
}

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  mocks.audit.mockResolvedValue({
    items: [], nextCursor: null, source: 'db', degraded: false
  })
  mocks.auditVerify.mockResolvedValue({
    ok: true, chainsChecked: 2, rowsChecked: 1482,
    chainId: null, seq: null, expectedHash: null, actualHash: null, reason: null
  })
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('AuditView 哈希链校验入口', () => {
  it('默认校验近 7 天并展示连续结果', async () => {
    wrapper = mount(AuditView)
    await flushPromises()

    const btn = findButton(wrapper, '校验近 7 天')
    expect(btn).toBeTruthy()
    await btn.trigger('click')
    await flushPromises()

    expect(mocks.auditVerify).toHaveBeenCalledWith({ from: undefined, to: undefined })
    expect(wrapper.text()).toContain('校验通过 · 哈希链连续')
    expect(wrapper.text()).toContain('chainsChecked=2')
    expect(wrapper.text()).toContain('rowsChecked=1482')
    expect(wrapper.text()).toContain('不能对外宣称防篡改')
  })

  it('断链时展示首个断点详情', async () => {
    mocks.auditVerify.mockResolvedValue({
      ok: false, chainsChecked: 1, rowsChecked: 1480,
      chainId: 'lake-svc-01-7d3a', seq: 1480,
      expectedHash: 'expected-1480', actualHash: 'actual-1480',
      reason: 'hash-mismatch'
    })
    wrapper = mount(AuditView)
    await flushPromises()
    await findButton(wrapper, '校验近 7 天').trigger('click')
    await flushPromises()

    const text = wrapper.text()
    expect(text).toContain('hash-mismatch')
    expect(text).toContain('lake-svc-01-7d3a')
    expect(text).toContain('expectedHash=expected-1480')
    expect(text).toContain('actualHash=actual-1480')
  })

  it('403 时给出 AUDITOR 权限提示', async () => {
    mocks.auditVerify.mockRejectedValue(apiError('AUTH_INSUFFICIENT_ROLE', 403))
    wrapper = mount(AuditView)
    await flushPromises()
    await findButton(wrapper, '校验近 7 天').trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('哈希链校验需要 AUDITOR 角色')
  })

  it('指定 UTC 日窗口时把 from/to 传给后端', async () => {
    wrapper = mount(AuditView)
    await flushPromises()
    wrapper.vm.verifyFrom = '2026-12-01'
    wrapper.vm.verifyTo = '2026-12-07'
    await flushPromises()

    expect(findButton(wrapper, '校验指定窗口')).toBeTruthy()
    await findButton(wrapper, '校验指定窗口').trigger('click')
    await flushPromises()

    expect(mocks.auditVerify).toHaveBeenCalledWith({ from: '2026-12-01', to: '2026-12-07' })
  })
})
