import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  config: vi.fn(),
  submitJob: vi.fn(),
  runs: vi.fn(),
  run: vi.fn(),
  cancelRun: vi.fn(),
  backfillBatches: vi.fn(),
  createBackfillBatch: vi.fn(),
  watchRun: vi.fn(() => ({ close: vi.fn() })),
  watchRuns: vi.fn(() => ({ close: vi.fn() })),
  success: vi.fn(),
  error: vi.fn(),
  warning: vi.fn(),
  info: vi.fn()
}))

const route = { query: {} }

vi.mock('vue-router', () => ({
  useRoute: () => route
}))

vi.mock('@/api', () => ({
  api: {
    config: (...args) => mocks.config(...args),
    submitJob: (...args) => mocks.submitJob(...args),
    runs: (...args) => mocks.runs(...args),
    run: (...args) => mocks.run(...args),
    cancelRun: (...args) => mocks.cancelRun(...args),
    backfillBatches: (...args) => mocks.backfillBatches(...args),
    createBackfillBatch: (...args) => mocks.createBackfillBatch(...args)
  },
  watchRun: (...args) => mocks.watchRun(...args),
  watchRuns: (...args) => mocks.watchRuns(...args)
}))

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    success: (...args) => mocks.success(...args),
    error: (...args) => mocks.error(...args),
    warning: (...args) => mocks.warning(...args),
    info: (...args) => mocks.info(...args)
  }
}))

import JobsView from './JobsView.vue'
import { store } from '@/store'

const CONFIG = {
  catalog: 'iceberg',
  database: 'lake',
  display: { zone: 'Asia/Shanghai', offsetMinutes: 480 },
  batch: {
    enabled: true,
    commandTemplate: 'bin/dev-batch.sh --job {job}',
    jobs: [
      { name: 'ingest', title: '数据入湖', desc: '写入 bronze', group: '主链路', cliOnly: false, repeatable: false, featured: false },
      { name: 'show', title: '数据概览', desc: '只读巡检', group: '主链路', cliOnly: false, repeatable: true, featured: false }
    ]
  }
}

const EMPTY_RUNS = { runs: [], history: { status: 'OK', hint: null, table: 'ops.batch_runs' } }

let wrapper = null

beforeEach(() => {
  vi.clearAllMocks()
  store.config = CONFIG
  mocks.config.mockResolvedValue(CONFIG)
  mocks.runs.mockResolvedValue(EMPTY_RUNS)
  mocks.backfillBatches.mockResolvedValue({ batches: [], warnings: [] })
  mocks.submitJob.mockResolvedValue({
    id: 'run-1', job: 'ingest', status: 'QUEUED', logicalDate: '2026-12-01', runKind: 'BACKFILL'
  })
  mocks.createBackfillBatch.mockResolvedValue({
    batchId: 'bf-1', job: 'ingest', from: '2026-12-01', to: '2026-12-02',
    batchKey: 'bf-key', totalDays: 2,
    counts: { total: 2, succeeded: 0, failed: 0, running: 0, queued: 0, pending: 2, rejected: 0 },
    days: []
  })
  document.body.innerHTML = ''
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

async function mountView() {
  wrapper = mount(JobsView, { attachTo: document.body, global: { stubs: { transition: false } } })
  await flushPromises()
  return wrapper
}

describe('JobsView P1 参数表单与回填批次', () => {
  it('回填类型未选逻辑日时本地拦截，且重试不会带旧参数提交', async () => {
    const view = await mountView()
    // 通过 DOM 修改提交参数：运行类型切 backfill（直接改内部响应式表单）
    view.vm.submitForm.runKind = 'backfill'
    view.vm.submitForm.logicalDate = ''
    await flushPromises()

    const runButtons = view.findAll('button').filter((button) => button.text() === '运行')
    expect(runButtons.length).toBeGreaterThan(0)
    await runButtons[0].trigger('click')
    await flushPromises()

    expect(mocks.submitJob).not.toHaveBeenCalled()
    expect(mocks.error).toHaveBeenCalled()
    expect(view.text()).not.toContain('作业提交失败')
    expect(view.findAll('button').some((button) => button.text().trim() === '重试')).toBe(false)

    // 选上逻辑日后再提交，参数随请求发出
    view.vm.submitForm.logicalDate = '2026-12-01'
    view.vm.submitForm.idempotencyKey = 'key-1'
    await flushPromises()
    await view.findAll('button').filter((button) => button.text() === '运行')[0].trigger('click')
    await flushPromises()

    expect(mocks.submitJob).toHaveBeenCalledWith('ingest', {
      logicalDate: '2026-12-01',
      runKind: 'backfill',
      idempotencyKey: 'key-1'
    })
  })

  it('创建回填批次调用后端并展示批次卡片', async () => {
    const view = await mountView()
    view.vm.batchForm.job = 'ingest'
    view.vm.batchForm.from = '2026-12-01'
    view.vm.batchForm.to = '2026-12-02'
    view.vm.batchForm.batchKey = 'bf-key'
    await flushPromises()

    const createButton = view.findAll('button').find((button) => button.text().includes('创建回填批次'))
    await createButton.trigger('click')
    await flushPromises()

    expect(mocks.createBackfillBatch).toHaveBeenCalledWith({
      job: 'ingest',
      from: '2026-12-01',
      to: '2026-12-02',
      batchKey: 'bf-key'
    })
    expect(mocks.backfillBatches).toHaveBeenCalledTimes(2)
    expect(view.vm.batchForm.batchKey).toBe('')
  })

  it('纯空白批次键视为省略', async () => {
    const view = await mountView()
    view.vm.batchForm.job = 'ingest'
    view.vm.batchForm.from = '2026-12-01'
    view.vm.batchForm.to = '2026-12-01'
    view.vm.batchForm.batchKey = '   '
    await flushPromises()
    const createButton = view.findAll('button').find((button) => button.text().includes('创建回填批次'))
    await createButton.trigger('click')
    await flushPromises()
    expect(mocks.createBackfillBatch).toHaveBeenCalledWith({
      job: 'ingest',
      from: '2026-12-01',
      to: '2026-12-01'
    })
  })

  it('回填批次键前端预校验非法字符', async () => {
    const view = await mountView()
    view.vm.batchForm.job = 'ingest'
    view.vm.batchForm.from = '2026-12-01'
    view.vm.batchForm.to = '2026-12-01'
    view.vm.batchForm.batchKey = 'bad key!'
    await flushPromises()
    const createButton = view.findAll('button').find((button) => button.text().includes('创建回填批次'))
    await createButton.trigger('click')
    await flushPromises()
    expect(mocks.createBackfillBatch).not.toHaveBeenCalled()
    expect(mocks.error).toHaveBeenCalled()
  })
})
