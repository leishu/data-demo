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
  dependencyGraph: vi.fn(),
  batchInsights: vi.fn(),
  watchRun: vi.fn(() => ({ close: vi.fn() })),
  watchRuns: vi.fn(() => ({ close: vi.fn() })),
  watchBackfillBatches: vi.fn(() => ({ close: vi.fn() })),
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
    createBackfillBatch: (...args) => mocks.createBackfillBatch(...args),
    dependencyGraph: (...args) => mocks.dependencyGraph(...args),
    batchInsights: (...args) => mocks.batchInsights(...args)
  },
  watchRun: (...args) => mocks.watchRun(...args),
  watchRuns: (...args) => mocks.watchRuns(...args),
  watchBackfillBatches: (...args) => mocks.watchBackfillBatches(...args)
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
    dependencies: { transform: 'ingest', quality: 'transform' },
    jobs: [
      { name: 'ingest', title: '数据入湖', desc: '写入 bronze', group: '主链路', cliOnly: false, repeatable: false, featured: false },
      { name: 'transform', title: '加工汇总', desc: '写入 silver/gold', group: '主链路', cliOnly: false, repeatable: false, featured: false },
      { name: 'quality', title: '数据质量', desc: '质量检查', group: '主链路', cliOnly: false, repeatable: true, featured: false },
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
  mocks.dependencyGraph.mockResolvedValue({
    logicalDate: '2026-12-24',
    chain: ['ingest', 'transform', 'quality'],
    nodes: [],
    edges: [],
    gates: [],
    warnings: []
  })
  mocks.batchInsights.mockResolvedValue({
    windowDays: 7,
    from: '2026-12-18',
    to: '2026-12-24',
    totalRuns: 0,
    succeededRuns: 0,
    failedRuns: 0,
    successRate: null,
    averageDurationMs: null,
    p95DurationMs: null,
    retryableFailures: 0,
    manualFailures: 0,
    blockingFailures: 0,
    runningCount: 0,
    queuedCount: 0,
    jobs: [],
    warnings: []
  })
  mocks.submitJob.mockResolvedValue({
    id: 'run-1', job: 'ingest', status: 'QUEUED', logicalDate: '2026-12-01', runKind: 'BACKFILL'
  })
  mocks.createBackfillBatch.mockResolvedValue({
    batchId: 'bf-1', job: 'ingest', from: '2026-12-01', to: '2026-12-02',
    batchKey: 'bf-key', totalDays: 2, jobs: ['ingest'],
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

  it('选择下游作业时展示将连带回填的 DAG 作业链', async () => {
    const view = await mountView()
    view.vm.batchForm.job = 'quality'
    await flushPromises()
    expect(view.text()).toContain('将按依赖顺序连带回填：ingest → transform → quality')
    expect(view.vm.batchPipeline).toEqual(['ingest', 'transform', 'quality'])
  })

  it('单作业提交卡片事前展示依赖链顺序', async () => {
    const view = await mountView()
    expect(view.vm.dependencyChain).toEqual(['ingest', 'transform', 'quality'])
    expect(view.text()).toContain('依赖顺序：ingest → transform → quality')
  })

  it('依赖门 409 拦截后引导一键转入回填批次，且无无效重试按钮', async () => {
    const view = await mountView()
    mocks.submitJob.mockRejectedValueOnce({
      code: 'BATCH_NOT_READY',
      status: 409,
      message: '前置作业未完成: transform（date=2026-12-24）',
      hint: '等上游作业完成、数据就绪后再提交',
      retryable: false,
      traceId: '92f3c454-28'
    })
    view.vm.submitForm.runKind = 'backfill'
    view.vm.submitForm.logicalDate = '2026-12-24'
    await flushPromises()

    const qualityCard = view.findAll('.job-grid')[0].findAllComponents({ name: 'JobCard' })
      .find((card) => card.props('job').name === 'quality')
    await qualityCard.vm.$emit('run', 'quality')
    await flushPromises()

    expect(view.text()).toContain('作业提交失败')
    expect(view.text()).toContain('前置作业未完成: transform')
    expect(view.findAll('button').some((button) => button.text().trim() === '重试')).toBe(false)
    const backfillButton = view.findAll('button').find((button) => button.text().includes('用回填批次一键连带回填'))
    expect(backfillButton).toBeTruthy()
    await backfillButton.trigger('click')
    await flushPromises()

    expect(view.vm.batchForm.job).toBe('quality')
    expect(view.vm.batchForm.from).toBe('2026-12-24')
    expect(view.vm.batchForm.to).toBe('2026-12-24')
    expect(view.vm.submitError).toBe(null)
    expect(view.text()).toContain('将按依赖顺序连带回填：ingest → transform → quality')
  })

  it('挂载后自动监听回填批次流，无需手动点刷新', async () => {
    let onList = null
    mocks.watchBackfillBatches.mockImplementation((limit, handlers) => {
      onList = handlers.onList
      return { close: vi.fn() }
    })
    const view = await mountView()
    expect(mocks.watchBackfillBatches).toHaveBeenCalledTimes(1)
    expect(view.text()).toContain('实时跟随')
    expect(view.find('.backfill-card').findAll('button').some((button) => button.text().trim() === '刷新')).toBe(false)

    onList({
      batches: [{
        batchId: 'bf-2', job: 'transform', from: '2026-12-23', to: '2026-12-24',
        batchKey: 'bf-transform-2026-12-23-2026-12-24', totalDays: 2,
        jobs: ['ingest', 'transform'], createdBy: 'operator', createdMs: 1,
        counts: { total: 4, succeeded: 2, failed: 0, running: 0, queued: 0, pending: 2, rejected: 0 },
        days: []
      }],
      warnings: []
    })
    await flushPromises()
    expect(view.vm.batches).toHaveLength(1)
    expect(view.text()).toContain('ingest → transform')
    expect(view.text()).toContain('成功 2，失败 0，运行中 0；')
    expect(view.text()).toContain('排队 0，待跑 2，被拒 0。共 4 次')
  })

  it('依赖图展示拓扑链、闸门与节点阻断原因', async () => {
    mocks.dependencyGraph.mockResolvedValue({
      logicalDate: '2026-12-24',
      chain: ['ingest', 'transform', 'quality'],
      nodes: [
        {
          job: 'ingest', title: '数据入湖', group: 'pipeline', cliOnly: false, featured: false,
          semantics: 'WRITE_BUSINESS', repeatable: false,
          upstreams: [], downstreams: ['transform'], lockKey: 'orders',
          dependencyReady: true, blockedReasons: [], succeeded: true,
          latestRun: { id: 'r1', job: 'ingest', status: 'SUCCEEDED', runKind: 'DAILY', durationMs: 1200 },
          readinessRequired: true, readinessSource: 'orders', qualityGate: false
        },
        {
          job: 'quality', title: '数据质量', group: 'other', cliOnly: false, featured: false,
          semantics: 'AUDIT_WRITE', repeatable: true,
          upstreams: ['transform'], downstreams: [], lockKey: 'orders',
          dependencyReady: false, blockedReasons: ['前置作业未成功: transform（date=2026-12-24）'],
          succeeded: false, latestRun: null, readinessRequired: false, readinessSource: null, qualityGate: false
        }
      ],
      edges: [{ from: 'ingest', to: 'transform' }],
      gates: [{ key: 'dependency', label: '③ 依赖门', status: 'BLOCKED', detail: '阻塞作业：quality' }],
      warnings: ['租约状态不可读']
    })
    const view = await mountView()
    expect(mocks.dependencyGraph).toHaveBeenCalled()
    expect(view.text()).toContain('调度依赖与闸门')
    expect(view.text()).toContain('依赖链')
    expect(view.text()).toContain('ingest →')
    expect(view.text()).toContain('前置作业未成功: transform（date=2026-12-24）')
    expect(view.text()).toContain('租约状态不可读')
    expect(view.text()).toContain('就绪：orders')
  })

  it('耗时与成功率看板展示 KPI、按作业统计与窗口切换', async () => {
    mocks.batchInsights.mockResolvedValue({
      windowDays: 7,
      from: '2026-12-18',
      to: '2026-12-24',
      totalRuns: 4,
      succeededRuns: 3,
      failedRuns: 1,
      successRate: 0.75,
      averageDurationMs: 2500,
      p95DurationMs: 4000,
      retryableFailures: 0,
      manualFailures: 0,
      blockingFailures: 1,
      runningCount: 1,
      queuedCount: 2,
      jobs: [
        { job: 'ingest', title: '数据入湖', totalRuns: 2, succeededRuns: 2, failedRuns: 0, successRate: 1, averageDurationMs: 1200, p95DurationMs: 1500 }
      ],
      warnings: []
    })
    const view = await mountView()
    expect(mocks.batchInsights).toHaveBeenCalledWith(7)
    expect(view.text()).toContain('作业耗时与成功率')
    expect(view.text()).toContain('75%')
    expect(view.text()).toContain('3 / 4 终态')
    expect(view.text()).toContain('数据入湖')

    view.vm.insightsDays = 30
    await view.vm.loadInsights()
    expect(mocks.batchInsights).toHaveBeenLastCalledWith(30)
  })

  it('依赖图快速切换日期时丢弃过期响应', async () => {
    const view = await mountView()
    let resolveFirst = null
    let resolveSecond = null
    mocks.dependencyGraph
      .mockImplementationOnce(() => new Promise((resolve) => { resolveFirst = resolve }))
      .mockImplementationOnce(() => new Promise((resolve) => { resolveSecond = resolve }))
    view.vm.graphDate = '2026-12-23'
    const first = view.vm.loadGraph()
    view.vm.graphDate = '2026-12-24'
    const second = view.vm.loadGraph()
    resolveSecond({ logicalDate: '2026-12-24', chain: ['new'], nodes: [], edges: [], gates: [], warnings: [] })
    await second
    resolveFirst({ logicalDate: '2026-12-23', chain: ['old'], nodes: [], edges: [], gates: [], warnings: [] })
    await first
    await flushPromises()
    expect(view.vm.graph.chain).toEqual(['new'])
    expect(view.vm.graphLoading).toBe(false)
  })
})
