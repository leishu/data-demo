import { reactive } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  pipelineCalendar: vi.fn(),
  pipelineDay: vi.fn(),
  replace: vi.fn(() => Promise.resolve()),
  copyText: vi.fn(() => Promise.resolve()),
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
    pipelineDay: (...args) => mocks.pipelineDay(...args)
  }
}))

vi.mock('@/utils', async (importOriginal) => {
  const actual = await importOriginal()
  return { ...actual, copyText: (...args) => mocks.copyText(...args) }
})

vi.mock('element-plus/es/components/message/index.mjs', () => ({
  ElMessage: {
    success: (...args) => mocks.success(...args),
    error: (...args) => mocks.error(...args),
    info: (...args) => mocks.info(...args),
    warning: (...args) => mocks.warning(...args)
  }
}))

import PipelineView from './PipelineView.vue'

const T0 = Date.parse('2026-12-11T08:00:00Z')

function calendarPayload() {
  return {
    source: 'orders',
    from: '2026-12-10',
    to: '2026-12-11',
    generatedAt: T0,
    view: 'MATRIX',
    kpi: { today: {}, range: { bizDates: 2 }, scan: {} },
    warnings: [],
    scanReminders: [],
    calendar: { weeks: [] },
    days: [
      {
        date: '2026-12-11',
        future: false,
        overdue: false,
        cells: [
          {
            layer: 'LANDING',
            status: 'OK',
            files: 2,
            bytes: 2048,
            ready: true,
            arrivedMs: T0 - 7200000,
            firstTimeMs: T0 - 7200000,
            lastTimeMs: T0 - 7200000,
            rounds: 1,
            checkedAt: T0 - 3600000,
            stale: false
          },
          {
            layer: 'ODS',
            status: 'OK',
            ingestRows: 10,
            batches: 1,
            bizRows: 10,
            distinctOrders: 10,
            lastIngestMs: T0 - 3600000
          },
          { layer: 'DWD', status: 'OK', rows: 10, lastUpdatedMs: T0 - 1800000, lastWriteBasis: 'FIRST_DONE' },
          { layer: 'ADS', status: 'OK', rows: 3, orderCnt: 10, gmv: 100, lastUpdatedMs: T0 - 900000, lastWriteBasis: 'FIRST_DONE' }
        ],
        run: { count: 1, failed: false, lastStatus: 'SUCCEEDED', lastFinishedMs: T0 - 800000 },
        dq: { status: 'PASS', checks: 12, failed: 0 },
        latency: { arriveToDwdMs: 3600000, arriveToAdsMs: 5400000 },
        completion: { doneMs: T0 - 900000, layer: 'ADS', basis: 'FIRST_DONE' }
      }
    ]
  }
}

function detailPayload(date = '2026-12-11', marker = '2026-12-11') {
  return {
    source: 'orders',
    date,
    future: false,
    overdue: true,
    cells: [
      {
        layer: 'LANDING',
        status: 'OK',
        files: 2,
        bytes: 2048,
        ready: true,
        arrivedMs: T0 - 7200000,
        firstTimeMs: T0 - 7200000,
        lastTimeMs: T0 - 7200000,
        rounds: 1,
        checkedAt: T0 - 3600000,
        stale: false,
        lastWriteBasis: 'FIRST_DONE'
      },
      {
        layer: 'ODS',
        status: 'OK',
        ingestRows: 10,
        batches: 1,
        bizRows: 10,
        distinctOrders: 10,
        lastIngestMs: T0 - 3600000,
        rounds: 1,
        lastWriteBasis: 'FIRST_DONE'
      },
      { layer: 'DWD', status: 'PARTIAL', rows: 10, lastUpdatedMs: T0 - 1800000, lastWriteBasis: 'FIRST_DONE', rounds: 1 },
      { layer: 'ADS', status: 'OK', rows: 3, orderCnt: 10, gmv: 100, lastUpdatedMs: T0 - 900000, lastWriteBasis: 'FIRST_DONE', rounds: 1 }
    ],
    warnings: [
      { layer: 'RECONCILE', code: 'QUERY_FAILED', message: '对账查询失败' },
      { layer: 'RUN', code: 'QUERY_CANCELLED', message: '运行查询被取消' }
    ],
    scanReminder: {
      message: '有新数据但缺少 readiness-scan 库存',
      evidence: 'bronze 最新入湖晚于库存扫描',
      checkedAt: T0 - 3600000
    },
    reconcile: {
      expected: 10,
      dupEvents: 1,
      movedOut: 0,
      cancelled: 0,
      lateMissing: 0,
      staleMissing: 1,
      staleRows: 0,
      goldOrderCntDelta: 0,
      goldGmvDelta: 0.12
    },
    latency: {
      arriveToOdsMs: 1800000,
      arriveToDwdMs: 3600000,
      arriveToAdsMs: 5400000,
      odsToDwdMs: 1800000,
      dwdToAdsMs: 1800000
    },
    runs: [
      {
        runId: 'run-123',
        job: 'transform',
        status: 'SUCCEEDED',
        exitCode: 0,
        durationMs: 12345,
        startedMs: T0 - 2000000,
        finishedMs: T0 - 1980000,
        message: 'ok'
      },
      {
        runId: 'run-fail',
        job: 'transform',
        status: 'FAILED',
        exitCode: 1,
        durationMs: 5000,
        startedMs: T0 - 1000000,
        finishedMs: T0 - 995000,
        failureClass: 'RETRYABLE',
        message: 'boom'
      }
    ],
    dq: [
      { check: 'bronze_duplicate_rate', severity: 'WARN', observed: 1, threshold: 3, passed: true, detail: '' }
    ],
    landingScans: [
      { arrivedMs: T0 - 7200000, files: 2, bytes: 2048, ready: true, checkedMs: T0 - 7200000 },
      { arrivedMs: T0 - 7200000, files: 2, bytes: 2048, ready: true, checkedMs: T0 - 3600000 }
    ],
    bronzeBatches: [{ runId: 'ingest-1', sourceDt: date, rows: 10, firstIngest: T0 - 3600000 }],
    layerWrites: [{ layer: 'DWD', basis: 'FIRST_DONE', atMs: T0 - 1800000, runId: 'run-123' }],
    unattributedBronzeRows: 0,
    nextAction: `建议回填 ${marker}\nbin/dev-batch.sh --job transform --logical-date ${date}`
  }
}

function deferred() {
  let resolve
  let reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

const mountedWrappers = []

function mountView() {
  const wrapper = mount(PipelineView, {
    attachTo: document.body,
    global: {
      // teleport 用桩避免抽屉挂到 body 外；transition 保持真实，关闭按钮要经过 leave 钩子才 emit close
      stubs: { teleport: true, transition: false }
    }
  })
  mountedWrappers.push(wrapper)
  return wrapper
}

async function openFirstRow(wrapper) {
  const cell = wrapper.find('.tl-cell')
  expect(cell.exists()).toBe(true)
  await cell.trigger('click')
  await flushPromises()
}

beforeEach(() => {
  vi.clearAllMocks()
  route.query = {}
  document.body.innerHTML = ''
  mocks.pipelineCalendar.mockResolvedValue(calendarPayload())
  mocks.pipelineDay.mockResolvedValue(detailPayload())
})

afterEach(() => {
  // 某个用例中途断言失败时也要卸载，避免 60s 轮询定时器残留到后续用例
  while (mountedWrappers.length) {
    const wrapper = mountedWrappers.pop()
    if (wrapper?.vm) wrapper.unmount()
  }
})

describe('PipelineView 单日抽屉关键交互', () => {
  it('点击矩阵格打开抽屉并展示单日详情、告警与对账/批次/下一步', async () => {
    const wrapper = mountView()
    await flushPromises()

    await openFirstRow(wrapper)

    expect(mocks.pipelineDay).toHaveBeenCalledWith('2026-12-11', 'orders', expect.any(AbortSignal))
    expect(document.body.textContent).toContain('2026年12月11日 明细')
    expect(document.body.textContent).toContain('本次单日查询有降级')
    expect(document.body.textContent).toContain('有失败运行')
    expect(document.body.textContent).toContain('该处理却没处理')
    expect(document.body.textContent).toContain('为什么这一天被标为「有残差」')
    expect(document.body.textContent).toContain('staleMissing')
    expect(document.body.textContent).toContain('什么是「残差」？怎么出现的')
    expect(document.body.textContent).toContain('run-123')
    expect(document.body.textContent).toContain('bronze_duplicate_rate')
    expect(document.body.textContent).toContain('共 1 批到达')
    expect(document.body.textContent).toContain('到达 → ODS 入湖')
    expect(document.body.textContent).toContain('ODS 入湖 → DWD 写入')
    expect(document.body.textContent).toContain('DWD 写入 → ADS 写入')
    expect(document.body.textContent).toContain('复制命令')
  })

  it('库存过期时只提示库存过期，不再把该日标成应到未到', async () => {
    const stale = detailPayload()
    stale.overdue = true
    stale.cells[0] = { ...stale.cells[0], stale: true }
    mocks.pipelineDay.mockResolvedValue(stale)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    expect(document.body.textContent).toContain('库存已过期：这是上一次扫描的结果，不能据此判断上游「没到」')
    expect(document.body.textContent).not.toContain('到了到达期限仍不满足')
  })

  it('未扫描时抽屉头部不被其他层的无数据盖成无数据', async () => {
    const unscanned = detailPayload()
    unscanned.overdue = false
    unscanned.reconcile = null
    unscanned.cells = [
      { layer: 'LANDING', status: 'UNKNOWN', files: null, bytes: null, ready: null, arrivedMs: null },
      { layer: 'ODS', status: 'NO_DATA' },
      { layer: 'DWD', status: 'NO_DATA' },
      { layer: 'ADS', status: 'NO_DATA' }
    ]
    mocks.pipelineDay.mockResolvedValue(unscanned)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    const drawerTop = document.body.querySelector('.drawer-top')
    expect(drawerTop.textContent).toContain('未扫描')
    expect(drawerTop.textContent).not.toContain('无数据')
    expect(document.body.textContent).toContain('没有库存行（未扫描）')
  })

  it('读取落地区失败时抽屉头部显示读取失败并保留原因', async () => {
    const readFailed = detailPayload()
    readFailed.overdue = false
    readFailed.reconcile = null
    readFailed.cells = [
      {
        layer: 'LANDING',
        status: 'UNKNOWN',
        files: null,
        bytes: null,
        ready: null,
        arrivedMs: null,
        reason: '读取落地区失败: Permission denied'
      },
      { layer: 'ODS', status: 'NO_DATA' },
      { layer: 'DWD', status: 'NO_DATA' },
      { layer: 'ADS', status: 'NO_DATA' }
    ]
    mocks.pipelineDay.mockResolvedValue(readFailed)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    const failedTop = document.body.querySelector('.drawer-top')
    expect(failedTop.textContent).toContain('读取失败')
    expect(failedTop.textContent).not.toContain('未扫描')
    expect(document.body.textContent).toContain('读取落地区失败: Permission denied')
  })

  it('宽限期内的迟到只做灰标记，库存新鲜时仍提示应到未到', async () => {
    const late = detailPayload()
    late.overdue = true
    late.cells = late.cells.map((cell) => (cell.layer === 'DWD' ? { ...cell, status: 'OK' } : cell))
    late.reconcile = { ...late.reconcile, lateMissing: 3, staleMissing: 0 }
    mocks.pipelineDay.mockResolvedValue(late)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    expect(document.body.textContent).toContain('到了到达期限仍不满足')
    const lateItem = [...document.body.querySelectorAll('.recon-item')]
      .find((item) => item.textContent.includes('迟到未处理'))
    expect(lateItem).toBeTruthy()
    expect(lateItem.textContent).toContain('3')
    expect(lateItem.getAttribute('title')).toContain('宽限期内（D+grace 当天及之前）只做灰标记')
    expect(lateItem.querySelector('b').className).toContain('tone-muted')
  })

  it('迟到未处理导致 DWD 有残差时在顶部解释根因并标红', async () => {
    const late = detailPayload('2026-12-18')
    late.overdue = false
    late.reconcile = {
      ...late.reconcile,
      expected: 1999,
      lateMissing: 220,
      staleMissing: 0,
      staleRows: 1,
      goldOrderCntDelta: 0,
      goldGmvDelta: 0
    }
    late.cells = late.cells.map((cell) => {
      if (cell.layer === 'ODS') {
        return { ...cell, ingestRows: 2056, batches: 1, bizRows: 2058, distinctOrders: 2000 }
      }
      if (cell.layer === 'DWD') {
        return {
          ...cell,
          status: 'PARTIAL',
          rows: 1780,
          firstTimeMs: Date.parse('2026-12-17T02:03:00Z'),
          lastTimeMs: Date.parse('2026-12-18T07:45:00Z')
        }
      }
      if (cell.layer === 'ADS') {
        return { ...cell, status: 'PARTIAL', rows: 100, orderCnt: 1694, gmv: 857480.72 }
      }
      return cell
    })
    late.bronzeBatches = [
      {
        runId: 'run-2026-12-17-09-25',
        sourceDt: '2026-12-17',
        rows: 3,
        firstIngest: Date.parse('2026-12-17T01:25:00Z')
      },
      {
        runId: 'run-2026-12-18-15-13',
        sourceDt: '2026-12-18',
        rows: 1829,
        firstIngest: Date.parse('2026-12-18T07:14:00Z')
      },
      {
        runId: 'run-2026-12-21-10-14',
        sourceDt: '2026-12-19',
        rows: 226,
        firstIngest: Date.parse('2026-12-21T02:14:00Z')
      }
    ]
    mocks.pipelineDay.mockResolvedValue(late)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    const alert = document.body.querySelector('.residual-box')
    expect(alert).toBeTruthy()
    expect(alert.textContent).toContain('为什么这一天被标为「有残差」')
    expect(alert.textContent).toContain('DWD')
    expect(alert.textContent).toContain('220')
    expect(alert.textContent).toContain('lateMissing')
    expect(alert.textContent).toContain('重跑本日 transform')
    expect(alert.textContent).toContain('消除方法')
    // 残差解释提到四层状态之前，且迟到未处理数字标红
    const html = document.body.innerHTML
    expect(html.indexOf('为什么这一天被标为「有残差」')).toBeLessThan(html.indexOf('四层状态'))
    const lateItem = [...document.body.querySelectorAll('.recon-item')]
      .find((item) => item.textContent.includes('迟到未处理'))
    expect(lateItem.textContent).toContain('（单）')
    expect(lateItem.querySelector('b').className).toContain('tone-err')
    expect(lateItem.getAttribute('title')).toContain('已导致 DWD 有残差')
    expect(lateItem.getAttribute('title')).toContain('按订单去重')
    // 入湖记录按业务日归集：两批迟到/早到都可见，并标注 source_dt 关系
    expect(document.body.textContent).toContain('共 3 批影响本业务日')
    expect(document.body.textContent).toContain('早到 3 行')
    expect(document.body.textContent).toContain('迟到 226 行')
    expect(document.body.textContent).toContain('按订单去重')
    expect(document.body.textContent).toContain('226 行 → 220 单')
    // 关键数字拆成多行并写清口径：ODS 投递日入湖 vs 业务日事件；ADS 的行/订单/GMV 分行
    const summaryLines = [...document.body.querySelectorAll('.summary-line')]
      .map((el) => el.textContent.trim())
    expect(summaryLines).toContain('投递日入湖 2,056 行 · 1 批')
    expect(summaryLines).toContain('业务日事件 2,058 行 · 2,000 单')
    expect(summaryLines).toContain('gold 100 行')
    expect(summaryLines).toContain('订单 1,694 单')
    expect(summaryLines).toContain('GMV 857,480.72')
    expect(document.body.textContent).toContain('关键数字口径')
  })

  it('四层状态的首末时间拆成两行，不把「首 · 近」塞进同一行', async () => {
    const detail = detailPayload()
    detail.cells = detail.cells.map((cell) => {
      if (cell.layer === 'DWD') {
        return {
          ...cell,
          firstTimeMs: Date.parse('2026-12-17T02:03:00Z'),
          lastTimeMs: Date.parse('2026-12-18T07:45:00Z')
        }
      }
      return cell
    })
    mocks.pipelineDay.mockResolvedValue(detail)

    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    const timeLines = [...document.body.querySelectorAll('.faint.note.mono')].map((el) => el.textContent.trim())
    expect(timeLines.some((text) => text.startsWith('首 '))).toBe(true)
    expect(timeLines.some((text) => text.startsWith('近 '))).toBe(true)
    expect(timeLines.some((text) => text.includes('首 ') && text.includes(' · 近 '))).toBe(false)
  })

  it('详情读取失败时展示错误，点重试后重新拉取并展示数据', async () => {
    mocks.pipelineDay.mockRejectedValueOnce({
      code: 'CLIENT_NETWORK',
      status: 503,
      message: '服务暂不可用',
      hint: '稍后重试',
      traceId: 'trace-1',
      retryable: true
    })
    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    expect(document.body.textContent).toContain('单日详情读取失败')
    expect(document.body.textContent).toContain('服务暂不可用')
    expect(mocks.pipelineDay).toHaveBeenCalledTimes(1)

    const retry = [...document.body.querySelectorAll('button')].find((button) => button.textContent.includes('重试'))
    expect(retry).toBeTruthy()
    retry.click()
    await flushPromises()

    expect(mocks.pipelineDay).toHaveBeenCalledTimes(2)
    expect(document.body.textContent).toContain('四层状态')
  })

  it('复制下一步命令会调用剪贴板并给出结果提示', async () => {
    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)

    const copy = [...document.body.querySelectorAll('button')].find((button) => button.textContent.includes('复制命令'))
    expect(copy).toBeTruthy()
    copy.click()
    await flushPromises()

    expect(mocks.copyText).toHaveBeenCalledWith('bin/dev-batch.sh --job transform --logical-date 2026-12-11')
    expect(mocks.success).toHaveBeenCalledWith('已复制命令，可到终端执行')
  })

  it('打开抽屉会写 URL 的 date 参数，点关闭按钮后清空详情并移除 date', async () => {
    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)
    expect(route.path).toBe('/pipeline')
    expect(mocks.replace).toHaveBeenCalledWith(expect.objectContaining({
      path: '/pipeline',
      query: expect.objectContaining({ date: '2026-12-11' })
    }))

    const drawer = wrapper.findComponent({ name: 'ElDrawer' })
    expect(drawer.exists()).toBe(true)
    const closeButton = document.body.querySelector('.el-drawer__close-btn')
    expect(closeButton).toBeTruthy()
    closeButton.click()
    await flushPromises()
    await new Promise((resolve) => setTimeout(resolve, 50))
    await flushPromises()

    expect(document.body.textContent).not.toContain('四层状态')
    const lastUrl = mocks.replace.mock.calls.at(-1)[0]
    expect(lastUrl.path).toBe('/pipeline')
    expect(lastUrl.query.date).toBeUndefined()
  })

  it('初始 URL 带 date 时自动打开对应单日抽屉', async () => {
    route.query = { date: '2026-12-10' }
    const wrapper = mountView()
    await flushPromises()
    await flushPromises()

    expect(mocks.pipelineDay).toHaveBeenCalledWith('2026-12-10', 'orders', expect.any(AbortSignal))
    expect(wrapper.findComponent({ name: 'ElDrawer' }).props('modelValue')).toBe(true)
    expect(document.body.textContent).toContain('2026年12月10日 明细')
    expect(document.body.textContent).toContain('四层状态')
  })

  it('快速切换日期时，先发出的旧请求晚到不会覆盖当前日期的详情', async () => {
    const first = deferred()
    const second = deferred()
    mocks.pipelineDay.mockImplementationOnce(() => first.promise)
    mocks.pipelineDay.mockImplementationOnce(() => second.promise)
    const wrapper = mountView()
    await flushPromises()
    await openFirstRow(wrapper)
    expect(mocks.pipelineDay).toHaveBeenCalledTimes(1)

    // 模拟切换到另一天：路由 query 变化会触发 openDrawer
    route.query = { date: '2026-12-10' }
    await flushPromises()
    expect(mocks.pipelineDay).toHaveBeenCalledTimes(2)
    expect(mocks.pipelineDay).toHaveBeenLastCalledWith('2026-12-10', 'orders', expect.any(AbortSignal))

    second.resolve(detailPayload('2026-12-10', 'NEW-10'))
    await flushPromises()
    expect(document.body.textContent).toContain('NEW-10')

    first.resolve(detailPayload('2026-12-11', 'STALE-11'))
    await flushPromises()
    expect(document.body.textContent).toContain('NEW-10')
    expect(document.body.textContent).not.toContain('STALE-11')
  })
})
