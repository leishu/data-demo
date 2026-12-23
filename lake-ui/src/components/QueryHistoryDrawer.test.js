import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  queryHistory: vi.fn(),
  queryFavorites: vi.fn(),
  addQueryFavorite: vi.fn(),
  removeQueryFavorite: vi.fn(),
  error: vi.fn(),
  success: vi.fn()
}))

vi.mock('@/api', () => ({
  api: {
    queryHistory: (...args) => mocks.queryHistory(...args),
    queryFavorites: (...args) => mocks.queryFavorites(...args),
    addQueryFavorite: (...args) => mocks.addQueryFavorite(...args),
    removeQueryFavorite: (...args) => mocks.removeQueryFavorite(...args)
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

import QueryHistoryDrawer from './QueryHistoryDrawer.vue'

const HISTORY = {
  source: 'db',
  degraded: false,
  nextCursor: null,
  items: [
    {
      eventId: 'e1',
      atMs: Date.parse('2026-12-23T01:00:00Z'),
      sqlFp: 'fp-1',
      sqlLen: 20,
      outcome: 'success',
      rows: 3,
      sql: 'select 1',
      favoriteId: 1
    },
    {
      eventId: 'e2',
      atMs: Date.parse('2026-12-22T01:00:00Z'),
      sqlFp: 'fp-1',
      sqlLen: 20,
      outcome: 'success',
      rows: 3,
      sql: 'select 1',
      favoriteId: 1
    },
    {
      eventId: 'e3',
      atMs: Date.parse('2026-12-21T01:00:00Z'),
      sqlFp: 'fp-2',
      sqlLen: 30,
      outcome: 'error',
      rows: 0,
      sql: null,
      favoriteId: null
    }
  ]
}
const FAVORITES = [
  { id: 1, name: '我的查询', sqlFp: 'fp-1', sql: 'select 1', createdMs: 1000 }
]

let wrapper = null

function apiError(message, code = 'SYS_UNAVAILABLE', status = 503) {
  const error = new Error(message)
  error.code = code
  error.status = status
  error.message = message
  return error
}

function mountDrawer() {
  return mount(QueryHistoryDrawer, {
    props: { modelValue: true },
    global: { stubs: { transition: false, teleport: true } }
  })
}

beforeEach(() => {
  vi.clearAllMocks()
  mocks.queryHistory.mockResolvedValue(HISTORY)
  mocks.queryFavorites.mockResolvedValue(FAVORITES)
  mocks.addQueryFavorite.mockResolvedValue({ id: 2 })
  mocks.removeQueryFavorite.mockResolvedValue({ removed: true })
})

afterEach(() => {
  wrapper?.unmount()
  wrapper = null
})

describe('QueryHistoryDrawer 查询历史与收藏', () => {
  it('加载历史与收藏、按 sql_fp 去重，缺原文时给出提示', async () => {
    wrapper = mountDrawer()
    await flushPromises()

    expect(mocks.queryHistory).toHaveBeenCalledWith({ limit: 50 })
    expect(mocks.queryFavorites).toHaveBeenCalled()
    const text = wrapper.text()
    expect(text).toContain('我的收藏')
    expect(text).toContain('我的查询')
    expect(text).toContain('SQL 原文未保存')
    // fp-1 的两条历史去重后只剩一条
    expect(wrapper.findAll('.entry').filter((node) => node.text().includes('select 1')).length).toBe(2)
  })

  it('载入/再执行向上抛出 use-sql 并关闭抽屉', async () => {
    wrapper = mountDrawer()
    await flushPromises()

    const loadButton = wrapper.findAll('button').find((b) => b.text() === '载入')
    await loadButton.trigger('click')
    expect(wrapper.emitted('use-sql')[0][0]).toEqual({ sql: 'select 1', run: false })
    expect(wrapper.emitted('update:modelValue').at(-1)[0]).toBe(false)

    const rerunButton = wrapper.findAll('button').filter((b) => b.text() === '再执行')[1]
    await rerunButton.trigger('click')
    expect(wrapper.emitted('use-sql')[1][0]).toEqual({ sql: 'select 1', run: true })
  })

  it('可以收藏历史里的 SQL，也可以取消收藏', async () => {
    mocks.queryHistory.mockResolvedValue({
      ...HISTORY,
      items: [
        {
          eventId: 'e9',
          atMs: 1000,
          sqlFp: 'fp-9',
          sqlLen: 17,
          outcome: 'success',
          rows: 1,
          sql: 'select 9',
          favoriteId: null
        }
      ]
    })
    wrapper = mountDrawer()
    await flushPromises()

    const favoriteButton = wrapper.findAll('button').find((b) => b.text().trim() === '☆ 收藏')
    await favoriteButton.trigger('click')
    await flushPromises()
    expect(mocks.addQueryFavorite).toHaveBeenCalledWith({ sql: 'select 9', name: '' })
    expect(mocks.success).toHaveBeenCalled()

    const cancelButton = wrapper.findAll('button').find((b) => b.text().includes('取消收藏'))
    await cancelButton.trigger('click')
    await flushPromises()
    expect(mocks.removeQueryFavorite).toHaveBeenCalledWith(1)
  })

  it('历史加载失败时仍展示收藏区并可重试', async () => {
    mocks.queryHistory.mockRejectedValueOnce(apiError('审计库不可用'))
    wrapper = mountDrawer()
    await flushPromises()

    const text = wrapper.text()
    expect(text).toContain('读不到查询历史')
    expect(text).toContain('我的查询')
    expect(mocks.queryFavorites).toHaveBeenCalled()

    const retry = wrapper.findAll('button').find((b) => b.text().includes('重试'))
    await retry.trigger('click')
    await flushPromises()
    expect(mocks.queryHistory).toHaveBeenCalledTimes(2)
  })

  it('收藏加载失败单独提示，不遮挡历史列表', async () => {
    mocks.queryFavorites.mockRejectedValueOnce(apiError('收藏库不可用'))
    wrapper = mountDrawer()
    await flushPromises()

    const text = wrapper.text()
    expect(text).toContain('读不到收藏')
    expect(text).not.toContain('还没有收藏')
    expect(text).toContain('SQL 原文未保存')

    const retry = wrapper.findAll('button').find((b) => b.text().includes('重试'))
    await retry.trigger('click')
    await flushPromises()
    expect(mocks.queryFavorites).toHaveBeenCalledTimes(2)
  })

  it('加载更多同步 source/degraded，失败时页内可重试', async () => {
    mocks.queryHistory.mockResolvedValueOnce({
      ...HISTORY,
      items: [HISTORY.items[2]],
      nextCursor: 'cursor-1',
      source: 'db',
      degraded: false
    })
    wrapper = mountDrawer()
    await flushPromises()

    const loadMore = wrapper.findAll('button').find((b) => b.text() === '加载更多')
    expect(loadMore).toBeTruthy()

    mocks.queryHistory.mockRejectedValueOnce(apiError('审计库连接断开'))
    await loadMore.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('加载更多失败')
    expect(wrapper.findAll('button').some((b) => b.text() === '加载更多')).toBe(true)

    mocks.queryHistory.mockResolvedValueOnce({
      items: [HISTORY.items[0]],
      nextCursor: null,
      source: 'buffer',
      degraded: true
    })
    const retry = wrapper.findAll('button').find((b) => b.text().includes('重试'))
    await retry.trigger('click')
    await flushPromises()

    expect(mocks.queryHistory).toHaveBeenLastCalledWith({ limit: 50, cursor: 'cursor-1' })
    expect(wrapper.text()).toContain('降级：本实例内存缓冲（buffer）')
    expect(wrapper.text()).toContain('select 1')
    expect(wrapper.findAll('button').some((b) => b.text() === '加载更多')).toBe(false)
  })
})
