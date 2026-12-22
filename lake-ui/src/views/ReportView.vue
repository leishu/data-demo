<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { api } from '@/api'
import ErrorNotice from '@/components/ErrorNotice.vue'
import { fmtDay, fmtTime } from '@/utils'
import ReportChart from './reports/ReportChart.vue'
import { buildCategoryOption, buildTrendOption, readReportTheme } from './reports/reportChartOptions.js'
import {
  categoryColor,
  deltaPpView,
  deltaRatioView,
  filterSummary,
  fmtCompactMoney,
  fmtDecimal2,
  fmtMoneyFull,
  fmtNumber,
  fmtPct,
  OTHER_COLOR,
  spanDaysInclusive,
  toNumber
} from './reports/reportFormat.js'

const theme = ref(readReportTheme())
const data = ref(null)
const loading = ref(false)
const error = ref(null)

const rangeDays = ref(7)
const customRange = ref(null)
const lastValidCustomRange = ref(null)
const merchantId = ref(null)
const category = ref(null)

const merchantOptions = ref([])
const merchantHasMore = ref(false)
const merchantOffset = ref(0)
const merchantKeyword = ref('')
const merchantLoading = ref(false)
const merchantLoadingMore = ref(false)
const merchantPageCache = new Map()
const OPTION_CACHE_MAX = 100
let merchantSeq = 0
let merchantDebounce = null

const categoryOptions = ref([])
const categoryHasMore = ref(false)
const categoryOffset = ref(0)
const categoryKeyword = ref('')
const categoryLoading = ref(false)
const categoryLoadingMore = ref(false)
const categoryPageCache = new Map()
let categorySeq = 0
let categoryDebounce = null

let overviewSeq = 0
let overviewAbort = null
let overviewDebounce = null
let disposed = false

const hasCustomRange = computed(
  () => Array.isArray(customRange.value)
    && customRange.value.length === 2
    && Boolean(customRange.value[0])
    && Boolean(customRange.value[1])
)

const overviewPayload = computed(() => {
  const payload = {}
  if (hasCustomRange.value) {
    payload.from = customRange.value[0]
    payload.to = customRange.value[1]
  } else {
    payload.rangeDays = rangeDays.value
  }
  if (merchantId.value) payload.merchantId = merchantId.value
  if (category.value) payload.category = category.value
  return payload
})

const kpis = computed(() => data.value?.kpis || {})
const trend = computed(() => data.value?.trend || [])
const daily = computed(() => data.value?.daily || [])
const topMerchants = computed(() => data.value?.topMerchants || [])
const categories = computed(() => data.value?.categories || [])
const categoryOther = computed(() => data.value?.categoryOther || null)
const noData = computed(() => Boolean(data.value) && data.value.latestDt === null)
const showLag = computed(() => {
  const lag = toNumber(data.value?.dataLagDays)
  return lag !== null && lag >= 2
})
const rangeText = computed(() => (
  data.value?.from && data.value?.to ? `${data.value.from} ~ ${data.value.to}` : '—'
))
const activeRangeText = computed(() => {
  if (hasCustomRange.value) return '自定义区间'
  return rangeDays.value === 30 ? '近 30 天' : '近 7 天'
})
const singleMerchant = computed(() => Boolean(merchantId.value))
const filterSummaryText = computed(() => filterSummary(merchantId.value, category.value))
const dailyRowCount = computed(() => daily.value.length)
const trendHasRows = computed(() => trend.value.length > 0)

const gmvDelta = computed(() => deltaRatioView(
  kpis.value.gmv?.deltaRatio,
  kpis.value.gmv?.previous
))
const netDelta = computed(() => deltaRatioView(
  kpis.value.netRevenue?.deltaRatio,
  kpis.value.netRevenue?.previous
))
const ordersDelta = computed(() => deltaRatioView(
  kpis.value.orders?.deltaRatio,
  kpis.value.orders?.previous
))
const refundDelta = computed(() => deltaPpView(
  kpis.value.refundRate?.deltaPp,
  kpis.value.refundRate?.value,
  kpis.value.refundRate?.previous
))

const trendOption = computed(() => buildTrendOption(trend.value, theme.value))
const categoryOption = computed(
  () => buildCategoryOption(categories.value, categoryOther.value, theme.value)
)
const trendAriaLabel = computed(() => {
  const from = data.value?.from || trend.value[0]?.dt || ''
  const to = data.value?.to || trend.value[trend.value.length - 1]?.dt || ''
  return `GMV、净收入与退款率趋势图，${from} 至 ${to}，共 ${trend.value.length} 个业务日；缺失日期不做 0 处理`
})

const categoryLegend = computed(() => {
  const items = categories.value.slice(0, 10).map((item) => ({
    key: `category-${item.category}`,
    name: item.category,
    gmv: item.gmv,
    share: item.share,
    color: categoryColor(item.category)
  }))
  if (categoryOther.value) {
    items.push({
      key: 'category-other',
      name: '其他',
      gmv: categoryOther.value.gmv,
      share: categoryOther.value.share,
      color: OTHER_COLOR
    })
  }
  return items
})
const categoryAriaLabel = computed(() => {
  const names = categoryLegend.value.map((item) => item.name).join('、')
  return `品类 GMV 结构环形图：${names || '暂无数据'}`
})

const merchantChoices = computed(() => withSelected(merchantOptions.value, merchantId.value))
const categoryChoices = computed(() => withSelected(categoryOptions.value, category.value))

function withSelected(
  options,
  selected) {
  if (!selected || options.includes(selected)) return options
  return [selected, ...options]
}

function spanTooWide(range) {
  if (!Array.isArray(range) || range.length !== 2 || !range[0] || !range[1]) return false
  return spanDaysInclusive(range[0], range[1]) > 366
}

function selectQuickRange(days) {
  rangeDays.value = days
  customRange.value = null
  lastValidCustomRange.value = null
  loadOverview()
}

function onCustomRangeChange(value) {
  if (!Array.isArray(value) || value.length !== 2 || !value[0] || !value[1]) {
    customRange.value = null
    lastValidCustomRange.value = null
    if (rangeDays.value !== 7 && rangeDays.value !== 30) rangeDays.value = 7
    loadOverview()
    return
  }
  if (spanTooWide(value)) {
    ElMessage.warning('自定义业务日区间最大 366 天，请缩短范围')
    // 回退到上一个合法状态（自定义区间或当前快捷段），保持界面高亮与已加载数据一致
    const fallback = lastValidCustomRange.value ? [...lastValidCustomRange.value] : null
    nextTick(() => {
      customRange.value = fallback
    })
    return
  }
  lastValidCustomRange.value = [value[0], value[1]]
  customRange.value = [value[0], value[1]]
  loadOverview()
}

function onMerchantChange() {
  scheduleOverview()
}

function onCategoryChange() {
  scheduleOverview()
}

function scheduleOverview() {
  clearTimeout(overviewDebounce)
  overviewDebounce = setTimeout(() => {
    overviewDebounce = null
    loadOverview()
  }, 250)
}

async function loadOverview() {
  clearTimeout(overviewDebounce)
  overviewDebounce = null
  const seq = ++overviewSeq
  if (overviewAbort) {
    overviewAbort.abort()
    overviewAbort = null
  }
  const controller = new AbortController()
  overviewAbort = controller
  loading.value = true
  error.value = null
  try {
    const result = await api.reportOverview(overviewPayload.value, controller.signal)
    if (disposed || seq !== overviewSeq) return
    data.value = result
  } catch (e) {
    if (e?.name === 'AbortError' || disposed || seq !== overviewSeq) return
    data.value = null
    error.value = e
  } finally {
    if (!disposed && seq === overviewSeq) {
      loading.value = false
      overviewAbort = null
    }
  }
}

function searchMerchants(query) {
  const keyword = String(query || '').trim()
  merchantKeyword.value = keyword
  clearTimeout(merchantDebounce)
  merchantDebounce = setTimeout(() => {
    merchantDebounce = null
    fetchMerchantPage(keyword, 0, false)
  }, 250)
}

async function fetchMerchantPage(
  keyword,
  offset,
  append) {
  const token = ++merchantSeq
  if (append) merchantLoadingMore.value = true
  else merchantLoading.value = true
  try {
    const cacheKey = `${keyword}|${offset}|50`
    let page = merchantPageCache.get(cacheKey)
    if (!page) {
      page = await api.reportMerchants({ keyword, limit: 50, offset })
      rememberPage(merchantPageCache, cacheKey, page)
    }
    if (disposed || token !== merchantSeq) return
    const items = (page.items || [])
      .map((item) => item.merchantId)
      .filter((value) => value !== null && value !== undefined && value !== '')
    if (append) {
      const merged = merchantOptions.value.slice()
      for (const value of items) {
        if (!merged.includes(value)) merged.push(value)
      }
      merchantOptions.value = merged
    } else {
      merchantOptions.value = items
    }
    if (merchantId.value && !merchantOptions.value.includes(merchantId.value)) {
      merchantOptions.value = [merchantId.value, ...merchantOptions.value]
    }
    merchantHasMore.value = Boolean(page.hasMore)
    merchantOffset.value = offset + items.length
  } catch (e) {
    if (e?.name === 'AbortError' || disposed || token !== merchantSeq) return
    if (e?.code === 'REQUEST_RATE_LIMITED') {
      ElMessage.warning('搜索过于频繁，请稍后再试')
    } else {
      ElMessage.error(e?.message || '商户下拉加载失败，请稍后重试')
    }
  } finally {
    if (!disposed && token === merchantSeq) {
      merchantLoading.value = false
      merchantLoadingMore.value = false
    }
  }
}

function rememberPage(
  cache,
  key,
  page) {
  if (!cache.has(key) && cache.size >= OPTION_CACHE_MAX) {
    const oldestKey = cache.keys().next().value
    if (oldestKey !== undefined) cache.delete(oldestKey)
  }
  cache.set(key, page)
}

function loadMoreMerchants() {
  if (!merchantHasMore.value || merchantLoadingMore.value) return
  fetchMerchantPage(merchantKeyword.value, merchantOffset.value, true)
}

function searchCategories(query) {
  const keyword = String(query || '').trim()
  categoryKeyword.value = keyword
  clearTimeout(categoryDebounce)
  categoryDebounce = setTimeout(() => {
    categoryDebounce = null
    fetchCategoryPage(keyword, 0, false)
  }, 250)
}

async function fetchCategoryPage(
  keyword,
  offset,
  append) {
  const token = ++categorySeq
  if (append) categoryLoadingMore.value = true
  else categoryLoading.value = true
  try {
    const cacheKey = `${keyword}|${offset}|100`
    let page = categoryPageCache.get(cacheKey)
    if (!page) {
      page = await api.reportCategories({ keyword, limit: 100, offset })
      rememberPage(categoryPageCache, cacheKey, page)
    }
    if (disposed || token !== categorySeq) return
    const items = (page.items || [])
      .map((item) => item.category)
      .filter((value) => value !== null && value !== undefined && value !== '')
    if (append) {
      const merged = categoryOptions.value.slice()
      for (const value of items) {
        if (!merged.includes(value)) merged.push(value)
      }
      categoryOptions.value = merged
    } else {
      categoryOptions.value = items
    }
    if (category.value && !categoryOptions.value.includes(category.value)) {
      categoryOptions.value = [category.value, ...categoryOptions.value]
    }
    categoryHasMore.value = Boolean(page.hasMore)
    categoryOffset.value = offset + items.length
  } catch (e) {
    if (e?.name === 'AbortError' || disposed || token !== categorySeq) return
    if (e?.code === 'REQUEST_RATE_LIMITED') {
      ElMessage.warning('搜索过于频繁，请稍后再试')
    } else {
      ElMessage.error(e?.message || '品类下拉加载失败，请稍后重试')
    }
  } finally {
    if (!disposed && token === categorySeq) {
      categoryLoading.value = false
      categoryLoadingMore.value = false
    }
  }
}

function loadMoreCategories() {
  if (!categoryHasMore.value || categoryLoadingMore.value) return
  fetchCategoryPage(categoryKeyword.value, categoryOffset.value, true)
}

function deltaClass(tone) {
  return tone === 'up' ? 'is-up' : tone === 'down' ? 'is-down' : 'is-flat'
}

function rankBarWidth(
  item,
  list) {
  const max = Math.max(...list.map((row) => toNumber(row.gmv) || 0), 0)
  const value = toNumber(item.gmv) || 0
  if (max <= 0) return 0
  return Math.max(0, Math.min(100, (value / max) * 100))
}

onMounted(() => {
  theme.value = readReportTheme()
  loadOverview()
  fetchMerchantPage('', 0, false)
  fetchCategoryPage('', 0, false)
})

onBeforeUnmount(() => {
  disposed = true
  clearTimeout(overviewDebounce)
  clearTimeout(merchantDebounce)
  clearTimeout(categoryDebounce)
  if (overviewAbort) overviewAbort.abort()
})
</script>

<template>
  <div class="report-page">
    <div class="filter-bar" role="search" aria-label="经营报表筛选">
      <div class="quick-range" role="group" aria-label="快捷日期范围">
        <button
          type="button"
          class="quick-btn"
          :class="{ active: !hasCustomRange && rangeDays === 7 }"
          :aria-pressed="!hasCustomRange && rangeDays === 7"
          @click="selectQuickRange(7)"
        >
          近 7 天
        </button>
        <button
          type="button"
          class="quick-btn"
          :class="{ active: !hasCustomRange && rangeDays === 30 }"
          :aria-pressed="!hasCustomRange && rangeDays === 30"
          @click="selectQuickRange(30)"
        >
          近 30 天
        </button>
      </div>

      <el-date-picker
        v-model="customRange"
        type="daterange"
        value-format="YYYY-MM-DD"
        range-separator="至"
        start-placeholder="开始业务日"
        end-placeholder="结束业务日"
        size="small"
        class="range-picker"
        aria-label="自定义业务日区间"
        @change="onCustomRangeChange"
      />

      <el-select
        v-model="merchantId"
        filterable
        remote
        clearable
        :remote-method="searchMerchants"
        :loading="merchantLoading"
        placeholder="全部商户"
        size="small"
        class="filter-select"
        aria-label="商户筛选"
        @change="onMerchantChange"
      >
        <el-option label="全部商户" value="" />
        <el-option
          v-for="item in merchantChoices"
          :key="item"
          :label="item"
          :value="item"
        />
        <template #footer>
          <div class="select-footer">
            <el-button
              v-if="merchantHasMore"
              text
              size="small"
              :loading="merchantLoadingMore"
              @click.stop="loadMoreMerchants"
            >
              加载更多
            </el-button>
            <span v-else class="faint">没有更多了</span>
          </div>
        </template>
      </el-select>

      <el-select
        v-model="category"
        filterable
        remote
        clearable
        :remote-method="searchCategories"
        :loading="categoryLoading"
        placeholder="全部品类"
        size="small"
        class="filter-select"
        aria-label="品类筛选"
        @change="onCategoryChange"
      >
        <el-option label="全部品类" value="" />
        <el-option
          v-for="item in categoryChoices"
          :key="item"
          :label="item"
          :value="item"
        />
        <template #footer>
          <div class="select-footer">
            <el-button
              v-if="categoryHasMore"
              text
              size="small"
              :loading="categoryLoadingMore"
              @click.stop="loadMoreCategories"
            >
              加载更多
            </el-button>
            <span v-else class="faint">没有更多了</span>
          </div>
        </template>
      </el-select>

      <span class="range-echo">
        业务日 <code>{{ rangeText }}</code>
      </span>

      <span class="filter-spacer" />

      <el-button
        type="primary"
        size="small"
        :loading="loading"
        :disabled="loading"
        aria-label="刷新经营报表"
        @click="loadOverview"
      >
        刷新
      </el-button>
    </div>

    <div class="report-meta">
      <span>最新业务日 <strong class="mono">{{ data?.latestDt ? fmtDay(data.latestDt) : '—' }}</strong></span>
      <span>最近更新时间 <strong class="mono">{{ data?.dataUpdatedAt ? fmtTime(data.dataUpdatedAt) : '—' }}</strong></span>
      <el-tag v-if="data?.currency" size="small" effect="plain" type="info">{{ data.currency }}</el-tag>
      <el-tag
        v-if="showLag"
        size="small"
        type="warning"
        effect="light"
        :title="`最新业务日距预期业务日 ${data.dataLagDays} 天`"
      >
        数据可能滞后（若存在停业/无业务日可忽略）
      </el-tag>
      <el-tag v-if="filterSummaryText" size="small" effect="light" type="primary">
        {{ filterSummaryText }}
      </el-tag>
    </div>

    <el-alert
      v-if="noData && !error"
      type="info"
      :closable="false"
      show-icon
      title="数据源暂无业务数据：最新业务日为空，指标与日期轴均为空态"
      class="report-alert"
    />

    <ErrorNotice
      v-if="error"
      :error="error"
      title="经营报表查询失败"
      @retry="loadOverview"
    />

    <div v-if="loading && !data && !error" class="report-loading">
      <el-skeleton :rows="8" animated />
    </div>

    <div
      v-if="data"
      class="report-content"
      :class="{ 'is-refreshing': loading }"
      :aria-busy="loading"
    >
      <div v-if="loading" class="refresh-hint" role="status">正在加载报表…</div>
      <section class="kpi-grid" aria-label="核心指标">
        <article class="kpi-card is-hero">
          <div class="kpi-label">
            <span>GMV 成交总额</span>
            <span class="faint">{{ activeRangeText }}</span>
          </div>
          <div class="kpi-value">{{ fmtCompactMoney(kpis.gmv?.value) }}</div>
          <div class="kpi-sub">
            <el-tooltip :content="gmvDelta.title" placement="top" :show-after="120">
              <span
                class="delta"
                :class="deltaClass(gmvDelta.tone)"
                :title="gmvDelta.title"
              >{{ gmvDelta.glyph }} {{ gmvDelta.text }}</span>
            </el-tooltip>
            <span class="faint">
              日均 {{ fmtCompactMoney(kpis.gmv?.dailyAvg) }} · 上期 {{ fmtCompactMoney(kpis.gmv?.previous) }}
            </span>
          </div>
        </article>

        <article class="kpi-card">
          <div class="kpi-label">
            <span>净收入</span>
            <span class="faint">GMV − 退款</span>
          </div>
          <div class="kpi-value">{{ fmtCompactMoney(kpis.netRevenue?.value) }}</div>
          <div class="kpi-sub">
            <el-tooltip :content="netDelta.title" placement="top" :show-after="120">
              <span
                class="delta"
                :class="deltaClass(netDelta.tone)"
                :title="netDelta.title"
              >{{ netDelta.glyph }} {{ netDelta.text }}</span>
            </el-tooltip>
            <span class="faint">
              日均 {{ fmtCompactMoney(kpis.netRevenue?.dailyAvg) }} · 上期 {{ fmtCompactMoney(kpis.netRevenue?.previous) }}
            </span>
          </div>
        </article>

        <article class="kpi-card">
          <div class="kpi-label">
            <span>有效订单数</span>
            <span class="faint">orders</span>
          </div>
          <div class="kpi-value">{{ fmtNumber(kpis.orders?.value) }}</div>
          <div class="kpi-sub">
            <el-tooltip :content="ordersDelta.title" placement="top" :show-after="120">
              <span
                class="delta"
                :class="deltaClass(ordersDelta.tone)"
                :title="ordersDelta.title"
              >{{ ordersDelta.glyph }} {{ ordersDelta.text }}</span>
            </el-tooltip>
            <span class="faint">
              日均 {{ fmtDecimal2(kpis.orders?.dailyAvg) }} · 日均下单人次 {{ fmtDecimal2(kpis.orders?.buyerVisitsDailyAvg) }}
            </span>
          </div>
        </article>

        <article class="kpi-card">
          <div class="kpi-label">
            <span>退款率</span>
            <span class="faint">refund_amount / GMV</span>
          </div>
          <div class="kpi-value">{{ fmtPct(kpis.refundRate?.value, 2) }}</div>
          <div class="kpi-sub">
            <el-tooltip :content="refundDelta.title" placement="top" :show-after="120">
              <span
                class="delta"
                :class="deltaClass(refundDelta.tone)"
                :title="refundDelta.title"
              >{{ refundDelta.glyph }} {{ refundDelta.text }}</span>
            </el-tooltip>
            <span class="faint">上期 {{ fmtPct(kpis.refundRate?.previous, 2) }}</span>
          </div>
        </article>
      </section>

      <section class="grid-main">
        <el-card class="report-card chart-card">
          <template #header>
            <div class="card-head">
              <div>
                <h3>GMV、净收入与退款率趋势</h3>
                <div class="faint">按业务日 dt（UTC 日标签）聚合 · 共 {{ trend.length }} 个业务日</div>
              </div>
              <div class="card-head-right">
                <div class="faint">日均 GMV</div>
                <div class="mono">{{ fmtCompactMoney(kpis.gmv?.dailyAvg) }}</div>
              </div>
            </div>
          </template>
          <div class="chart-legend" aria-hidden="true">
            <span><i class="legend-dot" style="background: #5aa2f0" />GMV</span>
            <span><i class="legend-dot" style="background: #3ddc97" />净收入</span>
            <span><i class="legend-dot is-dashed" style="background: #f0b74c" />退款率（右轴）</span>
          </div>
          <div v-if="trendHasRows" class="chart-wrap">
            <ReportChart
              :option="trendOption"
              height="286px"
              :aria-label="trendAriaLabel"
            />
            <div class="chart-a11y-note">
              缺失日按空点断开连接（不当作 0），阴影区间表示缺失日期。
            </div>
          </div>
          <el-empty v-else description="所选区间暂无趋势数据" :image-size="56" />
        </el-card>

        <el-card class="report-card rank-card">
          <template #header>
            <div class="card-head">
              <h3>商户排行 Top 5</h3>
              <span class="faint">按 GMV</span>
            </div>
          </template>

          <div v-if="singleMerchant" class="filter-summary">
            <div class="summary-title">已按单商户筛选，隐藏商户排行</div>
            <p class="mono">{{ filterSummaryText || `当前筛选：商户 ${merchantId}` }}</p>
            <p class="faint">品类结构仍按该商户展示；服务端固定执行 3 条业务 SQL。</p>
          </div>

          <div v-else-if="topMerchants.length" class="rank-list">
            <div v-for="(item, index) in topMerchants" :key="item.merchantId" class="rank-row">
              <div class="rank-top">
                <span class="rank-index mono">{{ String(index + 1).padStart(2, '0') }}</span>
                <span class="rank-name mono">{{ item.merchantId }}</span>
                <span class="rank-amount">{{ fmtCompactMoney(item.gmv) }}</span>
                <span class="rank-share">{{ fmtPct(item.share, 1) }}</span>
              </div>
              <div class="progress-track">
                <div
                  class="progress-fill"
                  :style="{ width: `${rankBarWidth(item, topMerchants)}%` }"
                />
              </div>
            </div>
          </div>

          <el-empty v-else description="当前筛选下暂无商户数据" :image-size="56" />

          <div class="note">
            下单人次为按分组人次求和，跨日/跨品类不去重；固定口径买家数需回查明细表（本版不提供）。
          </div>
        </el-card>
      </section>

      <section class="grid-bottom">
        <el-card class="report-card category-card">
          <template #header>
            <div class="card-head">
              <h3>品类结构</h3>
              <span class="faint">GMV 占比 · Top 10 + 其他</span>
            </div>
          </template>

          <div v-if="categoryLegend.length" class="donut-wrap">
            <div class="donut-chart">
              <ReportChart
                :option="categoryOption"
                height="148px"
                :aria-label="categoryAriaLabel"
              />
              <div class="donut-center">
                <strong>{{ categoryLegend.length }} 个品类</strong>
                <span>GMV {{ fmtCompactMoney(kpis.gmv?.value) }}</span>
              </div>
            </div>
            <ul class="donut-legend" aria-label="品类结构图例">
              <li v-for="item in categoryLegend" :key="item.key" class="donut-legend-row">
                <span class="color-chip" :style="{ background: item.color }" />
                <span class="legend-name">{{ item.name }}</span>
                <span class="legend-value">{{ fmtPct(item.share, 1) }} · {{ fmtCompactMoney(item.gmv) }}</span>
              </li>
            </ul>
          </div>
          <el-empty v-else description="当前筛选下暂无品类数据" :image-size="56" />
        </el-card>

        <el-card class="report-card daily-card">
          <template #header>
            <div class="card-head">
              <h3>每日明细</h3>
              <span class="faint">{{ dailyRowCount }} 行 · 展示所选区间全部业务日</span>
            </div>
          </template>

          <el-table
            :data="daily"
            size="small"
            height="310"
            class="daily-table"
            empty-text="所选区间暂无数据"
            aria-label="每日经营指标明细"
          >
            <el-table-column prop="dt" label="业务日" min-width="100">
              <template #default="{ row }">
                <span class="mono">{{ row.dt }}</span>
              </template>
            </el-table-column>
            <el-table-column label="GMV" align="right" min-width="108">
              <template #default="{ row }">
                <span class="mono">{{ fmtMoneyFull(row.gmv) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="净收入" align="right" min-width="108">
              <template #default="{ row }">
                <span class="mono">{{ fmtMoneyFull(row.netRevenue) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="有效订单" align="right" min-width="82">
              <template #default="{ row }">
                <span class="mono">{{ fmtNumber(row.orders) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="下单人次" align="right" min-width="82">
              <template #default="{ row }">
                <span class="mono">{{ fmtNumber(row.buyerVisits) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="退款率" align="right" min-width="80">
              <template #default="{ row }">
                <span class="mono">{{ fmtPct(row.refundRate, 2) }}</span>
              </template>
            </el-table-column>
          </el-table>

          <div class="note">
            口径来自语义层：gmv / net_revenue / orders / refund_rate；维度白名单 dt · merchant_id · category · channel。
            金额单位 CNY（¥）；缺失日展示 —，不按 0 处理。
          </div>
        </el-card>
      </section>

      <footer class="report-footnote">
        <span>下单人次为按分组人次求和，跨日/跨品类不去重。</span>
        <span>数据来源：iceberg.lake.gold_daily_revenue；业务日为 UTC 日标签。</span>
        <span>每次查询消耗 1 个查询配额并记录 report.query 审计事件。</span>
      </footer>
    </div>
  </div>
</template>

<style scoped src="./reports/report.css"></style>
