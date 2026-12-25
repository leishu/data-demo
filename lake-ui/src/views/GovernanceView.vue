<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { Loading } from '@element-plus/icons-vue'
import { api } from '@/api'
import { fmtDay, fmtMinute, fmtTime } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'
import { auth } from '@/auth'

const PAGE_SIZES = [10, 20, 50]

const assets = ref([])
const lineage = ref(null)
const selectedTable = ref('gold_daily_revenue')
const loading = ref(false)
const error = ref(null)
const showAll = ref(false)

// 质量检查两种视图：
//   latest  = 每项检查最新一次观测（一行一项，行数上界=检查项数，不分页），页头徽标和表格都用它
//   history = ops.dq_results 历史明细分页（一行=某次运行的一项检查，回填再乘逻辑日）
const dqViewMode = ref('latest')
const dqChecks = ref([])
const dqLatestRows = ref([])
const dqLatestFailedChecks = computed(() => dqLatestRows.value.filter((r) => !r.passed).length)
const dqLatestErrorChecks = computed(
  () => dqLatestRows.value.filter((r) => !r.passed && r.severity === 'ERROR').length)
// 看板分母用注册表（/dq/checks）：/dq/latest 只返回有观测记录的项，不能当总数
const dqTotalChecks = computed(() => dqChecks.value.length)
const dqPassedChecks = computed(() => dqLatestRows.value.filter((r) => r.passed).length)
const dqUnobservedChecks = computed(
  () => Math.max(0, dqTotalChecks.value - dqLatestRows.value.length))
const dqLatestCheckedMs = computed(() => {
  const times = dqLatestRows.value
    .map((r) => r.checkedMs)
    .filter((ms) => typeof ms === 'number' && ms > 0)
  return times.length ? Math.max(...times) : null
})
const canBatch = computed(() => (auth.roles || []).includes('BATCH'))

// 阈值配置（P1）：默认阈值 + 状态库覆盖值，修改必须带理由并写审计
const thresholdVisible = ref(false)
const thresholdRows = ref([])
const thresholdLoading = ref(false)
const thresholdError = ref(null)
const thresholdSaving = ref(false)
const thresholdMessage = ref('')
const thresholdForm = ref({ check: '', label: '', threshold: '', reason: '' })

const dqRows = ref([])
const dqTotal = ref(0)
const dqPageNumber = ref(1)
const dqPageSize = ref(20)
const dqLoading = ref(false)

// 保留审计：服务端分页
const retentionRows = ref([])
const retentionTotal = ref(0)
const retentionPageNumber = ref(1)
const retentionPageSize = ref(20)

// 最近写入：服务端分页，跟随选中的表（换表回到第 1 页）
const runsPageNumber = ref(1)
const runsPageSize = ref(10)

function offsetOf(pageNumber, pageSize) {
  return (pageNumber - 1) * pageSize
}

function severityType(severity) {
  return severity === 'ERROR' ? 'danger' : 'warning'
}

function num(value) {
  return value === null || value === undefined ? '—' : Number(value).toFixed(4)
}

function runHref(runId) {
  return `#/jobs?run=${encodeURIComponent(runId || '')}`
}

const SPARK_W = 260
const SPARK_H = 52

// 趋势弹窗：只有 scope === 'DAY' 的检查项才有按日趋势（全表口径项后端会 404，不请求）
const trendDialog = ref(false)
const trendCheck = ref('')
const trend = ref({ loading: false, error: null, data: null })

async function openTrend(check) {
  trendCheck.value = check
  trendDialog.value = true
  await loadTrend(check)
}

async function loadTrend(check) {
  trend.value = { loading: true, error: null, data: null }
  try {
    const data = await api.dqTrend(check, 30)
    // 快速切换检查项时旧请求可能晚回来：只认当前弹窗对应的那一个，避免旧数据覆盖
    if (check !== trendCheck.value) return
    trend.value = { loading: false, error: null, data }
  } catch (e) {
    if (check !== trendCheck.value) return
    // 失败可重试：弹窗里给「重试」按钮，不靠关掉重开
    trend.value = { loading: false, error: e, data: null }
  }
}

function sparkX(index, count) {
  return count <= 1 ? SPARK_W / 2 : (index / (count - 1)) * SPARK_W
}

function trendMax() {
  const data = trend.value.data
  if (!data) return 1
  const values = data.points.map((p) => Number(p.observed) || 0)
  return Math.max(Number(data.threshold) || 0, ...values, 0.001)
}

function sparkY(observed) {
  return SPARK_H - ((Number(observed) || 0) / trendMax()) * SPARK_H
}

function thresholdY() {
  return sparkY(trend.value.data?.threshold || 0)
}

function sparkPoints() {
  const data = trend.value.data
  if (!data) return ''
  return data.points
    .map((p, i) => `${sparkX(i, data.points.length).toFixed(1)},${sparkY(p.observed).toFixed(1)}`)
    .join(' ')
}

function freshnessTag(row) {
  const status = row.freshness?.status
  return ({ OK: 'success', WARN: 'warning', BREACH: 'danger', UNKNOWN: 'info' })[status] || 'info'
}

/** 资产档案里的字节数：接口可能没采集到指标（null），统一显示 — */
function fmtBytes(bytes) {
  if (typeof bytes !== 'number' || !Number.isFinite(bytes) || bytes < 0) return '—'
  if (bytes < 1024) return `${bytes} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let value = bytes / 1024
  let unit = 0
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024
    unit += 1
  }
  return `${value.toFixed(value >= 100 ? 0 : 1)} ${units[unit]}`
}

function fmtNumber(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toLocaleString() : '—'
}

const tableOptions = computed(() =>
  assets.value.length ? assets.value.map((a) => a.table) : ['bronze_orders', 'silver_orders', 'gold_daily_revenue'])

// 质量检查表格：逻辑日 / 运行 / 时间 三列是「这次观测属于哪次运行」的元信息，
// 同一 run 的相邻行值相同（时间按分钟展示，同一 run 写完 7~12 项只差几秒），合并单元格避免每行重复。
// 逻辑日与时间都带上 runId 做分组键：跨 run 即使值相同也不合并，避免把两次运行的记录并成一块。
const dqTableRows = computed(() => (dqViewMode.value === 'latest' ? dqLatestRows.value : dqRows.value))

function dqMergeKey(row, property) {
  const runId = row.runId || ''
  if (property === 'runId') return runId
  if (property === 'logicalDate') return `${runId}|${row.logicalDate || ''}`
  if (property === 'checkedMs') return `${runId}|${fmtMinute(row.checkedMs)}`
  return null
}

/** 连续相同值合成一块：块首行给 rowspan=块大小，块内其余行给 0（不渲染） */
function groupSpans(rows, property) {
  const spans = rows.map(() => 0)
  let start = 0
  for (let i = 1; i <= rows.length; i += 1) {
    const boundary = i === rows.length
      || dqMergeKey(rows[i], property) !== dqMergeKey(rows[start], property)
    if (boundary) {
      spans[start] = i - start
      start = i
    }
  }
  return spans
}

const dqSpans = computed(() => ({
  logicalDate: groupSpans(dqTableRows.value, 'logicalDate'),
  runId: groupSpans(dqTableRows.value, 'runId'),
  checkedMs: groupSpans(dqTableRows.value, 'checkedMs')
}))

function dqSpanMethod({ rowIndex, column }) {
  // 只有最新状态表格合并同一次运行的元信息列；历史明细一行一次检查，逐行展示不合并
  if (dqViewMode.value !== 'latest') return { rowspan: 1, colspan: 1 }
  const spans = dqSpans.value[column.property]
  if (!spans) return { rowspan: 1, colspan: 1 }
  return { rowspan: spans[rowIndex] || 0, colspan: 1 }
}

async function loadThresholds() {
  thresholdLoading.value = true
  thresholdError.value = null
  try {
    thresholdRows.value = (await api.dqThresholds()) || []
  } catch (e) {
    thresholdRows.value = []
    thresholdError.value = e
  } finally {
    thresholdLoading.value = false
  }
}

function openThresholds() {
  thresholdMessage.value = ''
  thresholdForm.value = { check: '', label: '', threshold: '', reason: '' }
  thresholdVisible.value = true
  loadThresholds()
}

function editThreshold(row) {
  thresholdMessage.value = ''
  thresholdForm.value = {
    check: row.check,
    label: row.label,
    threshold: String(row.effectiveThreshold),
    reason: ''
  }
}

async function saveThreshold() {
  const form = thresholdForm.value
  if (!form.check) return
  const value = Number(form.threshold)
  if (!form.threshold || Number.isNaN(value) || value < 0) {
    thresholdMessage.value = '阈值必须是非负数字'
    return
  }
  if (!form.reason.trim()) {
    thresholdMessage.value = '请填写修改理由（用于审计留痕）'
    return
  }
  thresholdSaving.value = true
  thresholdError.value = null
  thresholdMessage.value = ''
  try {
    await api.updateDqThreshold(form.check, { threshold: value, reason: form.reason.trim() })
    thresholdMessage.value = `${form.label} 阈值已更新为 ${value}`
    thresholdForm.value = { check: '', label: '', threshold: '', reason: '' }
    await loadThresholds()
  } catch (e) {
    thresholdError.value = e
  } finally {
    thresholdSaving.value = false
  }
}

async function resetThreshold(row) {
  thresholdSaving.value = true
  thresholdError.value = null
  thresholdMessage.value = ''
  try {
    await api.resetDqThreshold(row.check)
    thresholdMessage.value = `${row.label} 已恢复默认阈值 ${row.defaultThreshold}`
    if (thresholdForm.value.check === row.check) {
      thresholdForm.value = { check: '', label: '', threshold: '', reason: '' }
    }
    await loadThresholds()
  } catch (e) {
    thresholdError.value = e
  } finally {
    thresholdSaving.value = false
  }
}

async function loadDq() {
  dqLoading.value = true
  error.value = null
  try {
    const page = await api.dqResults({
      limit: dqPageSize.value,
      offset: offsetOf(dqPageNumber.value, dqPageSize.value),
      failedOnly: !showAll.value
    })
    dqRows.value = page?.items || []
    dqTotal.value = page?.total || 0
  } catch (e) {
    dqRows.value = []
    dqTotal.value = 0
    error.value = e
  } finally {
    dqLoading.value = false
  }
}

async function onDqModeChange() {
  error.value = null
  if (dqViewMode.value === 'history') {
    await loadDq()
    return
  }
  try {
    dqLatestRows.value = (await api.dqLatest()) || []
  } catch (e) {
    dqLatestRows.value = []
    error.value = e
  }
}

async function loadRetention() {
  try {
    const page = await api.retentionAudit({
      limit: retentionPageSize.value,
      offset: offsetOf(retentionPageNumber.value, retentionPageSize.value)
    })
    retentionRows.value = page?.items || []
    retentionTotal.value = page?.total || 0
  } catch {
    // 保留审计是补充信息：读不到就当空列表，不挡质量页
    retentionRows.value = []
    retentionTotal.value = 0
  }
}

async function loadLineage() {
  try {
    lineage.value = await api.lineage(selectedTable.value, {
      limit: runsPageSize.value,
      offset: offsetOf(runsPageNumber.value, runsPageSize.value)
    })
  } catch {
    lineage.value = null
  }
}

function onShowAllChange() {
  dqPageNumber.value = 1
  loadDq()
}

function onDqPageChange(pageNumber) {
  dqPageNumber.value = pageNumber
  loadDq()
}

function onDqSizeChange(pageSize) {
  dqPageSize.value = pageSize
  dqPageNumber.value = 1
  loadDq()
}

function onRetentionPageChange(pageNumber) {
  retentionPageNumber.value = pageNumber
  loadRetention()
}

function onRetentionSizeChange(pageSize) {
  retentionPageSize.value = pageSize
  retentionPageNumber.value = 1
  loadRetention()
}

function onRunsPageChange(pageNumber) {
  runsPageNumber.value = pageNumber
  loadLineage()
}

function onRunsSizeChange(pageSize) {
  runsPageSize.value = pageSize
  runsPageNumber.value = 1
  loadLineage()
}

async function load() {
  loading.value = true
  error.value = null
  try {
    // 目录/血缘/审计读不到不挡质量页：它们都是补充信息（各自内部兑底）
    const [latestRows, checkRows, assetRows] = await Promise.all([
      api.dqLatest(),
      api.dqChecks(),
      api.governanceAssets().catch(() => []),
      loadRetention(),
      loadLineage()
    ])
    dqLatestRows.value = Array.isArray(latestRows) ? latestRows : []
    dqChecks.value = Array.isArray(checkRows) ? checkRows : []
    assets.value = Array.isArray(assetRows) ? assetRows : []
    if (dqViewMode.value === 'history') {
      await loadDq()
    }
  } catch (e) {
    dqLatestRows.value = []
    error.value = e
  } finally {
    loading.value = false
  }
}

watch(selectedTable, () => {
  runsPageNumber.value = 1
  loadLineage()
})
onMounted(load)
</script>

<template>
  <div class="governance">
    <el-card v-if="error">
      <template #header><span class="card-title">数据治理</span></template>
      <ErrorNotice :error="error" title="读不到质量检查结果" @retry="load" />
    </el-card>

    <template v-else>
      <el-card>
        <template #header>
          <div class="card-head">
            <div class="head-left">
              <span class="card-title">质量检查</span>
              <span
                class="faint note"
                title="每项检查只看最新一次观测（DAY 项取最新逻辑日，FULL_TABLE 项取全表口径）"
              >最新观测</span>
              <el-tag
                size="small"
                type="danger"
                effect="light"
                title="每项检查最新一次观测里 severity=ERROR 且失败"
              >
                {{ dqLatestErrorChecks }} 项 ERROR
              </el-tag>
              <el-tag
                size="small"
                type="warning"
                effect="light"
                title="每项检查最新一次观测里失败"
              >
                {{ dqLatestFailedChecks }} 项失败
              </el-tag>
              <span
                class="faint note"
                title="检查项总数为注册表项数；通过/失败为最新观测统计；未检查=注册表登记但还没有观测记录"
              >
                共 {{ dqTotalChecks }} 项 · 通过 {{ dqPassedChecks }} · 失败 {{ dqLatestFailedChecks }} ·
                未检查 {{ dqUnobservedChecks }} · 最近检查 {{ dqLatestCheckedMs ? fmtMinute(dqLatestCheckedMs) : '—' }}
              </span>
            </div>
            <div class="extra">
              <el-radio-group v-model="dqViewMode" size="small" @change="onDqModeChange">
                <el-radio-button value="latest">最新状态</el-radio-button>
                <el-radio-button value="history">历史明细</el-radio-button>
              </el-radio-group>
              <el-checkbox
                v-if="dqViewMode === 'history'"
                v-model="showAll"
                size="small"
                @change="onShowAllChange"
              >
显示全部
</el-checkbox>
              <el-button
                v-if="canBatch"
                size="small"
                text
                @click="openThresholds"
              >
                阈值设置
              </el-button>
              <el-button size="small" text :loading="loading" @click="load">刷新</el-button>
            </div>
          </div>
        </template>

        <div v-if="dqViewMode === 'history' && dqLoading && !dqRows.length" class="state-box">
          <el-icon class="is-loading loading-icon"><Loading /></el-icon>
        </div>
        <el-empty
          v-else-if="!(dqViewMode === 'latest' ? dqLatestRows : dqRows).length"
          :description="dqViewMode === 'history' && !showAll ? '没有失败项' : '还没有检查结果，先跑一次 quality 作业'"
        />
        <el-table
          v-else
          :data="dqTableRows"
          size="small"
          stripe
          style="width: 100%"
          :span-method="dqSpanMethod"
        >
          <el-table-column label="结论" width="72">
            <template #default="{ row }">
              <el-tag size="small" :type="row.passed ? 'success' : 'danger'" effect="light">
                {{ row.passed ? '通过' : '失败' }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column prop="check" label="检查项" min-width="150" />
          <el-table-column label="级别" width="90">
            <template #default="{ row }">
              <el-tag size="small" :type="severityType(row.severity)" effect="light">{{ row.severity }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="实测" width="100">
            <template #default="{ row }"><span class="mono">{{ num(row.observed) }}</span></template>
          </el-table-column>
          <el-table-column label="阈值" width="100">
            <template #default="{ row }"><span class="mono">{{ num(row.threshold) }}</span></template>
          </el-table-column>
          <el-table-column label="证据" min-width="180">
            <template #default="{ row }">
              <span class="mono evidence" :title="row.detail || ''">{{ row.detail || '—' }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="logicalDate" label="逻辑日" width="110">
            <template #default="{ row }">
              <span class="mono faint" :title="row.snapshotId ? `快照 ${row.snapshotId}` : '全表口径，无逻辑日'">
                {{ row.logicalDate ? fmtDay(row.logicalDate) : '—' }}
              </span>
            </template>
          </el-table-column>
          <el-table-column prop="runId" label="运行" min-width="170">
            <template #default="{ row }">
              <a
class="run-link mono" :href="runHref(row.runId)"
                 :title="row.snapshotId ? `快照 ${row.snapshotId}` : ''"
>{{ row.runId }}</a>
            </template>
          </el-table-column>
          <el-table-column prop="checkedMs" label="时间" width="160">
            <template #default="{ row }">
              <span class="faint" :title="fmtTime(row.checkedMs)">{{ fmtMinute(row.checkedMs) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="趋势" width="74">
            <template #default="{ row }">
              <el-button v-if="row.scope === 'DAY'" size="small" text @click="openTrend(row.check)">趋势</el-button>
              <span v-else class="faint" title="全表口径项没有按日趋势">—</span>
            </template>
          </el-table-column>
        </el-table>
        <div v-if="dqViewMode === 'history' && dqTotal > 0" class="pager">
          <span class="faint pager-total">
            共 {{ dqTotal }} 条{{ showAll ? '检查记录' : '失败记录' }}（历史明细，每行一次检查）
          </span>
          <el-pagination
            :current-page="dqPageNumber"
            :page-size="dqPageSize"
            :page-sizes="PAGE_SIZES"
            :total="dqTotal"
            size="small"
            background
            layout="sizes, prev, pager, next"
            @current-change="onDqPageChange"
            @size-change="onDqSizeChange"
          />
        </div>
      </el-card>

      <el-dialog v-model="trendDialog" :title="`近 30 天趋势 · ${trendCheck}`" width="560px">
        <div class="trend">
          <div class="trend-head">
            <span class="faint">按逻辑日，每日取最新一次运行；点一下看该日证据</span>
            <span v-if="trend.data && trend.data.threshold !== null" class="faint mono">
              阈值 {{ num(trend.data.threshold) }}
            </span>
          </div>
          <div v-if="trend.loading" class="faint">加载中…</div>
          <div v-else-if="trend.error" class="trend-error">
            <span class="faint">{{ trend.error?.message || '读不到趋势' }}</span>
            <el-button size="small" text @click="loadTrend(trendCheck)">重试</el-button>
          </div>
          <div v-else-if="!(trend.data?.points || []).length" class="faint">
            这个检查项窗口内没有按日结果
          </div>
          <template v-else>
            <svg class="spark" :viewBox="`0 0 ${SPARK_W} ${SPARK_H}`">
              <line :x1="0" :x2="SPARK_W" :y1="thresholdY()" :y2="thresholdY()" class="spark-threshold" />
              <polyline :points="sparkPoints()" class="spark-line" />
              <a v-for="(p, i) in trend.data.points" :key="p.logicalDate" :href="runHref(p.runId)">
                <circle
:cx="sparkX(i, trend.data.points.length)" :cy="sparkY(p.observed)"
                        :r="p.passed ? 2.5 : 3.5" :class="['spark-dot', p.passed ? 'ok' : 'bad']"
>
                  <title>{{ fmtDay(p.logicalDate) }} · observed={{ num(p.observed) }} · {{ p.runId }}</title>
                </circle>
              </a>
            </svg>
            <div class="trend-points">
              <a
v-for="p in trend.data.points" :key="p.logicalDate" class="trend-point mono"
                 :href="runHref(p.runId)"
>
                {{ fmtDay(p.logicalDate) }} · {{ num(p.observed) }}{{ p.passed ? '' : ' ✗' }}
              </a>
            </div>
          </template>
        </div>
      </el-dialog>

      <el-dialog v-model="thresholdVisible" title="质量检查阈值设置" width="760px">
        <div class="trend-head">
          <span class="faint">
            默认阈值来自 QualityChecks 注册表；修改写入覆盖表并记审计 dq.threshold.update（需 BATCH 角色）
          </span>
          <el-button size="small" text :loading="thresholdLoading" @click="loadThresholds">刷新</el-button>
        </div>
        <div v-if="thresholdError" class="trend-error">
          <span class="faint">{{ thresholdError?.message || '读不到阈值配置' }}</span>
          <el-button size="small" text @click="loadThresholds">重新加载阈值</el-button>
        </div>
        <div v-if="thresholdMessage" class="faint note" style="margin-bottom: 8px">
          {{ thresholdMessage }}
        </div>
        <el-table v-loading="thresholdLoading" :data="thresholdRows" size="small" max-height="320">
          <el-table-column prop="label" label="检查项" min-width="150">
            <template #default="{ row }">
              <div>{{ row.label }}</div>
              <div class="faint mono" style="font-size: 11px">{{ row.check }}</div>
            </template>
          </el-table-column>
          <el-table-column prop="severity" label="级别" width="80" />
          <el-table-column prop="owner" label="责任人" width="110" />
          <el-table-column label="默认" width="90">
            <template #default="{ row }"><span class="mono">{{ num(row.defaultThreshold) }}</span></template>
          </el-table-column>
          <el-table-column label="生效" width="110">
            <template #default="{ row }">
              <span class="mono" :class="{ 'threshold-overridden': row.overridden }">
                {{ num(row.effectiveThreshold) }}
              </span>
            </template>
          </el-table-column>
          <el-table-column label="覆盖信息" min-width="170">
            <template #default="{ row }">
              <span v-if="row.overridden" class="faint" style="font-size: 11.5px">
                {{ row.updatedBy }} · {{ fmtMinute(row.updatedMs) }}<br />{{ row.reason || '—' }}
              </span>
              <span v-else class="faint">未覆盖</span>
            </template>
          </el-table-column>
          <el-table-column label="操作" width="130">
            <template #default="{ row }">
              <el-button size="small" text @click="editThreshold(row)">修改</el-button>
              <el-button
                v-if="row.overridden"
                size="small"
                text
                :disabled="thresholdSaving"
                @click="resetThreshold(row)"
              >
                恢复默认
              </el-button>
            </template>
          </el-table-column>
        </el-table>
        <div v-if="thresholdForm.check" class="threshold-form">
          <span class="faint note">
            修改 {{ thresholdForm.label }}（{{ thresholdForm.check }}）
          </span>
          <el-input v-model="thresholdForm.threshold" size="small" placeholder="新阈值" style="width: 120px" />
          <el-input v-model="thresholdForm.reason" size="small" placeholder="修改理由（必填）" style="flex: 1" />
          <el-button size="small" type="primary" :loading="thresholdSaving" @click="saveThreshold">
            保存
          </el-button>
          <el-button
            size="small"
            text
            @click="thresholdForm = { check: '', label: '', threshold: '', reason: '' }"
          >
            取消
          </el-button>
        </div>
      </el-dialog>

      <el-card>
        <template #header>
          <div class="card-head">
            <span class="card-title">资产档案</span>
            <span class="faint note">GovernanceCatalog 档案 ∪ information_schema 存在性 ∪ Iceberg 快照指标，三者不互相覆盖</span>
          </div>
        </template>
        <el-table :data="assets" size="small" stripe style="width: 100%">
          <el-table-column prop="table" label="表" min-width="180">
            <template #default="{ row }">
              <div class="mono">{{ row.table }}</div>
              <div v-if="row.description" class="faint note asset-desc">{{ row.description }}</div>
            </template>
          </el-table-column>
          <el-table-column prop="owner" label="负责人" min-width="110">
            <template #default="{ row }">{{ row.owner || '未登记' }}</template>
          </el-table-column>
          <el-table-column prop="domain" label="业务域" min-width="100">
            <template #default="{ row }">{{ row.domain || '—' }}</template>
          </el-table-column>
          <el-table-column label="分层" width="80">
            <template #default="{ row }"><el-tag size="small" effect="plain">{{ row.layer || '—' }}</el-tag></template>
          </el-table-column>
          <el-table-column label="敏感级别" width="110">
            <template #default="{ row }">{{ row.sensitivityLabel }}</template>
          </el-table-column>
          <el-table-column label="新鲜度" width="100">
            <template #default="{ row }">
              <el-tag size="small" :type="freshnessTag(row)" effect="light">
                {{ ({ OK: '新鲜', WARN: '偏旧', BREACH: '超期', UNKNOWN: '无快照' })[row.freshness?.status] || '无快照' }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="保留天数" width="92" align="right">
            <template #default="{ row }">{{ row.retentionDays ? `${row.retentionDays}d` : '—' }}</template>
          </el-table-column>
          <el-table-column label="SLA" width="80" align="right">
            <template #default="{ row }">{{ row.freshnessSlaHours ? `${row.freshnessSlaHours}h` : '—' }}</template>
          </el-table-column>
          <el-table-column label="文件数" width="86" align="right">
            <template #default="{ row }">{{ fmtNumber(row.metrics?.fileCount) }}</template>
          </el-table-column>
          <el-table-column label="快照数" width="86" align="right">
            <template #default="{ row }">{{ fmtNumber(row.metrics?.snapshotCount) }}</template>
          </el-table-column>
          <el-table-column label="平均文件大小" width="120" align="right">
            <template #default="{ row }">{{ fmtBytes(row.metrics?.avgFileSizeBytes) }}</template>
          </el-table-column>
          <el-table-column label="总大小" width="100" align="right">
            <template #default="{ row }">{{ fmtBytes(row.metrics?.totalSizeBytes) }}</template>
          </el-table-column>
          <el-table-column label="最近提交" width="165">
            <template #default="{ row }">
              <span class="faint mono">{{ row.freshness?.lastUpdatedMs ? fmtTime(row.freshness.lastUpdatedMs) : '—' }}</span>
            </template>
          </el-table-column>
        </el-table>
      </el-card>

      <el-card>
        <template #header>
          <div class="card-head">
            <span class="card-title">血缘</span>
            <div class="extra">
              <span class="faint note">表/列声明来自转换 SQL 注释，运行记录来自 ops.lineage_runs</span>
              <el-select v-model="selectedTable" size="small" class="table-select">
                <el-option v-for="t in tableOptions" :key="t" :label="t" :value="t" />
              </el-select>
            </div>
          </div>
        </template>
        <div v-if="lineage" class="lineage">
          <div class="lineage-block">
            <span class="faint">上游</span>
            <el-tag v-for="t in lineage.upstream" :key="t" size="small" effect="plain">{{ t }}</el-tag>
            <span v-if="!lineage.upstream.length" class="faint">无</span>
          </div>
          <div class="lineage-block">
            <span class="faint">下游</span>
            <el-tag v-for="t in lineage.downstream" :key="t" size="small" effect="plain">{{ t }}</el-tag>
            <span v-if="!lineage.downstream.length" class="faint">无</span>
          </div>
          <el-table :data="lineage.columns" size="small" stripe style="width: 100%">
            <el-table-column prop="sourceTable" label="来源表" min-width="150" />
            <el-table-column prop="sourceColumn" label="来源列" min-width="120" />
            <el-table-column prop="targetColumn" label="目标列" min-width="120" />
          </el-table>
          <div class="sub-title">最近写入（点 run_id 看作业日志）</div>
          <el-table :data="lineage.runs?.items || []" size="small" stripe style="width: 100%">
            <el-table-column label="运行" min-width="180">
              <template #default="{ row }">
                <a class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
              </template>
            </el-table-column>
            <el-table-column prop="job" label="作业" width="120" />
            <el-table-column prop="snapshotId" label="快照 ID" width="120" />
            <el-table-column label="时间" width="200">
              <template #default="{ row }">{{ fmtTime(row.recordedMs) }}</template>
            </el-table-column>
          </el-table>
          <div v-if="lineage.runs?.total > 0" class="pager">
            <span class="faint pager-total">共 {{ lineage.runs.total }} 条写入记录</span>
            <el-pagination
              :current-page="runsPageNumber"
              :page-size="runsPageSize"
              :page-sizes="PAGE_SIZES"
              :total="lineage.runs.total"
              size="small"
              background
              layout="sizes, prev, pager, next"
              @current-change="onRunsPageChange"
              @size-change="onRunsSizeChange"
            />
          </div>
          <div v-if="!lineage.runs?.total" class="faint note empty-note">
            这张表还没有写入血缘记录，先跑一次 ingest / transform
          </div>
        </div>
      </el-card>

      <el-card>
        <template #header>
          <div class="card-head">
            <span class="card-title">保留审计</span>
            <span class="faint note">执行前后各一条事件，dry-run 同样留痕</span>
          </div>
        </template>
        <el-table :data="retentionRows" size="small" stripe style="width: 100%">
          <el-table-column prop="event" label="事件" width="140" />
          <el-table-column prop="table" label="表" min-width="150" />
          <el-table-column label="模式" width="100">
            <template #default="{ row }">
              <el-tag size="small" :type="row.dryRun ? 'info' : 'warning'" effect="light">
                {{ row.dryRun ? 'dry-run' : 'execute' }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column prop="partitions" label="分区" width="80" />
          <el-table-column prop="rowCount" label="行数" width="90" />
          <el-table-column label="运行" min-width="180">
            <template #default="{ row }">
              <a class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
            </template>
          </el-table-column>
          <el-table-column label="时间" width="200">
            <template #default="{ row }">{{ fmtTime(row.auditedMs) }}</template>
          </el-table-column>
        </el-table>
        <div v-if="retentionTotal > 0" class="pager">
          <span class="faint pager-total">共 {{ retentionTotal }} 条审计事件</span>
          <el-pagination
            :current-page="retentionPageNumber"
            :page-size="retentionPageSize"
            :page-sizes="PAGE_SIZES"
            :total="retentionTotal"
            size="small"
            background
            layout="sizes, prev, pager, next"
            @current-change="onRetentionPageChange"
            @size-change="onRetentionSizeChange"
          />
        </div>
        <el-empty v-if="!retentionRows.length" description="还没有保留作业审计事件" :image-size="40" />
      </el-card>
    </template>
  </div>
</template>

<style scoped>
.threshold-form {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px solid var(--border-soft, #1b2330);
}
.threshold-overridden {
  color: #f0b74c;
  font-weight: 600;
}
</style>

<style scoped>
.governance {
  display: grid;
  gap: 14px;
}

.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.head-left,
.extra {
  display: flex;
  align-items: center;
  gap: 8px;
}

.card-title {
  font-size: 13px;
  font-weight: 600;
}

.note {
  font-size: 11.5px;
}

.table-select {
  width: 180px;
}

.lineage {
  display: grid;
  gap: 10px;
}

.lineage-block {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}

.sub-title {
  font-size: 12px;
  font-weight: 600;
  margin-top: 4px;
}

.pager {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  padding-top: 8px;
}

.pager-total {
  font-size: 11.5px;
}

.empty-note {
  padding: 8px 0;
}

.state-box {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 22px 8px;
}

.loading-icon {
  font-size: 18px;
  color: var(--accent);
}

.trend {
  display: grid;
  gap: 6px;
  padding: 4px 8px 8px;
}

.trend-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.trend-error {
  display: flex;
  align-items: center;
  gap: 8px;
}

.trend-points {
  display: flex;
  flex-wrap: wrap;
  gap: 6px 12px;
}

.trend-point {
  color: var(--accent);
  text-decoration: none;
  font-size: 12px;
}

.trend-point:hover {
  text-decoration: underline;
}

.spark {
  width: 260px;
  height: 52px;
  overflow: visible;
}

.spark-line {
  fill: none;
  stroke: var(--accent);
  stroke-width: 1.5;
}

.spark-threshold {
  stroke: var(--danger, #e5484d);
  stroke-width: 1;
  stroke-dasharray: 3 3;
}

.spark-dot.ok {
  fill: var(--accent);
}

.spark-dot.bad {
  fill: var(--danger, #e5484d);
}

.evidence {
  display: inline-block;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  vertical-align: bottom;
}

.run-link {
  color: var(--accent);
  text-decoration: none;
}

.run-link:hover {
  text-decoration: underline;
}

.asset-desc {
  margin-top: 2px;
  font-size: 11px;
  line-height: 1.4;
  white-space: normal;
}
</style>
