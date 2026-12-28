<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { ElMessageBox } from 'element-plus/es/components/message-box/index.mjs'
import { CaretRight, Loading } from '@element-plus/icons-vue'
import { api, streamQuery } from '@/api'
import { auth } from '@/auth'
import { recallApprovalRequest, rememberApprovalRequest } from '@/exportApprovals'
import { loadConfig, store, tableFqn } from '@/store'
import ResultTable from '@/components/ResultTable.vue'
import CopyButton from '@/components/CopyButton.vue'
import ErrorNotice from '@/components/ErrorNotice.vue'
import QueryHistoryDrawer from '@/components/QueryHistoryDrawer.vue'
import QueryTemplateDrawer from '@/components/QueryTemplateDrawer.vue'
import ReportChart from '@/views/reports/ReportChart.vue'
import { buildQueryChartOption, numericColumnIndexes } from '@/views/query/queryChart'

const STORAGE_KEY = 'lake.console.sql'

/**
 * catalog / database 以后端 /api/config 为准；配置还没拉到时退回默认目录，
 * 至少保证示例 SQL 语法完整（真连不上时后端也会给出明确错误）。
 */
function qualified(name) {
  return store.config ? tableFqn(name) : `iceberg.lake.${name}`
}

function defaultSql() {
  return `select dt,
       sum(order_cnt)     as orders,
       sum(gmv)           as gmv,
       sum(refund_amount) as refunded,
       sum(net_revenue)   as net_revenue
from ${qualified('gold_daily_revenue')}
group by dt
order by dt desc`
}

const EXAMPLES = computed(() => [
  {
    label: '每日营收',
    sql: `select dt, sum(order_cnt) as orders, sum(gmv) as gmv, sum(net_revenue) as net_revenue
from ${qualified('gold_daily_revenue')}
group by dt
order by dt desc`
  },
  {
    label: '商户 Top 10',
    sql: `select merchant_id, sum(gmv) as gmv, sum(order_cnt) as orders
from ${qualified('gold_daily_revenue')}
group by merchant_id
order by gmv desc
limit 10`
  },
  {
    label: '原始订单采样',
    sql: `select order_id, merchant_id, category, amount, status, event_time
from ${qualified('silver_orders')}
order by event_time desc
limit 50`
  }
])

const placeholder = computed(
  () => `select * from ${qualified('gold_daily_revenue')} limit 20`
)

const ROW_OPTIONS = [
  { label: '100 行', value: 100 },
  { label: '500 行', value: 500 },
  { label: '1000 行', value: 1000 }
]

const route = useRoute()

// 优先级：URL 里带的 sql（可分享） > 表浏览跳转带过来的 > 上次编辑的 > 默认示例
const sql = ref(
  (route.query.sql && String(route.query.sql)) ||
    store.draftSql ||
    localStorage.getItem(STORAGE_KEY) ||
    ''
)
const maxRows = ref(500)
const result = ref(null)
const error = ref(null)
const running = ref(false)
const statsOpen = ref(false)
const viewMode = ref('table')
const measureIndex = ref(null)
const exporting = ref(false)
const favorites = ref([])
const favoritesError = ref(null)
const historyOpen = ref(false)
const templatesOpen = ref(false)
/** 最近一次成功执行的快照：导出按它，避免改了编辑器/上限但没执行时导出错配 */
const lastExecuted = ref(null)
/** 当前 SSE 请求；换 SQL 重跑或离开页面时要 abort，别让 Trino 白算 */
let controller = null

const statsText = computed(() => (result.value && result.value.stats) || '')

/** 与后端 SqlGuard.stripComments + 去末尾分号保持一致，收藏匹配不被注释影响 */
function normalizeSql(text) {
  const raw = String(text || '')
  let out = ''
  let i = 0
  while (i < raw.length) {
    const ch = raw[i]
    if (ch === "'" || ch === '"' || ch === '`') {
      const quote = ch
      out += ch
      i++
      while (i < raw.length) {
        out += raw[i]
        if (raw[i] !== quote) {
          i++
          continue
        }
        if (raw[i + 1] === quote) {
          out += raw[i + 1]
          i += 2
          continue
        }
        i++
        break
      }
      continue
    }
    if (ch === '-' && raw[i + 1] === '-') {
      while (i < raw.length && raw[i] !== '\n') i++
      out += ' '
      continue
    }
    if (ch === '/' && raw[i + 1] === '*') {
      i += 2
      while (i + 1 < raw.length && !(raw[i] === '*' && raw[i + 1] === '/')) i++
      i = Math.min(raw.length, i + 2)
      out += ' '
      continue
    }
    out += ch
    i++
  }
  let normalized = out.trim()
  while (normalized.endsWith(';')) {
    normalized = normalized.slice(0, -1).trim()
  }
  return normalized
}

const currentFavorite = computed(() => {
  const text = normalizeSql(sql.value)
  if (!text) return null
  return favorites.value.find((favorite) => normalizeSql(favorite.sql) === text) || null
})

const numericIndexes = computed(() => (result.value ? numericColumnIndexes(result.value) : []))
const numericColumnOptions = computed(() =>
  numericIndexes.value.map((index) => ({
    label: result.value.columns[index]?.name || `列 ${index + 1}`,
    value: index
  }))
)
const selectedMeasure = computed({
  get: () => measureIndex.value ?? numericIndexes.value[0] ?? null,
  set: (value) => {
    measureIndex.value = value
  }
})
const canChart = computed(
  () => numericIndexes.value.length > 0 && (result.value?.rows?.length || 0) > 0
)
const chartOption = computed(() => {
  if (!result.value || viewMode.value === 'table') return null
  return buildQueryChartOption(result.value, {
    type: viewMode.value,
    measureIndex: selectedMeasure.value
  })
})

async function loadFavorites() {
  try {
    favorites.value = await api.queryFavorites()
    favoritesError.value = null
  } catch (e) {
    // 保留上次列表（如果有），在工具栏提示收藏状态未知并允许重试
    favoritesError.value = e
  }
}

async function toggleFavorite() {
  const text = sql.value.trim()
  if (!text) return
  try {
    if (currentFavorite.value) {
      await api.removeQueryFavorite(currentFavorite.value.id)
      ElMessage.success('已取消收藏')
    } else {
      await api.addQueryFavorite({ sql: text, name: '' })
      ElMessage.success('已收藏')
    }
    await loadFavorites()
  } catch (e) {
    ElMessage.error(e.message || '收藏失败')
  }
}

/** PRD Q7：导出先走二次审批；本会话内已有同 SQL 的有效批准单时可直接下载带水印文件 */
async function exportResult() {
  const executed = lastExecuted.value
  if (!executed || exporting.value) return
  exporting.value = true
  try {
    const approvals = await api.exportApprovals(100)
    const reusable = (approvals || []).find((item) => {
      if (item.status !== 'APPROVED' || item.exportType !== 'QUERY') return false
      if (item.requester !== auth.user || !(item.expiresMs > Date.now())) return false
      const cached = recallApprovalRequest(item.approvalId)
      return cached && cached.sql && cached.sql.trim() === executed.sql.trim()
    })
    if (reusable) {
      const cached = recallApprovalRequest(reusable.approvalId)
      await downloadApproved(cached.sql, cached.maxRows, reusable.approvalId)
      return
    }
    let answer
    try {
      answer = await ElMessageBox.prompt('请填写导出用途，审批人将看到指纹与脱敏摘要', '申请导出审批', {
        confirmButtonText: '提交审批',
        cancelButtonText: '取消',
        inputPlaceholder: '例如：月度经营复盘'
      })
    } catch {
      return
    }
    const reason = (answer.value || '').trim()
    if (!reason) {
      ElMessage.warning('请填写导出用途')
      return
    }
    const created = await api.createExportApproval({
      exportType: 'QUERY',
      sql: executed.sql,
      maxRows: executed.maxRows,
      reason
    })
    rememberApprovalRequest(created.approvalId, {
      sql: executed.sql,
      maxRows: executed.maxRows
    })
    ElMessage.success(`审批单 ${String(created.approvalId).slice(0, 8)} 已提交；批准后可在「导出审批」页下载带水印 Excel`)
  } catch (e) {
    ElMessage.error(e.message || '导出审批失败')
  } finally {
    exporting.value = false
  }
}

async function downloadApproved(sql, maxRows, approvalId) {
  const { blob, filename, truncated } = await api.queryExport(sql, maxRows, approvalId)
  const url = typeof URL.createObjectURL === 'function' ? URL.createObjectURL(blob) : ''
  const link = document.createElement('a')
  link.href = url
  link.download = filename || 'query.xlsx'
  document.body.appendChild(link)
  link.click()
  link.remove()
  if (url && typeof URL.revokeObjectURL === 'function') URL.revokeObjectURL(url)
  ElMessage.success(truncated ? '已导出带水印 Excel（结果已截断）' : '已导出带水印 Excel')
}

function onUseSql({ sql: text, run: shouldRun }) {
  sql.value = text
  if (!shouldRun) {
    ElMessage.success('已填入查询台')
    return
  }
  if (running.value) {
    ElMessage.warning('已填入查询台；当前查询仍在执行，请结束后再点执行')
    return
  }
  run()
}

onMounted(async () => {
  // 从表浏览带过来的 SQL 只用一次，之后以编辑器内容为准
  store.draftSql = ''
  // 示例和默认 SQL 都要用后端的 catalog / database，所以无论有没有历史 SQL 都先拉配置
  await loadConfig()
  if (!sql.value) sql.value = defaultSql()
  loadFavorites()
  if (route.query.run === '1') run()
})

async function run() {
  if (running.value) return
  const text = sql.value.trim()
  if (!text) {
    error.value = { message: 'SQL 是空的', status: 0, hint: '先写一条 select，或点下面的示例' }
    return
  }
  controller?.abort()
  const ac = new AbortController()
  controller = ac
  const requestedMaxRows = Number(maxRows.value)
  running.value = true
  error.value = null
  statsOpen.value = false
  result.value = null
  viewMode.value = 'table'
  measureIndex.value = null
  lastExecuted.value = null

  // 流式接收：meta 先画表头，rows 每批追加一次，done 补统计
  let live = null
  try {
    await streamQuery(text, requestedMaxRows, {
      signal: ac.signal,
      onEvent(ev) {
        if (ev.event === 'meta') {
          live = {
            columns: ev.data.columns || [],
            rows: [],
            rowCount: 0,
            truncated: false,
            elapsedMs: 0,
            stats: ''
          }
          result.value = { ...live }
        } else if (ev.event === 'rows' && live) {
          live.rows.push(...(ev.data.rows || []))
          live.rowCount = live.rows.length
          result.value = { ...live }
        } else if (ev.event === 'done' && live) {
          live.rowCount = ev.data.rowCount ?? live.rows.length
          live.truncated = !!ev.data.truncated
          live.elapsedMs = ev.data.elapsedMs ?? 0
          live.stats = ev.data.stats || ''
          result.value = { ...live }
        }
      }
    })

    lastExecuted.value = { sql: text, maxRows: requestedMaxRows }
    localStorage.setItem(STORAGE_KEY, sql.value)
    store.draftSql = sql.value
    loadFavorites()
    if (result.value?.truncated) {
      ElMessage.warning(`结果已按 ${result.value.rowCount} 行截断，加 where 或调大上限`)
    }
  } catch (e) {
    // 主动 abort（重跑/离开页面）不算错误
    if (ac.signal.aborted || e.name === 'AbortError') return
    result.value = null
    error.value = e
    // 查询引擎不可用是「依赖没起」，属于环境问题，不弹红条，页面上已经有说明
    const engineDown = e.code ? e.code === 'QUERY_ENGINE_UNAVAILABLE' : e.status === 503
    if (!engineDown) ElMessage.error(e.message || '查询失败')
  } finally {
    if (controller === ac) controller = null
    running.value = false
  }
}

onUnmounted(() => controller?.abort())

function applyExample(ex) {
  sql.value = ex.sql
  run()
}

function onKeydown(e) {
  if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
    e.preventDefault()
    run()
  }
}
</script>

<template>
  <el-card>
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">SQL 编辑器</span>
          <el-tag size="small" effect="light">只读</el-tag>
        </div>
        <span class="faint note">单条语句 · 服务端超时 60s</span>
      </div>
    </template>

    <div class="editor-wrap" @keydown.capture="onKeydown">
      <el-input
        v-model="sql"
        type="textarea"
        class="sql-input"
        :placeholder="placeholder"
        :autosize="{ minRows: 9, maxRows: 18 }"
        resize="vertical"
        spellcheck="false"
      />
    </div>

    <div class="toolbar">
      <el-button type="primary" size="small" :loading="running" @click="run">
        <el-icon v-if="!running"><CaretRight /></el-icon>
        {{ running ? '执行中' : '执行' }}
      </el-button>
      <span class="kbd-hint"><kbd>Ctrl</kbd><kbd>↵</kbd></span>
      <el-button size="small" text :disabled="!sql.trim()" @click="toggleFavorite">
        {{ currentFavorite ? '★ 已收藏' : '☆ 收藏' }}
      </el-button>
      <el-button
        v-if="favoritesError"
        size="small"
        text
        type="warning"
        @click="loadFavorites"
      >
        收藏状态未知，重试
      </el-button>
      <el-button size="small" text @click="historyOpen = true">历史 / 收藏</el-button>
      <el-button size="small" text @click="templatesOpen = true">参数模板</el-button>
      <span class="spacer"></span>
      <span class="faint note">返回上限</span>
      <el-select v-model="maxRows" size="small" class="row-select">
        <el-option v-for="o in ROW_OPTIONS" :key="o.value" :label="o.label" :value="o.value" />
      </el-select>
      <el-button size="small" text @click="sql = ''">清空</el-button>
    </div>
  </el-card>

  <el-card>
    <template #header>
      <div class="card-head">
        <span class="card-title">结果</span>
        <div class="result-extra">
          <template v-if="result && !error">
            <span class="faint meta">
              {{ result.rowCount }} 行<template v-if="!running"> · {{ result.elapsedMs }} ms</template>
            </span>
            <el-tag v-if="running" size="small" type="primary" effect="light">流式接收中</el-tag>
            <el-tag v-if="result.truncated" size="small" type="warning" effect="light">已截断</el-tag>
            <el-radio-group v-if="canChart && !running" v-model="viewMode" size="small">
              <el-radio-button value="table">表格</el-radio-button>
              <el-radio-button value="bar">柱状图</el-radio-button>
              <el-radio-button value="line">折线图</el-radio-button>
            </el-radio-group>
            <el-select
              v-if="canChart && viewMode !== 'table' && !running && numericColumnOptions.length > 1"
              v-model="selectedMeasure"
              size="small"
              class="measure-select"
            >
              <el-option
                v-for="option in numericColumnOptions"
                :key="option.value"
                :label="option.label"
                :value="option.value"
              />
            </el-select>
            <CopyButton v-if="!running" :result="result" />
            <el-button v-if="!running" size="small" :loading="exporting" @click="exportResult">
              导出 Excel
            </el-button>
          </template>
          <el-button v-if="statsText" size="small" text @click="statsOpen = !statsOpen">
            {{ statsOpen ? '收起 QueryStats' : 'QueryStats' }}
          </el-button>
        </div>
      </div>
    </template>

    <ErrorNotice
      v-if="error"
      :error="error"
      :title="error.status === 503 ? 'Trino 不可用' : 'SQL 执行失败'"
      @retry="run"
    />

    <div v-else-if="running && !result" class="state-box">
      <el-icon class="is-loading loading-icon"><Loading /></el-icon>
      <div class="state-text">
        <strong>正在执行</strong>
        <span class="faint">查询会走 Trino coordinator，大表慢查询请自行加分区条件</span>
      </div>
    </div>

    <template v-else-if="result">
      <ReportChart
        v-if="viewMode !== 'table' && chartOption"
        :option="chartOption"
        height="360px"
        aria-label="查询结果图表"
      />
      <ResultTable v-else :result="result" :max-height="420" :show-meta="false" />
      <pre v-if="statsOpen && statsText" class="raw">{{ statsText }}</pre>
    </template>

    <el-empty v-else description="还没有结果，写一条 SQL 或选个示例">
      <div class="chip-row">
        <el-button
          v-for="ex in EXAMPLES"
          :key="ex.label"
          size="small"
          round
          @click="applyExample(ex)"
        >
          {{ ex.label }}
        </el-button>
      </div>
    </el-empty>
  </el-card>

  <QueryHistoryDrawer v-model="historyOpen" @use-sql="onUseSql" />
  <QueryTemplateDrawer v-model="templatesOpen" @use-sql="onUseSql" />
</template>

<style scoped>
.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.head-left {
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

.meta {
  font-size: 11.5px;
}

.result-extra {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.editor-wrap {
  min-width: 0;
}

/* 编辑器：等宽字体 + 代码底，边框/聚焦环手写（el-textarea 默认用 box-shadow 当边框） */
.sql-input :deep(.el-textarea__inner) {
  font: 13px/1.7 var(--mono);
  tab-size: 2;
  color: #dbe4f0;
  background: #0c1118;
  border-radius: 8px;
  padding: 10px 12px;
  box-shadow: 0 0 0 1px var(--border) inset;
}

.sql-input :deep(.el-textarea__inner:focus) {
  box-shadow: 0 0 0 1px var(--accent) inset, 0 0 0 3px rgba(90, 162, 240, 0.14);
}

.sql-input :deep(.el-textarea__inner::placeholder) {
  color: var(--faint);
}

/* 把工具条压到卡片底边，省掉 el-card 没有 footer 插槽的麻烦 */
.toolbar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin: 12px -14px -14px;
  padding: 10px 14px;
  border-top: 1px solid var(--border-soft);
}

.row-select {
  width: 104px;
}

.measure-select {
  width: 120px;
}

.spacer {
  margin-left: auto;
}

.kbd-hint {
  display: inline-flex;
  gap: 3px;
}

.kbd-hint kbd {
  font-family: var(--mono);
  font-size: 10.5px;
  padding: 1px 5px;
  border: 1px solid var(--border);
  border-bottom-width: 2px;
  border-radius: 4px;
  color: var(--muted);
  background: var(--panel-2);
}

.loading-icon {
  font-size: 18px;
  color: var(--accent);
}

.state-box {
  display: flex;
  align-items: center;
  gap: 14px;
  padding: 28px 8px;
}

.state-text {
  display: flex;
  flex-direction: column;
  gap: 2px;
  font-size: 13px;
}

.state-text span {
  font-size: 12px;
}

.chip-row {
  display: flex;
  gap: 8px;
  flex-wrap: wrap;
  justify-content: center;
}

.raw {
  margin: 10px 0 0;
  padding: 12px;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: #0c1118;
  color: #cfe0f5;
  font: 11.5px/1.65 var(--mono);
  overflow: auto;
  max-height: 240px;
}
</style>
