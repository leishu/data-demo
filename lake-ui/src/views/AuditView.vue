<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { api } from '@/api'
import { copyText, fmtTime } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'

const LIMITS = [50, 100, 200, 500]
const OUTCOMES = ['success', 'error', 'denied', 'cancelled']

const events = ref([])
const limit = ref(100)
const listLoading = ref(false)
const listLoadingMore = ref(false)
const listError = ref(null)
/** 分页信封：nextCursor 为空表示没有下一页；source=buffer + degraded=true 表示降级到内存缓冲 */
const nextCursor = ref(null)
const source = ref('db')
const degraded = ref(false)
const filters = reactive({ actor: '', event: '', outcome: '', from: '', to: '' })

const selected = ref(null)
const text = ref(null)
const textError = ref(null)
const textLoading = ref(false)
const reason = ref('compliance-review')
const holdBusy = ref(false)
const copied = ref(false)

// 哈希链校验（GET /api/audit/verify，需 AUDITOR）：缺省校验近 7 天，也可指定 UTC 日窗口
const verifyFrom = ref('')
const verifyTo = ref('')
const verifyLoading = ref(false)
const verifyResult = ref(null)
const verifyError = ref(null)
const verifyLabel = computed(() => (verifyFrom.value || verifyTo.value ? '校验指定窗口' : '校验近 7 天'))

async function runVerify() {
  verifyLoading.value = true
  verifyError.value = null
  try {
    verifyResult.value = await api.auditVerify({
      from: verifyFrom.value || undefined,
      to: verifyTo.value || undefined
    })
  } catch (e) {
    verifyResult.value = null
    verifyError.value = e
  } finally {
    verifyLoading.value = false
  }
}

const eventId = computed(() => selected.value?.fields?.event_id || '')
const eventFields = computed(() => {
  const fields = selected.value?.fields || {}
  return Object.entries(fields).filter(([key]) => key !== 'event_id')
})

/** 查询条件（空值不发，避免把「未填」当成过滤条件传下去） */
function queryParams(cursor) {
  return {
    limit: limit.value,
    cursor,
    actor: filters.actor.trim(),
    event: filters.event.trim(),
    outcome: filters.outcome,
    from: filters.from,
    to: filters.to
  }
}

/** 信封兼容：老服务直接返回数组时按一页处理，不白屏 */
function normalize(data) {
  if (Array.isArray(data)) {
    return { items: data, nextCursor: null, source: 'buffer', degraded: false }
  }
  return {
    items: data?.items || [],
    nextCursor: data?.nextCursor || null,
    source: data?.source || 'db',
    degraded: !!data?.degraded
  }
}

async function loadEvents() {
  listLoading.value = true
  try {
    const page = normalize(await api.audit(queryParams()))
    events.value = page.items
    nextCursor.value = page.nextCursor
    source.value = page.source
    degraded.value = page.degraded
    listError.value = null
  } catch (e) {
    listError.value = e
  } finally {
    listLoading.value = false
  }
}

/** 翻下一页：用服务端签发的 nextCursor（keyset 分页，不用 offset） */
async function loadMore() {
  if (!nextCursor.value || listLoadingMore.value) return
  listLoadingMore.value = true
  try {
    const page = normalize(await api.audit(queryParams(nextCursor.value)))
    events.value = [...events.value, ...page.items]
    nextCursor.value = page.nextCursor
    source.value = page.source
    degraded.value = page.degraded
    listError.value = null
  } catch (e) {
    listError.value = e
  } finally {
    listLoadingMore.value = false
  }
}

function resetFilters() {
  filters.actor = ''
  filters.event = ''
  filters.outcome = ''
  filters.from = ''
  filters.to = ''
  loadEvents()
}

function select(event) {
  selected.value = event
  resetText()
}

/** 切换事件 / 重新调阅前清掉上一次的原文，避免串到别的事件上 */
function resetText() {
  text.value = null
  textError.value = null
  reason.value = 'compliance-review'
  copied.value = false
}

function rowClass({ row }) {
  return row.fields?.event_id === eventId.value ? 'selected-row' : ''
}

function fieldText(event) {
  return Object.entries(event.fields || {})
    .filter(([key]) => key !== 'event_id')
    .map(([key, value]) => `${key}=${value}`)
    .join('  ')
}

function eventTone(event) {
  if (/denied|failed|error/i.test(event)) return 'danger'
  if (/query|semantic/i.test(event)) return 'primary'
  if (/batch/i.test(event)) return 'success'
  return 'info'
}

async function loadText() {
  if (!eventId.value) return
  textLoading.value = true
  textError.value = null
  try {
    text.value = await api.auditText(eventId.value, reason.value.trim() || 'compliance-review')
  } catch (e) {
    text.value = null
    textError.value = e
  } finally {
    textLoading.value = false
  }
}

async function setHold(value) {
  holdBusy.value = true
  try {
    await api.auditHold(eventId.value, value)
    text.value = { ...text.value, legal_hold: value }
    ElMessage.success(value ? '已置位法律保全' : '已解除法律保全')
  } catch (e) {
    textError.value = e
    ElMessage.error(e.message || '保全操作失败')
  } finally {
    holdBusy.value = false
  }
}

async function copy(value, label) {
  try {
    await copyText(value)
    copied.value = true
    ElMessage.success(`已复制${label}`)
    setTimeout(() => (copied.value = false), 1600)
  } catch {
    ElMessage.error('复制失败，浏览器可能禁止了剪贴板')
  }
}

onMounted(loadEvents)
</script>

<template>
  <el-card>
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">审计事件</span>
          <el-tag size="small" effect="light" :type="degraded ? 'warning' : 'info'">
            {{ degraded ? '降级：内存缓冲' : `共享审计库 · ${source}` }}
          </el-tag>
        </div>
        <div class="head-right">
          <el-select v-model="limit" size="small" class="limit" @change="loadEvents">
            <el-option v-for="n in LIMITS" :key="n" :label="`${n} 条`" :value="n" />
          </el-select>
          <el-button size="small" text :loading="listLoading" @click="loadEvents">刷新</el-button>
        </div>
      </div>
    </template>

    <div class="filters">
      <el-input v-model="filters.actor" size="small" clearable placeholder="actor" class="filter" />
      <el-input
        v-model="filters.event"
        size="small"
        clearable
        placeholder="event，如 table.sample"
        class="filter wide"
      />
      <el-select v-model="filters.outcome" size="small" clearable placeholder="outcome" class="filter">
        <el-option v-for="value in OUTCOMES" :key="value" :label="value" :value="value" />
      </el-select>
      <el-date-picker
        v-model="filters.from"
        type="date"
        size="small"
        value-format="YYYY-MM-DD"
        placeholder="起始日（UTC）"
        class="filter date"
      />
      <el-date-picker
        v-model="filters.to"
        type="date"
        size="small"
        value-format="YYYY-MM-DD"
        placeholder="结束日（UTC）"
        class="filter date"
      />
      <el-button size="small" type="primary" :loading="listLoading" @click="loadEvents">查询</el-button>
      <el-button size="small" text @click="resetFilters">重置</el-button>
    </div>

    <ErrorNotice
      v-if="listError"
      :error="listError"
      title="读不到审计事件"
      @retry="loadEvents"
    />
    <template v-else>
      <el-alert
        class="role-hint"
        type="info"
        :closable="false"
        show-icon
        title="列表需要 QUERY 或 AUDITOR 角色（viewer / operator / auditor 都可以）；查询原文与保全另需 AUDITOR 角色"
      />
      <el-alert
        v-if="degraded"
        class="role-hint"
        type="warning"
        :closable="false"
        show-icon
        title="审计库暂不可用，下面只是本实例内存缓冲里的最近事件（最旧的可能不完整）；恢复后刷新即可回到共享库"
      />
      <el-empty v-if="!events.length" :image-size="56" description="暂无审计事件" />
      <el-table
        v-else
        :data="events"
        size="small"
        max-height="420"
        class="events"
        :row-class-name="rowClass"
        :row-style="{ cursor: 'pointer' }"
        @row-click="select"
      >
        <el-table-column label="时间" width="200">
          <template #default="{ row }"><span class="faint mono">{{ fmtTime(row.at) }}</span></template>
        </el-table-column>
        <el-table-column label="动作" width="116">
          <template #default="{ row }">
            <el-tag size="small" effect="light" :type="eventTone(row.event)">{{ row.event }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="身份" width="92">
          <template #default="{ row }"><span class="mono">{{ row.actor }}</span></template>
        </el-table-column>
        <el-table-column label="字段" min-width="260">
          <template #default="{ row }"><span class="fields wrap">{{ fieldText(row) || '—' }}</span></template>
        </el-table-column>
      </el-table>
      <div v-if="events.length" class="more-row">
        <span class="faint note">已加载 {{ events.length }} 条</span>
        <el-button
          v-if="nextCursor"
          size="small"
          text
          :loading="listLoadingMore"
          @click="loadMore"
        >
          加载下一页
        </el-button>
        <span v-else class="faint note">没有更多了</span>
      </div>
    </template>
  </el-card>

  <el-card>
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">哈希链校验</span>
          <el-tag size="small" effect="plain" type="warning">需 AUDITOR · 上限 366 天</el-tag>
        </div>
        <div class="head-right">
          <el-date-picker
            v-model="verifyFrom"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            placeholder="起始日（UTC）"
            class="filter date"
          />
          <el-date-picker
            v-model="verifyTo"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            placeholder="结束日（UTC）"
            class="filter date"
          />
          <el-button
            size="small"
            type="primary"
            :loading="verifyLoading"
            @click="runVerify"
          >
            {{ verifyLabel }}
          </el-button>
        </div>
      </div>
    </template>

    <p class="faint note verify-note">
      按 <code class="mono">chain_id</code> 逐链、<code class="mono">seq</code> 逐条重算，校验序列连续、prev_hash 与 hash 一致；
      发现断点立即返回（<code class="mono">seq-gap / prev-hash-mismatch / hash-mismatch / fields-mismatch</code>），不自动修复。
      对应 CLI：<code class="mono">bin/audit-verify.sh</code>（0 连续 / 4 断链）。
    </p>

    <el-alert
      v-if="verifyError && verifyError.status === 403"
      class="vault-alert"
      type="warning"
      :closable="false"
      show-icon
      title="权限不足：哈希链校验需要 AUDITOR 角色"
    >
      用 <code class="mono">auditor/auditor</code> 重新登录；若浏览器缓存了上一个账号的凭据，需先清除该站点的登录信息。
    </el-alert>
    <el-alert
      v-else-if="verifyError && verifyError.code === 'AUDIT_RANGE_TOO_WIDE'"
      class="vault-alert"
      type="warning"
      :closable="false"
      show-icon
      title="时间范围不合法或超过 366 天上限"
    >
      请调整起始日 / 结束日，或分段校验。
    </el-alert>
    <ErrorNotice
      v-else-if="verifyError"
      :error="verifyError"
      title="哈希链校验失败"
      @retry="runVerify"
    />
    <template v-else-if="verifyResult">
      <el-alert
        v-if="verifyResult.ok"
        type="success"
        :closable="false"
        show-icon
        :title="`校验通过 · 哈希链连续（chainsChecked=${verifyResult.chainsChecked} · rowsChecked=${verifyResult.rowsChecked}）`"
      />
      <el-alert
        v-else
        type="error"
        :closable="false"
        show-icon
        :title="`校验失败 · 发现首个断点（${verifyResult.reason || 'unknown'}）`"
      >
        <div class="mono verify-break">
          chainId={{ verifyResult.chainId }} · seq={{ verifyResult.seq }}<br />
          expectedHash={{ verifyResult.expectedHash }}<br />
          actualHash={{ verifyResult.actualHash }}
        </div>
      </el-alert>
      <p class="faint note verify-note">
        能力边界：没有外部锚点 / WORM，仅能发现「库内被改」；拥有数据库超级用户可整条链重算，因此不能对外宣称防篡改。
      </p>
    </template>
    <p v-else class="faint note verify-note">尚未校验。点「校验近 7 天」或指定 UTC 日窗口开始。</p>
  </el-card>

  <el-card>
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">事件详情</span>
          <el-tag v-if="selected" size="small" effect="light" :type="eventTone(selected.event)">
            {{ selected.event }}
          </el-tag>
        </div>
        <el-button v-if="selected" size="small" text @click="selected = null; resetText()">关闭</el-button>
      </div>
    </template>

    <el-empty v-if="!selected" description="点一条事件，看字段与关联的查询原文" />

    <template v-else>
      <el-descriptions :column="1" size="small" class="detail">
        <el-descriptions-item label="时间">{{ fmtTime(selected.at) }}</el-descriptions-item>
        <el-descriptions-item label="身份"><span class="mono">{{ selected.actor }}</span></el-descriptions-item>
        <el-descriptions-item label="事件 ID">
          <span class="mono wrap">{{ eventId }}</span>
          <el-button size="small" text class="copy-btn" @click="copy(eventId, '事件 ID')">
            {{ copied ? '已复制' : '复制' }}
          </el-button>
        </el-descriptions-item>
        <el-descriptions-item v-for="[key, value] in eventFields" :key="key" :label="key">
          <span class="mono wrap">{{ value }}</span>
        </el-descriptions-item>
      </el-descriptions>

      <div class="vault">
        <div class="vault-head">
          <span class="card-title">查询原文保险箱</span>
          <el-tag size="small" effect="plain" type="warning">需 AUDITOR · 每次读取留痕</el-tag>
        </div>
        <p class="faint note">
          只有 <code class="mono">query.execute</code> / <code class="mono">semantic.query</code>
          事件在保险箱开启时才有原文；SQL 在写入前已脱敏，读取需填理由。
        </p>
        <p v-if="!eventId" class="warn-text note">这条事件没有 event_id，无法关联原文记录。</p>

        <template v-if="!text">
          <div class="reason">
            <el-input
              v-model="reason"
              size="small"
              placeholder="调阅理由，会记入审计"
              clearable
              @keyup.enter="loadText"
            />
            <el-button
              size="small"
              type="primary"
              :loading="textLoading"
              :disabled="!eventId"
              @click="loadText"
            >
              调阅原文
            </el-button>
          </div>

          <el-alert
            v-if="textError && textError.status === 403"
            class="vault-alert"
            type="warning"
            :closable="false"
            show-icon
            title="权限不足：调阅原文需要 AUDITOR 角色"
          >
            用 <code class="mono">auditor/auditor</code> 重新登录；若浏览器缓存了上一个账号的凭据，需先清除该站点的登录信息。
          </el-alert>
          <el-alert
            v-else-if="textError && textError.status === 404"
            class="vault-alert"
            type="info"
            :closable="false"
            show-icon
            title="这条事件没有原文记录"
          >
            保险箱可能未开启（<code class="mono">lake.audit.sql-capture-enabled</code>），或该事件不写 SQL 原文。
          </el-alert>
          <ErrorNotice
            v-else-if="textError"
            :error="textError"
            title="调阅原文失败"
            @retry="loadText"
          />
        </template>

        <template v-else>
          <div class="text-meta">
            <el-tag size="small" effect="light" :type="text.redacted ? 'warning' : 'success'">
              {{ text.redacted ? '已脱敏' : '未脱敏' }}
            </el-tag>
            <el-tag size="small" effect="plain" type="info">key {{ text.key_id }}</el-tag>
            <el-tag size="small" effect="plain" type="info">{{ text.client_ip || '—' }}</el-tag>
            <span class="faint note">留存至 {{ fmtTime(text.expires_at) }}</span>
          </div>

          <div class="hold-row">
            <span class="note">法律保全</span>
            <el-switch
              :model-value="!!text.legal_hold"
              :disabled="holdBusy"
              inline-prompt
              active-text="保全中"
              inactive-text="未保全"
              @change="setHold"
            />
            <el-button size="small" text :disabled="holdBusy" @click="resetText">重新调阅</el-button>
          </div>

          <div class="sql-head">
            <span class="faint note">SQL 原文（{{ text.sql?.length || 0 }} 字符）</span>
            <el-button size="small" text @click="copy(text.sql || '', 'SQL')">复制</el-button>
          </div>
          <pre class="sql">{{ text.sql || '—' }}</pre>

          <ErrorNotice
            v-if="textError"
            :error="textError"
            title="保全操作失败"
            @retry="setHold(!text.legal_hold)"
          />
        </template>
      </div>
    </template>
  </el-card>
</template>

<style scoped>
.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.head-left,
.head-right {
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

.wrap {
  word-break: break-all;
}

.role-hint {
  margin-bottom: 10px;
  font-size: 11.5px;
}

.events :deep(.el-table__cell) {
  padding: 6px 0;
}

.events :deep(.selected-row) {
  --el-table-tr-bg-color: var(--accent-weak);
}

.fields {
  font: 11px/1.5 var(--mono);
  color: var(--muted);
}

.limit {
  width: 88px;
}

.filters {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 10px;
}

.filter {
  width: 120px;
}

.filter.wide {
  width: 190px;
}

.filter.date {
  width: 150px;
}

.more-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-top: 8px;
}

.detail :deep(.el-descriptions__label) {
  width: 78px;
  white-space: nowrap;
}

.detail :deep(.el-descriptions__content) {
  font-size: 12px;
}

.copy-btn {
  margin-left: 6px;
}

.vault {
  margin-top: 16px;
  padding-top: 14px;
  border-top: 1px solid var(--border-soft);
}

.vault-head {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.vault p {
  margin: 8px 0 10px;
}

.reason {
  display: flex;
  gap: 8px;
}

.vault-alert {
  margin-top: 10px;
  font-size: 11.5px;
}

.text-meta {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin: 10px 0;
}

.hold-row {
  display: flex;
  align-items: center;
  gap: 10px;
  margin: 10px 0;
}

.sql-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin: 12px 0 6px;
}

.sql {
  margin: 0;
  padding: 10px 12px;
  max-height: 260px;
  overflow: auto;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: #0c1118;
  color: #c8d2e0;
  font: 11.5px/1.65 var(--mono);
  white-space: pre;
}

.verify-note {
  margin: 8px 0 0;
  line-height: 1.6;
}

.verify-break {
  margin-top: 6px;
  font-size: 11.5px;
  word-break: break-all;
  line-height: 1.6;
}
</style>
