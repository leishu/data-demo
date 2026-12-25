<script setup>
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { api } from '@/api'
import { fmtTime } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'

const router = useRouter()
const data = ref(null)
const loading = ref(false)
const error = ref(null)
const severityFilter = ref('ALL')

const DEGRADED_LABELS = {
  assets: '资产清单',
  quality: '质量检查',
  retention: '保留审计',
  audit: '审计库（降级到内存缓冲）'
}

const FRESHNESS_LABELS = {
  OK: '新鲜',
  WARN: '偏旧',
  BREACH: '超期',
  UNKNOWN: '无快照'
}

async function load() {
  loading.value = true
  try {
    data.value = await api.governanceOverview()
    error.value = null
  } catch (e) {
    error.value = e
  } finally {
    loading.value = false
  }
}

const degradedNames = computed(() =>
  Object.entries(data.value?.degraded || {})
    .filter(([, on]) => Boolean(on))
    .map(([key]) => DEGRADED_LABELS[key] || key))

const alerts = computed(() => {
  const list = data.value?.alerts || []
  return severityFilter.value === 'ALL'
    ? list : list.filter((item) => item.severity === severityFilter.value)
})

const errorCount = computed(() => (data.value?.alerts || []).filter((a) => a.severity === 'ERROR').length)
const warnCount = computed(() => (data.value?.alerts || []).filter((a) => a.severity === 'WARN').length)

/** 进度条 = 距最近快照小时数 / (2×SLA)；超过 SLA 为偏旧，超过 2×SLA 为超期 */
const freshnessBars = computed(() => (data.value?.assets?.items || [])
  .filter((item) => item.registered && item.freshnessSlaHours > 0)
  .map((item) => ({
    table: item.table,
    status: item.freshnessStatus,
    ratio: item.hoursSinceUpdate == null
      ? 0 : Math.min(1, item.hoursSinceUpdate / (2 * item.freshnessSlaHours)),
    label: item.hoursSinceUpdate == null
      ? '无快照' : `${item.hoursSinceUpdate.toFixed(1)}h / ${item.freshnessSlaHours}h`
  })))

const auditAbnormal = computed(() => {
  const audit = data.value?.audit
  if (!audit) return '—'
  if (audit.degraded) return '降级'
  return audit.recentErrors + audit.recentDenied > 0
    ? `${audit.recentErrors + audit.recentDenied} 条`
    : '0'
})

function freshnessTag(status) {
  return ({ OK: 'success', WARN: 'warning', BREACH: 'danger', UNKNOWN: 'info' })[status] || 'info'
}

function barTone(status) {
  return ({ OK: 'ok', WARN: 'warn', BREACH: 'err', UNKNOWN: 'faint' })[status] || 'faint'
}

function go(route) {
  router.push(route)
}

onMounted(load)
</script>

<template>
  <div class="overview">
    <el-card v-loading="loading">
      <template #header>
        <div class="card-head">
          <div class="head-left">
            <span class="card-title">治理健康度总览</span>
            <span class="faint note">SLA 按 Iceberg 最近快照判；质量 / 保留 / 审计取最近状态；只读聚合，不写审计事件</span>
          </div>
          <el-button size="small" text :loading="loading" @click="load">刷新</el-button>
        </div>
      </template>

      <ErrorNotice v-if="error" :error="error" title="读不到治理总览" @retry="load" />
      <template v-else-if="data">
        <el-alert
          v-if="degradedNames.length"
          class="degraded-alert"
          type="warning"
          :closable="false"
          show-icon
          :title="`部分子项读失败已兜底为空：${degradedNames.join('、')}；其余卡片不受影响`"
        />

        <div class="kpi-row">
          <div class="kpi">
            <div class="k-label">纳管资产</div>
            <div class="k-value">{{ data.assets.total }}</div>
            <div class="k-sub">
              已登记 {{ data.assets.registered }} · 未登记 {{ data.assets.unregistered }}
            </div>
          </div>
          <div class="kpi" :class="data.assets.breach ? 'err' : data.assets.warn ? 'warn' : ''">
            <div class="k-label">新鲜度超期 / 偏旧</div>
            <div class="k-value">{{ data.assets.breach }} / {{ data.assets.warn }}</div>
            <div class="k-sub">BREACH / WARN · 正常 {{ data.assets.ok }} · 无快照 {{ data.assets.unknown }}</div>
          </div>
          <div class="kpi" :class="data.quality.failed ? 'err' : ''">
            <div class="k-label">质量检查失败</div>
            <div class="k-value">{{ data.quality.failed }}</div>
            <div class="k-sub">
              共 {{ data.quality.totalChecks }} 项 · 通过 {{ data.quality.passed }} · 未检查 {{ data.quality.unobserved }}
            </div>
          </div>
          <div class="kpi warn">
            <div class="k-label">保留清理执行</div>
            <div class="k-value">{{ data.retention.executedEvents }}</div>
            <div class="k-sub">
              命中 {{ data.retention.affectedRows.toLocaleString() }} 行 · dry-run {{ data.retention.dryRunEvents }}
            </div>
          </div>
          <div class="kpi" :class="auditAbnormal === '0' ? 'ok' : 'err'">
            <div class="k-label">审计异常</div>
            <div class="k-value">{{ auditAbnormal }}</div>
            <div class="k-sub">
              error {{ data.audit.recentErrors }} · denied {{ data.audit.recentDenied }} · {{ data.audit.source }}
            </div>
          </div>
        </div>

        <div v-if="freshnessBars.length" class="bars">
          <div v-for="bar in freshnessBars" :key="bar.table" class="bar-row">
            <span class="mono bar-name">{{ bar.table }}</span>
            <div class="bar-track">
              <div class="bar-fill" :class="barTone(bar.status)" :style="{ width: `${Math.round(bar.ratio * 100)}%` }" />
            </div>
            <span class="mono bar-value" :class="barTone(bar.status)">{{ bar.label }}</span>
          </div>
          <div class="faint note">进度条 = 距最近快照小时数 / (2×SLA)；超过 SLA 偏旧，超过 2×SLA 超期</div>
        </div>
      </template>
    </el-card>

    <div v-if="data" class="split">
      <el-card>
        <template #header>
          <div class="card-head">
            <div class="head-left">
              <span class="card-title">异常聚合清单</span>
              <el-tag size="small" type="danger" effect="light">{{ errorCount }} 严重</el-tag>
              <el-tag size="small" type="warning" effect="light">{{ warnCount }} 提醒</el-tag>
            </div>
            <el-radio-group v-model="severityFilter" size="small">
              <el-radio-button value="ALL">全部</el-radio-button>
              <el-radio-button value="ERROR">严重</el-radio-button>
              <el-radio-button value="WARN">提醒</el-radio-button>
            </el-radio-group>
          </div>
        </template>
        <el-empty v-if="!alerts.length" :image-size="56" description="按当前口径暂无异常" />
        <el-table v-else :data="alerts" size="small" max-height="420" @row-click="go($event.route)">
          <el-table-column label="来源" width="110">
            <template #default="{ row }">
              <el-tag size="small" :type="row.severity === 'ERROR' ? 'danger' : 'warning'" effect="light">
                {{ row.source }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="摘要" min-width="220">
            <template #default="{ row }">
              <div class="alert-title">{{ row.title }}</div>
              <div class="faint note">{{ row.detail }}</div>
            </template>
          </el-table-column>
        </el-table>
      </el-card>

      <el-card>
        <template #header>
          <div class="card-head">
            <div class="head-left">
              <span class="card-title">资产新鲜度速览</span>
              <span class="faint note">完整字段见「数据治理」资产档案</span>
            </div>
            <el-button size="small" text @click="go('/governance')">查看资产目录 →</el-button>
          </div>
        </template>
        <el-table :data="data.assets.items" size="small" max-height="420" @row-click="go('/governance')">
          <el-table-column prop="table" label="表" min-width="160" />
          <el-table-column prop="owner" label="负责人" min-width="100">
            <template #default="{ row }">{{ row.owner || '未登记' }}</template>
          </el-table-column>
          <el-table-column label="敏感级别" width="100">
            <template #default="{ row }">{{ row.sensitivityLabel }}</template>
          </el-table-column>
          <el-table-column label="SLA" width="72" align="right">
            <template #default="{ row }">{{ row.freshnessSlaHours ? `${row.freshnessSlaHours}h` : '—' }}</template>
          </el-table-column>
          <el-table-column label="已更新" width="90" align="right">
            <template #default="{ row }">
              {{ row.hoursSinceUpdate == null ? '—' : `${row.hoursSinceUpdate.toFixed(1)}h` }}
            </template>
          </el-table-column>
          <el-table-column label="状态" width="90">
            <template #default="{ row }">
              <el-tag size="small" :type="freshnessTag(row.freshnessStatus)" effect="light">
                {{ FRESHNESS_LABELS[row.freshnessStatus] || '无快照' }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="文件/快照" width="100" align="right">
            <template #default="{ row }">
              <span class="mono">{{ row.fileCount ?? '—' }} / {{ row.snapshotCount ?? '—' }}</span>
            </template>
          </el-table-column>
          <el-table-column label="最近提交" width="160">
            <template #default="{ row }">
              <span class="faint mono">{{ row.lastUpdatedMs ? fmtTime(row.lastUpdatedMs) : '—' }}</span>
            </template>
          </el-table-column>
        </el-table>
      </el-card>
    </div>
  </div>
</template>

<style scoped>
.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.head-left {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.card-title {
  font-size: 13px;
  font-weight: 600;
}

.note {
  font-size: 11.5px;
}

.degraded-alert {
  margin-bottom: 12px;
  font-size: 11.5px;
}

.kpi-row {
  display: grid;
  grid-template-columns: repeat(5, minmax(0, 1fr));
  gap: 10px;
}

.kpi {
  padding: 12px 14px;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: var(--panel-2);
}

.kpi.ok {
  border-color: rgba(61, 220, 151, 0.35);
}

.kpi.warn {
  border-color: rgba(240, 183, 76, 0.35);
}

.kpi.err {
  border-color: rgba(255, 111, 111, 0.4);
}

.k-label {
  font-size: 11.5px;
  color: var(--muted);
}

.k-value {
  margin: 6px 0 4px;
  font-size: 22px;
  font-weight: 600;
  font-family: var(--mono);
  line-height: 1.2;
}

.kpi.ok .k-value {
  color: var(--ok);
}

.kpi.warn .k-value {
  color: var(--warn);
}

.kpi.err .k-value {
  color: var(--err);
}

.k-sub {
  font-size: 11px;
  color: var(--faint);
  line-height: 1.45;
}

.bars {
  margin-top: 14px;
  padding-top: 12px;
  border-top: 1px solid var(--border-soft);
}

.bar-row {
  display: grid;
  grid-template-columns: 190px minmax(0, 1fr) 110px;
  gap: 10px;
  align-items: center;
  margin-bottom: 8px;
  font-size: 12px;
}

.bar-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.bar-track {
  height: 8px;
  border-radius: 4px;
  background: var(--panel-3);
  overflow: hidden;
}

.bar-fill {
  height: 100%;
  border-radius: 4px;
}

.bar-fill.ok {
  background: var(--ok);
}

.bar-fill.warn {
  background: var(--warn);
}

.bar-fill.err {
  background: var(--err);
}

.bar-value {
  font-size: 11.5px;
  text-align: right;
  white-space: nowrap;
}

.bar-value.ok {
  color: var(--ok);
}

.bar-value.warn {
  color: var(--warn);
}

.bar-value.err {
  color: var(--err);
}

.bar-value.faint {
  color: var(--faint);
}

.split {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.15fr);
  gap: 14px;
  margin-top: 14px;
  align-items: start;
}

.alert-title {
  font-size: 12px;
  font-weight: 500;
}

:deep(.el-table__row) {
  cursor: pointer;
}
</style>
