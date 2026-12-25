<script setup>
import { computed, ref } from 'vue'
import { api } from '@/api'
import { auth } from '@/auth'
import ErrorNotice from '@/components/ErrorNotice.vue'

const FORMATS = ['json', 'html', 'xlsx']
const PARTS = [
  { key: 'events', label: '审计事件明细',
    fields: '事件时间 / 身份 / 角色 / 结果 / SQL 指纹 / 事件 ID',
    source: 'AuditEventStore 按 90 天分段读取（不含 SQL 原文）' },
  { key: 'verify', label: '哈希链校验结果',
    fields: '窗口 / ok / chainsChecked / rowsChecked / 首个断点',
    source: 'AuditChainService 整窗校验（≤ 366 天，不受 5000 行上限影响）' },
  { key: 'textAccess', label: '原文访问记录',
    fields: 'event_id / actor / reason / client_ip / redacted / key_id',
    source: 'audit.text_access 事件（仅元信息，不含 SQL 原文）' }
]

function utcDay(offsetDays = 0) {
  return new Date(Date.now() + offsetDays * 86_400_000).toISOString().slice(0, 10)
}

const from = ref(utcDay(-6))
const to = ref(utcDay(0))
const parts = ref(['events', 'verify', 'textAccess'])
const format = ref('json')
const generating = ref(false)
const error = ref(null)
const result = ref(null)

const isAuditor = computed(() => (auth.roles || []).includes('AUDITOR'))
const days = computed(() => {
  const start = Date.parse(`${from.value}T00:00:00Z`)
  const end = Date.parse(`${to.value}T00:00:00Z`)
  return Number.isFinite(start) && Number.isFinite(end)
    ? Math.round((end - start) / 86_400_000) + 1 : 0
})
const windowValid = computed(() => days.value > 0 && days.value <= 366)
const selectedSections = computed(() => PARTS.filter((p) => parts.value.includes(p.key)))
const canGenerate = computed(() => windowValid.value && parts.value.length > 0 && !generating.value)

function triggerDownload(blob, filename) {
  if (typeof URL.createObjectURL !== 'function') return
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = filename
  document.body.appendChild(link)
  link.click()
  link.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

async function generate() {
  if (!canGenerate.value) return
  generating.value = true
  error.value = null
  try {
    const file = await api.auditReportExport({
      from: from.value,
      to: to.value,
      parts: parts.value,
      format: format.value
    })
    result.value = {
      filename: file.filename,
      truncated: !!file.truncated,
      size: file.blob?.size || 0,
      format: format.value,
      from: from.value,
      to: to.value,
      sections: selectedSections.value.map((p) => p.label)
    }
    triggerDownload(file.blob, file.filename)
  } catch (e) {
    error.value = e
    result.value = null
  } finally {
    generating.value = false
  }
}
</script>

<template>
  <div class="report-layout">
    <el-card>
      <template #header>
        <div class="card-head">
          <span class="card-title">导出参数</span>
          <el-tag size="small" effect="plain" type="warning">需 AUDITOR · 不含 SQL 原文</el-tag>
        </div>
      </template>

      <el-alert
        v-if="!isAuditor"
        class="role-hint"
        type="warning"
        :closable="false"
        show-icon
        title="当前角色没有 AUDITOR，导出接口将返回 403 AUTH_INSUFFICIENT_ROLE"
      >
        请用 <code class="mono">auditor/auditor</code> 重新登录。
      </el-alert>

      <div class="form-row">
        <label>时间窗（UTC 日标签）</label>
        <div class="dates">
          <el-date-picker
            v-model="from"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            placeholder="起始日"
          />
          <span class="faint">~</span>
          <el-date-picker
            v-model="to"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            placeholder="结束日"
          />
        </div>
        <div class="faint note">
          共 {{ Math.max(0, days) }} 天 · 审计明细按 90 天分段，链校验上限 366 天
        </div>
      </div>

      <div class="form-row">
        <label>报告内容</label>
        <el-checkbox-group v-model="parts" class="parts">
          <el-checkbox v-for="part in PARTS" :key="part.key" :value="part.key" size="small">
            {{ part.label }}
          </el-checkbox>
        </el-checkbox-group>
        <div class="faint note">不含 SQL 原文；原文访问记录只包含调阅理由与元信息</div>
      </div>

      <div class="form-row">
        <label>导出格式</label>
        <el-radio-group v-model="format" size="small">
          <el-radio-button v-for="item in FORMATS" :key="item" :value="item">
            {{ item }}
          </el-radio-button>
        </el-radio-group>
      </div>

      <ErrorNotice v-if="error" :error="error" title="合规报告导出失败" @retry="generate" />

      <el-button
        type="primary"
        size="small"
        :loading="generating"
        :disabled="!canGenerate"
        @click="generate"
      >
        生成并下载报告
      </el-button>
    </el-card>

    <div class="right-col">
      <el-card>
        <template #header>
          <div class="card-head">
            <span class="card-title">内容清单与预估</span>
            <el-tag size="small" :type="days > 366 ? 'danger' : days > 90 ? 'warning' : 'success'">
              {{ days > 366 ? '窗口超 366 天' : days > 90 ? '明细需分段' : '窗口合法' }}
            </el-tag>
          </div>
        </template>
        <el-table :data="selectedSections" size="small" style="width: 100%">
          <el-table-column prop="label" label="章节" width="140" />
          <el-table-column prop="fields" label="字段" min-width="180" />
          <el-table-column prop="source" label="数据来源" min-width="220" />
        </el-table>
        <p class="faint note foot-note">
          审计事件明细与原文访问记录单章节各上限 5000 行，任一超出即截断并在 X-Truncated 标记；哈希链校验结果不受该上限影响；每次生成记 audit.report.export。
        </p>
      </el-card>

      <el-card>
        <template #header>
          <span class="card-title">生成结果</span>
        </template>
        <el-empty v-if="!result" :image-size="56" description="配置参数后点「生成并下载报告」" />
        <div v-else class="result">
          <el-alert
            type="success"
            :closable="false"
            show-icon
            :title="`已生成合规报告${result.truncated ? '（明细章节已截断）' : ''}`"
          />
          <el-descriptions :column="1" size="small" class="result-desc">
            <el-descriptions-item label="文件名"><span class="mono">{{ result.filename }}</span></el-descriptions-item>
            <el-descriptions-item label="窗口（UTC）">{{ result.from }} ~ {{ result.to }}</el-descriptions-item>
            <el-descriptions-item label="格式"><span class="mono">{{ result.format }}</span></el-descriptions-item>
            <el-descriptions-item label="章节">{{ result.sections.join(' / ') }}</el-descriptions-item>
            <el-descriptions-item label="大小">{{ result.size.toLocaleString() }} 字节</el-descriptions-item>
          </el-descriptions>
        </div>
      </el-card>
    </div>
  </div>
</template>

<style scoped>
.report-layout {
  display: grid;
  grid-template-columns: minmax(0, 380px) minmax(0, 1fr);
  gap: 14px;
  align-items: start;
}

.right-col {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.card-title {
  font-size: 13px;
  font-weight: 600;
}

.note {
  font-size: 11.5px;
}

.role-hint {
  margin-bottom: 12px;
  font-size: 11.5px;
}

.form-row {
  margin-bottom: 16px;
}

.form-row > label {
  display: block;
  margin-bottom: 6px;
  font-size: 12px;
  font-weight: 500;
}

.dates {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 6px;
}

.dates :deep(.el-date-editor) {
  width: 140px;
}

.parts {
  display: flex;
  flex-direction: column;
  gap: 2px;
  margin-bottom: 6px;
}

.foot-note {
  margin: 8px 0 0;
}

.result-desc {
  margin-top: 10px;
}

:deep(.el-descriptions__label) {
  width: 80px;
}
</style>
