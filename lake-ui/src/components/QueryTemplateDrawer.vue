<script setup>
import { computed, reactive, ref, watch } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { api } from '@/api'
import { toIsoDate, todayDate } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'

const props = defineProps({
  modelValue: { type: Boolean, default: false }
})
const emit = defineEmits(['update:modelValue', 'use-sql'])

const templates = ref([])
const loading = ref(false)
const error = ref(null)
const selectedId = ref('')
const params = reactive({})
/** 预览结果与生成它时的模板/参数快照绑定，表单变了就自动失效 */
const previewResult = ref(null)
const previewError = ref(null)
const previewing = ref(false)
let previewSeq = 0

const open = computed({
  get: () => props.modelValue,
  set: (value) => emit('update:modelValue', value)
})

const selected = computed(
  () => templates.value.find((template) => template.id === selectedId.value) || null
)

const paramsKey = computed(() =>
  JSON.stringify({
    templateId: selectedId.value,
    values: (selected.value?.params || []).map((param) => [param.name, params[param.name] ?? ''])
  })
)

/** 只有「当前表单快照」对应的预览才可提交；请求进行中或参数已变一律为空 */
const previewSql = computed(() => {
  if (previewing.value || !previewResult.value) return ''
  return previewResult.value.key === paramsKey.value ? previewResult.value.sql : ''
})

function daysAgo(days) {
  return toIsoDate(Date.now() - days * 86_400_000)
}

function defaultParamValue(param) {
  if (param.type === 'DATE') {
    if (param.name === 'from') return daysAgo(6)
    if (param.name === 'to') return todayDate()
    return param.example || todayDate()
  }
  if (param.type === 'NUMBER') return param.example || '10'
  return param.example || ''
}

function resetParams() {
  for (const key of Object.keys(params)) delete params[key]
  for (const param of selected.value?.params || []) {
    params[param.name] = defaultParamValue(param)
  }
}

async function loadTemplates() {
  loading.value = true
  error.value = null
  previewResult.value = null
  previewError.value = null
  try {
    templates.value = await api.queryTemplates()
    if (!selectedId.value && templates.value.length) selectedId.value = templates.value[0].id
    if (selectedId.value && !templates.value.some((t) => t.id === selectedId.value)) {
      selectedId.value = templates.value[0]?.id || ''
    }
    resetParams()
    await preview()
  } catch (e) {
    error.value = e
    templates.value = []
  } finally {
    loading.value = false
  }
}

async function preview() {
  if (!selected.value) return
  const seq = ++previewSeq
  const snapshotKey = paramsKey.value
  const snapshotParams = { ...params }
  previewing.value = true
  previewError.value = null
  previewResult.value = null
  try {
    const result = await api.renderQueryTemplate({
      templateId: selected.value.id,
      params: snapshotParams
    })
    if (seq !== previewSeq) return
    previewResult.value = { key: snapshotKey, sql: result.sql || '' }
  } catch (e) {
    if (seq !== previewSeq) return
    previewResult.value = null
    previewError.value = e
  } finally {
    if (seq === previewSeq) previewing.value = false
  }
}

function pickTemplate(id) {
  if (selectedId.value === id) return
  selectedId.value = id
  previewSeq++
  previewResult.value = null
  previewError.value = null
  previewing.value = false
  resetParams()
  preview()
}

function useSql(run) {
  if (!previewSql.value || previewing.value) return
  emit('use-sql', { sql: previewSql.value, run })
  open.value = false
}

function copyPreview() {
  if (!previewSql.value) return
  if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
    navigator.clipboard.writeText(previewSql.value).then(
      () => ElMessage.success('已复制 SQL 预览'),
      () => ElMessage.warning('复制失败，请手动选择文本复制')
    )
  }
}

watch(
  () => props.modelValue,
  (value) => {
    if (value) loadTemplates()
  },
  { immediate: true }
)
</script>

<template>
  <el-drawer
    v-model="open"
    title="参数化查询模板"
    size="720px"
    class="template-drawer"
  >
    <div class="panel">
      <div class="panel-note accent">
        登记 <code>sql/adhoc/</code> 脚本为模板，只做白名单变量安全替换；生成 SQL 仍走
        <code>/api/query</code> 同一条只读守卫、配额与审计链路，禁止拼接任意 SQL 片段。
      </div>

      <ErrorNotice v-if="error" :error="error" title="读不到模板目录" @retry="loadTemplates" />

      <div v-else class="split">
        <div class="tpl-list">
          <div class="list-title">模板目录</div>
          <div
            v-for="template in templates"
            :key="template.id"
            class="tpl-item"
            :class="{ active: template.id === selectedId }"
            @click="pickTemplate(template.id)"
          >
            <div class="tpl-name">{{ template.name }}</div>
            <div class="tpl-file">{{ template.sourceFile }}</div>
            <div class="tpl-desc">{{ template.description }}</div>
          </div>
        </div>

        <div v-if="selected" class="tpl-form">
          <div class="form-head">
            <span class="tpl-name">{{ selected.name }}</span>
            <span class="faint mono">{{ selected.sourceFile }}</span>
          </div>

          <div class="params">
            <div v-for="param in selected.params" :key="param.name" class="param-row">
              <label class="param-label">
                {{ param.label }}
                <span class="faint">
                  （{{ param.name }} ·
                  {{ param.type === 'DATE' ? 'yyyy-MM-dd' : param.type === 'NUMBER' ? '整数' : '字符串' }}）
                </span>
              </label>
              <el-input
                v-model="params[param.name]"
                size="small"
                :placeholder="param.example || param.name"
                @change="preview"
              />
              <div class="faint param-desc">{{ param.description }}</div>
            </div>
          </div>

          <div class="preview-head">
            <span class="preview-title">替换后的只读 SQL（预览）</span>
            <div class="preview-actions">
              <el-button size="small" text :loading="previewing" :disabled="previewing" @click="preview">
                生成预览
              </el-button>
              <el-button size="small" text :disabled="!previewSql || previewing" @click="copyPreview">
                复制
              </el-button>
            </div>
          </div>

          <ErrorNotice v-if="previewError" :error="previewError" title="模板参数不合法" @retry="preview" />
          <pre v-else class="preview-sql">{{
            previewSql || (previewing ? '正在生成…' : '参数已变更或尚未生成预览')
          }}</pre>

          <div class="actions">
            <el-button size="small" :disabled="!previewSql || previewing" @click="useSql(false)">
              填入查询台
            </el-button>
            <el-button
              size="small"
              type="primary"
              :disabled="!previewSql || previewing"
              @click="useSql(true)"
            >
              填入并执行
            </el-button>
          </div>
        </div>
        <div v-else-if="loading" class="empty-hint">正在加载模板…</div>
      </div>
    </div>
  </el-drawer>
</template>

<style scoped>
.panel {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.panel-note {
  font-size: 12px;
  line-height: 1.65;
  color: var(--muted);
  padding: 8px 10px;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: var(--panel-2);
}

.panel-note code {
  font-family: var(--mono);
  color: var(--accent);
}

.split {
  display: grid;
  grid-template-columns: 240px minmax(0, 1fr);
  gap: 14px;
  align-items: start;
}

.tpl-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.list-title {
  font-size: 12px;
  font-weight: 600;
  color: var(--muted);
  padding-bottom: 2px;
}

.tpl-item {
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 8px 10px;
  background: var(--panel-2);
  cursor: pointer;
}

.tpl-item.active {
  border-color: var(--accent);
  background: rgba(90, 162, 240, 0.08);
}

.tpl-name {
  font-size: 12.5px;
  font-weight: 600;
}

.tpl-file {
  font-family: var(--mono);
  font-size: 10.5px;
  color: var(--faint);
  margin-top: 2px;
}

.tpl-desc {
  font-size: 11px;
  color: var(--faint);
  margin-top: 4px;
  line-height: 1.5;
}

.tpl-form {
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-width: 0;
}

.form-head {
  display: flex;
  align-items: baseline;
  gap: 8px;
  flex-wrap: wrap;
}

.faint {
  font-size: 11.5px;
  color: var(--faint);
}

.mono {
  font-family: var(--mono);
}

.params {
  display: grid;
  gap: 10px;
}

.param-row {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.param-label {
  font-size: 12px;
  color: var(--muted);
}

.param-desc {
  font-size: 11px;
}

.preview-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-top: 4px;
}

.preview-title {
  font-size: 12.5px;
  font-weight: 600;
}

.preview-actions {
  display: flex;
  gap: 4px;
}

.preview-sql {
  margin: 0;
  padding: 10px;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: #0c1118;
  color: #cfe0f5;
  font: 11.5px/1.65 var(--mono);
  white-space: pre-wrap;
  word-break: break-word;
  max-height: 220px;
  overflow: auto;
}

.actions {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
}

.empty-hint {
  font-size: 12px;
  color: var(--faint);
}

@media (max-width: 720px) {
  .split {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
