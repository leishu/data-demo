<script setup>
/**
 * 导出审批中心（PRD Q7）：申请人查看自己的审批单并下载带水印 Excel，
 * 独立审批人（EXPORT_APPROVER）批准或拒绝待审单。服务只存请求指纹与脱敏摘要，
 * 下载所需的 SQL 由申请人在本浏览器会话内暂存（见 exportApprovals.js）。
 */
import { computed, onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { ElMessageBox } from 'element-plus/es/components/message-box/index.mjs'
import { api } from '@/api'
import { auth } from '@/auth'
import { recallApprovalRequest } from '@/exportApprovals'
import ErrorNotice from '@/components/ErrorNotice.vue'

const approvals = ref([])
const loading = ref(false)
const error = ref(null)
const busyId = ref('')
const filter = ref('ALL')

const isApprover = computed(() => (auth.roles || []).includes('EXPORT_APPROVER'))
const FILTERS = [
  { key: 'ALL', label: '全部' },
  { key: 'PENDING', label: '待审批' },
  { key: 'APPROVED', label: '已批准' },
  { key: 'REJECTED', label: '已拒绝' },
  { key: 'CONSUMED', label: '已下载' }
]
const visible = computed(() => filter.value === 'ALL'
  ? approvals.value
  : approvals.value.filter((item) => item.status === filter.value))

const STATUS = {
  PENDING: { label: '待审批', type: 'warning' },
  APPROVED: { label: '已批准 · 待下载', type: 'success' },
  CONSUMED: { label: '已下载', type: 'info' },
  REJECTED: { label: '已拒绝', type: 'danger' },
  EXPIRED: { label: '已过期', type: 'info' }
}

function statusTag(status) {
  return STATUS[status] || { label: status, type: 'info' }
}

function shortId(id) {
  return id && id.length > 8 ? id.slice(0, 8) : id
}

function fmtMs(ms) {
  if (!ms) return ''
  const date = new Date(ms)
  return Number.isNaN(date.getTime()) ? '' : date.toLocaleString()
}

async function load() {
  loading.value = true
  error.value = null
  try {
    approvals.value = await api.exportApprovals(100)
  } catch (e) {
    error.value = e
  } finally {
    loading.value = false
  }
}

async function decide(item, approve) {
  let note = ''
  if (!approve) {
    try {
      const answer = await ElMessageBox.prompt('请填写拒绝原因（将写入审计事件）', '拒绝导出申请', {
        confirmButtonText: '确认拒绝',
        cancelButtonText: '取消',
        inputPlaceholder: '例如：用途不明确'
      })
      note = answer.value || ''
    } catch {
      return
    }
  }
  busyId.value = item.approvalId
  try {
    await api.decideExportApproval(item.approvalId, { approve, note })
    ElMessage.success(approve ? '已批准，申请人可下载带水印 Excel' : '已拒绝')
    await load()
  } catch (e) {
    ElMessage.error(e.message || '审批失败')
  } finally {
    busyId.value = ''
  }
}

function triggerDownload(blob, filename) {
  if (typeof URL.createObjectURL !== 'function') return
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = filename || 'query.xlsx'
  document.body.appendChild(link)
  link.click()
  link.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

async function download(item) {
  const cached = recallApprovalRequest(item.approvalId)
  if (!cached || !cached.sql || item.exportType !== 'QUERY') {
    ElMessage.warning('服务端只存请求指纹、不存 SQL 原文；请回查询台重新提交申请后在本会话下载')
    return
  }
  busyId.value = item.approvalId
  try {
    const file = await api.queryExport(cached.sql, cached.maxRows, item.approvalId)
    triggerDownload(file.blob, file.filename)
    ElMessage.success(file.truncated ? '已下载带水印 Excel（结果已截断）' : '已下载带水印 Excel')
    await load()
  } catch (e) {
    ElMessage.error(e.message || '下载失败')
  } finally {
    busyId.value = ''
  }
}

onMounted(load)
</script>

<template>
  <div class="page">
    <el-alert
      class="q7-hint"
      type="info"
      :closable="false"
      show-icon
      title="PRD Q7：导出需二次审批，下载文件带导出人 / 审批人 / 审批单号水印，且一次性有效"
    >
      申请人提交后由 <code class="mono">EXPORT_APPROVER</code> 角色审批（demo 账号
      <code class="mono">approver/approver</code>），不能自审；审批单绑定请求指纹，
      服务端不保存 SQL 原文。
    </el-alert>

    <el-card shadow="never" class="card">
      <template #header>
        <div class="card-head">
          <span class="card-title">导出审批单</span>
          <div class="extra">
            <el-radio-group v-model="filter" size="small">
              <el-radio-button v-for="item in FILTERS" :key="item.key" :value="item.key">
                {{ item.label }}
              </el-radio-button>
            </el-radio-group>
            <el-button size="small" :loading="loading" @click="load">刷新</el-button>
          </div>
        </div>
      </template>

      <ErrorNotice :error="error" @retry="load" />

      <el-table :data="visible" v-loading="loading" size="small" empty-text="暂无导出审批单">
        <el-table-column label="单号" width="110">
          <template #default="{ row }">
            <code class="mono" :title="row.approvalId">{{ shortId(row.approvalId) }}</code>
          </template>
        </el-table-column>
        <el-table-column prop="requester" label="申请人" width="110" />
        <el-table-column label="类型" width="90">
          <template #default="{ row }">{{ row.exportType === 'QUERY' ? '即席查询' : '语义指标' }}</template>
        </el-table-column>
        <el-table-column label="请求摘要（脱敏）" min-width="220" show-overflow-tooltip>
          <template #default="{ row }">
            <code class="mono faint">{{ row.requestMeta }}</code>
          </template>
        </el-table-column>
        <el-table-column prop="reason" label="申请理由" min-width="140" show-overflow-tooltip />
        <el-table-column label="状态" width="140">
          <template #default="{ row }">
            <el-tag size="small" :type="statusTag(row.status).type">
              {{ statusTag(row.status).label }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="审批人" width="110">
          <template #default="{ row }">{{ row.approver || '—' }}</template>
        </el-table-column>
        <el-table-column label="申请时间" width="165">
          <template #default="{ row }">{{ fmtMs(row.createdMs) }}</template>
        </el-table-column>
        <el-table-column label="操作" width="160" fixed="right">
          <template #default="{ row }">
            <template v-if="isApprover && row.status === 'PENDING' && row.requester !== auth.user">
              <el-button
                size="small"
                type="success"
                link
                :loading="busyId === row.approvalId"
                @click="decide(row, true)"
              >
                批准
              </el-button>
              <el-button
                size="small"
                type="danger"
                link
                :loading="busyId === row.approvalId"
                @click="decide(row, false)"
              >
                拒绝
              </el-button>
            </template>
            <el-button
              v-else-if="row.status === 'APPROVED' && row.requester === auth.user"
              size="small"
              type="primary"
              link
              :loading="busyId === row.approvalId"
              @click="download(row)"
            >
              下载 Excel
            </el-button>
            <span v-else class="faint">—</span>
          </template>
        </el-table-column>
      </el-table>
    </el-card>
  </div>
</template>

<style scoped>
.q7-hint { margin-bottom: 12px; }
.card-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.card-title { font-weight: 600; }
.extra { display: flex; align-items: center; gap: 10px; }
.mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
</style>
