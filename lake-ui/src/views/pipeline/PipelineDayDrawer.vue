<script setup>
import { computed } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { Loading } from '@element-plus/icons-vue'
import {
  copyText,
  fmtDay,
  fmtDuration,
  fmtFailureClass,
  fmtJobStatus,
  fmtMinute,
  statusTone,
  tagType
} from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'
import {
  cellSummaryLines,
  cellSummaryTitle,
  cellTime,
  cellTimeRangeLines,
  cellTimeTitle,
  extractCommand,
  fmtBytes,
  fmtNum,
  fmtLag,
  fmtSigned,
  fmtSignedMoney,
  overallStatus,
  residualReasons,
  runHref,
  statusLabel,
  statusText,
  statusType,
  utcDayStart,
  writeBasisLabel
} from './pipelineFormat.js'

const props = defineProps({
  open: { type: Boolean, default: false },
  title: { type: String, default: '单日明细' },
  loading: { type: Boolean, default: false },
  error: { type: Object, default: null },
  detail: { type: Object, default: null }
})
defineEmits(['close', 'retry'])

const isOpen = computed(() => props.open)
const drawerTitle = computed(() => props.title)
const isLoading = computed(() => props.loading)
const detailError = computed(() => props.error)
const detail = computed(() => props.detail)

/** 抽屉四层数据以单日详情为准：详情每次现查，不能和 120s 缓存的矩阵行混用 */
const detailCells = computed(() => detail.value?.cells || [])
const detailLanding = computed(
  () => detailCells.value.find((cell) => cell.layer === 'LANDING') || {}
)
const detailWarnings = computed(() => detail.value?.warnings || [])
/** 当日「为什么有残差」：只列状态为 PARTIAL 的层，文案与后端判定逐条对齐 */
const residuals = computed(() => residualReasons(detail.value))
const drawerOverdue = computed(
  () => Boolean(detail.value?.overdue) && !detailLanding.value.stale
)
const drawerRunFailed = computed(() =>
  (detail.value?.runs || []).some((run) => run.status && run.status !== 'SUCCEEDED')
)
function hasDetailWarning(layers) {
  const wanted = Array.isArray(layers) ? layers : [layers]
  return detailWarnings.value.some(
    (warning) =>
      wanted.includes(warning.layer) &&
      (warning.code === 'QUERY_FAILED' || warning.code === 'QUERY_CANCELLED')
  )
}
/**
 * 抽屉头部的状态标签：详情回来以后按**详情自己的** cells 归约。
 * 矩阵行来自 120s 缓存、单日详情每次现查（§6.4），两处混用会出现
 * 「头部写完成、下面四层表写着 UNKNOWN」这种同一个抽屉里两套结论的情况。
 */
const drawerStatus = computed(() => {
  if (detail.value?.cells?.length) {
    return { overall: overallStatus(detail.value), label: statusLabel(detail.value) }
  }
  return null
})

const LATENCY_BASIS_META = {
  FIRST_DONE: { tag: '真实延迟', type: 'success', hint: '上游就绪 → 首次写入完成' },
  EARLIEST_WRITE: { tag: '推断', type: 'warning', hint: '无首次完成记录，按最早留存写入估算' },
  LAST_WRITE: { tag: '含重算', type: 'warning', hint: '无首次完成记录，按最近写入估算，含后来重算时间' }
}

/**
 * 各层耗时：按数据链路拆成三段（到达 → ODS 入湖 → DWD 写入 → ADS 写入），
 * 三段首尾相接、相加即端到端延迟；主表「累计耗时」列仍用累计口径（首次到达 → ADS，缺失退回 DWD）。
 */
const latencyItems = computed(() => {
  const current = detail.value
  if (!current) return []
  const cells = current.cells || []
  const cellOf = (layer) => cells.find((cell) => cell.layer === layer) || null
  const landingCell = cellOf('LANDING')
  const odsCell = cellOf('ODS')
  const landedMs = landingCell?.firstTimeMs ?? landingCell?.arrivedMs ?? null
  const odsIngestMs = odsCell?.firstTimeMs ?? odsCell?.lastIngestMs ?? null
  const items = [
    { layer: 'ODS', label: '到达 → ODS 入湖', value: current.latency?.arriveToOdsMs ?? null },
    { layer: 'DWD', label: 'ODS 入湖 → DWD 写入', value: current.latency?.odsToDwdMs ?? null },
    { layer: 'ADS', label: 'DWD 写入 → ADS 写入', value: current.latency?.dwdToAdsMs ?? null }
  ]
  return items.map((item) => {
    const cell = cellOf(item.layer)
    let meta = item.layer === 'ODS'
      ? { tag: '真实延迟', type: 'success', hint: '首次到达 → 首批入湖完成' }
      : LATENCY_BASIS_META[cell?.lastWriteBasis] || {
        tag: '不可算',
        type: 'info',
        hint: '缺少到达或写入时间'
      }
    // 最早留存写入早于 ODS 入湖（前一天写下的早到零散行）：延迟实际取的是入湖之后的第一笔写入，
    // 不能沿用「按最早留存写入估算」的提示，否则标签和数字口径对不上
    if (
      cell?.lastWriteBasis === 'EARLIEST_WRITE' &&
      odsIngestMs !== null &&
      cell?.firstTimeMs !== null &&
      cell?.firstTimeMs !== undefined &&
      Number(cell.firstTimeMs) < Number(odsIngestMs)
    ) {
      meta = {
        tag: '推断',
        type: 'warning',
        hint: '无首次完成记录；最早留存写入早于 ODS 入湖，按入湖后的首次写入估算'
      }
    }
    if (item.value === null || item.value === undefined) {
      const doneMs = cell?.lastUpdatedMs ?? cell?.lastIngestMs ?? null
      const startMs = item.layer === 'DWD' ? odsIngestMs : landedMs
      const hint = startMs !== null && doneMs !== null && doneMs < startMs
        ? '写入早于上游完成（更早一轮处理），不显示负延迟'
        : '缺少上游或该层写入时间，暂时算不出'
      return { ...item, tag: '不可算', tagType: 'info', hint }
    }
    return { ...item, tag: meta.tag, tagType: meta.type, hint: meta.hint }
  })
})

/**
 * 时间列的第二行：把时刻换算到「相对到达」的位置。
 *
 * 这是这一列唯一能横向读的东西：`D+6` 说明上游迟到六天才投、`早于到达 2d23h`
 * 说明这层的这一天来自更早一轮处理（不是本次投递的结果），`到达后 3d19h`
 * 说明它被后来的重算写过。只写时刻的话，四个数放一起看只会让人以为链路倒挂了。
 */
function cellTimeNote(cell) {
  const day = detail.value
  if (!cell || !day) return ''
  // 相对到达一律以「首次到达」为基准：同一天重投过时 arrivedMs 已变成最近一次到达，
  // 拿它做基准会把「12-14 到、12-15 才处理」算成「到达后 29m」，抹掉了一整天的等待。
  const arrivedMs = detailLanding.value.firstTimeMs ?? detailLanding.value.arrivedMs ?? null
  if (cell.layer === 'LANDING') {
    if (arrivedMs == null) return ''
    const lagDays = Math.round((utcDayStart(arrivedMs) - Date.parse(`${day.date}T00:00:00Z`)) / 86400000)
    if (lagDays > 0) return `D+${lagDays} 才到`
    if (lagDays === 0) return '业务日当天到达'
    return `早于业务日 ${Math.abs(lagDays)}d`
  }
  // 「相对到达」要跟时间列「首」展示的那个时刻一致（没有首时用口径对应的时刻），
  // 不能拿最近写入来算：DWD 12-14 显示首 10:38，却写「首次到达后 1d 0h」会自相矛盾
  const ms = cell.layer === 'ODS'
    ? cell.lastIngestMs
    : (cell.firstTimeMs ?? cell.lastUpdatedMs ?? cell.lastTimeMs)
  if (arrivedMs == null || ms == null) return ''
  const diff = Number(ms) - Number(arrivedMs)
  if (diff >= 0) return `首次到达后 ${fmtLag(diff)}`
  return `早于首次到达 ${fmtLag(diff)}（更早一轮处理）`
}

function reconciliationItems() {
  // 抽屉一律读单日详情（每次现查、D+9 对账窗口：D+7 看穿 + 2 天缓冲，排他上界）；`reconciliation` 只是早期响应名的兜底。
  // 服务端在这一天没有对账口径时给 null，所以「没有数字」与「残差为 0」在这里是两种不同的显示。
  const value = detail.value?.reconcile ?? detail.value?.reconciliation
  if (!value) return []
  const odsCell = detailCells.value.find((cell) => cell.layer === 'ODS') || {}
  const dwdCell = detailCells.value.find((cell) => cell.layer === 'DWD') || {}
  const adsCell = detailCells.value.find((cell) => cell.layer === 'ADS') || {}
  const dwdRows = Number(dwdCell.rows ?? 0)
  const adsRows = Number(adsCell.rows ?? 0)
  const dwdPartial = dwdCell.status === 'PARTIAL'
  const odsDefect = odsCell.status === 'MISSING' || odsCell.status === 'PARTIAL'
  const lateMissing = Number(value.lateMissing || 0)
  const staleMissing = Number(value.staleMissing || 0)
  // 迟到未处理只有在超过宽限期并导致 DWD 有残差时才「要动手」；宽限期内仍是灰标记
  const lateMissingCausesResidual =
    lateMissing > 0 && dwdPartial && !odsDefect && staleMissing === 0
  // 缺层时两个恒等式无从计算：gold 没有行是「还没跑到 ADS」，不是 -2001 的残差
  const comparable = dwdRows > 0 && adsRows > 0
  return [
    { key: 'expected', label: '应有订单 E', value: fmtNum(value.expected), hint: '最新事件落在本日的订单数' },
    {
      key: 'dupEvents',
      label: '重复事件',
      value: fmtNum(value.dupEvents),
      tone: 'muted',
      hint: '同日同订单多条事件；正常现象，不参与配色'
    },
    {
      key: 'movedOut',
      label: '跨日搬出',
      value: fmtNum(value.movedOut),
      tone: 'muted',
      hint: '本日有事件但最新事件在别日，或最新事件搬入本日而 silver 行仍停在相邻日；正常跨日搬行，不算残差'
    },
    { key: 'cancelled', label: '取消', value: fmtNum(value.cancelled), tone: 'muted', hint: 'silver 中 CANCELLED 行数' },
    {
      key: 'lateMissing',
      label: '迟到未处理（单）',
      value: fmtNum(value.lateMissing),
      tone: lateMissingCausesResidual ? 'err' : 'muted',
      hint: lateMissingCausesResidual
        ? `已导致 DWD 有残差：${fmtNum(lateMissing)} 个订单在 silver 最近写入之后才入湖，重跑本日 transform 即可补齐；按订单去重，不是入湖事件行数`
        : '按订单去重：同一订单当天多条事件只算 1 单，不是入湖事件行数。到得比上次处理晚；宽限期内（D+grace 当天及之前）只做灰标记'
    },
    {
      key: 'staleMissing',
      label: '该处理却没处理',
      value: fmtNum(value.staleMissing),
      tone: staleMissing > 0 ? 'err' : '',
      hint: '唯一要动手的数字：事件在上次处理之前就到了，但 silver 里根本没有这个订单（跨日搬行不计入，归「跨日搬出」）'
    },
    {
      key: 'staleRows',
      label: 'silver 落后',
      value: fmtNum(value.staleRows),
      tone: 'muted',
      hint: 'silver 有行，但该订单的最新事件已不在本日；下一次 transform 会消失'
    },
    {
      key: 'goldOrderCntDelta',
      label: '恒等式 1 残差',
      value: comparable ? fmtSigned(value.goldOrderCntDelta) : '—',
      tone: comparable && Number(value.goldOrderCntDelta) !== 0 ? 'err' : '',
      hint: comparable
        ? 'gold.order_cnt 之和 − silver 非取消行数'
        : 'DWD 或 ADS 当天没有行，恒等式无从验证（显示 — 不代表残差为 0）'
    },
    {
      key: 'goldGmvDelta',
      label: '恒等式 2 残差',
      value: comparable ? fmtSignedMoney(value.goldGmvDelta) : '—',
      tone: comparable && Math.abs(Number(value.goldGmvDelta || 0)) > 0.01 ? 'err' : '',
      hint: comparable
        ? 'gold.gmv − silver 非取消 amount；容差 0.01'
        : 'DWD 或 ADS 当天没有行，恒等式无从验证（显示 — 不代表残差为 0）'
    }
  ]
}

/**
 * 抽屉里的「到达批次」：一批 = 落地区里同一个文件 mtime 的那批文件。
 *
 * 库存表是一行一次扫描，直接铺出来只会让人数错批数（同一批被扫 5 次就有 5 行）。
 * 这里按 arrived_ms 聚批：到达时刻是真实的文件时间（`_SUCCESS` 或最新 parquet 的 mtime），
 * 「被扫到几次」只是观测次数，退成一列说明，不再占行。
 *
 * 上限仍然存在：两次扫描之间发生的重投会把旧 mtime 顶掉，这里只能给「至少几批」。
 */
const landingBatches = computed(() => {
  const scans = detail.value?.landingScans || []
  const batches = new Map()
  for (const scan of scans) {
    if (scan.arrivedMs === null || scan.arrivedMs === undefined) continue
    const checkedMs = Number(scan.checkedMs ?? 0)
    const seen = batches.get(scan.arrivedMs)
    if (!seen) {
      batches.set(scan.arrivedMs, {
        arrivedMs: scan.arrivedMs,
        files: scan.files,
        bytes: scan.bytes,
        ready: scan.ready,
        scans: 1,
        firstCheckedMs: checkedMs,
        lastCheckedMs: checkedMs
      })
      continue
    }
    seen.scans += 1
    seen.firstCheckedMs = Math.min(seen.firstCheckedMs, checkedMs)
    seen.lastCheckedMs = Math.max(seen.lastCheckedMs, checkedMs)
  }
  return [...batches.values()].sort((a, b) => Number(a.arrivedMs) - Number(b.arrivedMs))
})

const landingBatchSummary = computed(() => {
  const batches = landingBatches.value
  if (!batches.length) return ''
  const scanCount = (detail.value?.landingScans || []).length
  const first = batches[0].arrivedMs
  const last = batches[batches.length - 1].arrivedMs
  const span = batches.length === 1 ? fmtMinute(first) : `${fmtMinute(first)} → ${fmtMinute(last)}`
  return `共 ${fmtNum(batches.length)} 批到达 · ${span} · 由 ${fmtNum(scanCount)} 次扫描观测到`
})

/** 入湖记录的投递日相对业务日的关系：前一天投是早到，后续投递是迟到（迟到事件常是残差来源） */
function bronzeBatchKind(batch) {
  const date = detail.value?.date
  if (!batch?.sourceDt || !date) return ''
  if (batch.sourceDt < date) return '早到'
  if (batch.sourceDt > date) return '迟到'
  return ''
}

const bronzeBatchSummary = computed(() => {
  const batches = detail.value?.bronzeBatches || []
  if (!batches.length) return ''
  let main = 0
  let early = 0
  let late = 0
  let total = 0
  for (const batch of batches) {
    const rows = Number(batch.rows || 0)
    total += rows
    const kind = bronzeBatchKind(batch)
    if (kind === '早到') early += rows
    else if (kind === '迟到') late += rows
    else main += rows
  }
  const parts = [`主批 ${fmtNum(main)} 行`]
  if (early > 0) parts.push(`早到 ${fmtNum(early)} 行`)
  if (late > 0) parts.push(`迟到 ${fmtNum(late)} 行`)
  return `共 ${fmtNum(batches.length)} 批影响本业务日 · 合计 ${fmtNum(total)} 行（${parts.join(' · ')}）`
})

async function copyCommand(text) {
  const command = extractCommand(text)
  if (!command) {
    ElMessage.info('该日没有建议的命令')
    return
  }
  try {
    await copyText(command)
    ElMessage.success('已复制命令，可到终端执行')
  } catch {
    ElMessage.error('复制失败，浏览器可能禁止了剪贴板')
  }
}
</script>

<template>
<el-drawer
  :model-value="isOpen"
  :title="drawerTitle"
  size="680px"
  destroy-on-close
  @close="$emit('close')"
>
  <div v-if="isLoading" class="state-box">
    <el-icon class="is-loading loading-icon"><Loading /></el-icon>
    <span class="faint note">正在读取单日详情…</span>
  </div>

  <ErrorNotice v-else-if="detailError" :error="detailError" title="单日详情读取失败" @retry="$emit('retry')" />

  <template v-else-if="detail">
    <div class="drawer-top">
      <el-tag size="small" effect="plain">{{ detail.source }}</el-tag>
      <el-tag v-if="drawerStatus" size="small" :type="statusType(drawerStatus.overall)" effect="light">
        {{ drawerStatus.label }}
      </el-tag>
      <el-tag v-if="detail.future" size="small" type="info" effect="plain">未来日期</el-tag>
      <el-tag v-if="drawerOverdue" size="small" type="danger" effect="light">应到未到</el-tag>
      <el-tag v-if="drawerRunFailed" size="small" type="danger" effect="plain">有失败运行</el-tag>
    </div>

    <el-alert
      v-if="detailWarnings.length"
      type="warning"
      :closable="false"
      show-icon
      title="本次单日查询有降级（下面某些区域可能读不到数据，不等于确实没有记录）"
    >
      <div v-for="(warning, index) in detailWarnings" :key="index" class="warn-line">
        <span class="mono">{{ warning.layer }}</span> · {{ warning.code }} · {{ warning.message }}
      </div>
    </el-alert>
    <el-alert
      v-if="detail.scanReminder"
      type="warning"
      :closable="false"
      show-icon
      :title="detail.scanReminder.message"
    >
      <div class="warn-line">
        <span>{{ detail.scanReminder.evidence }}</span>
        <span v-if="detail.scanReminder.checkedAt">
          上次库存扫描 {{ fmtMinute(detail.scanReminder.checkedAt) }}
        </span>
        <span class="mono">bin/dev-batch.sh --job readiness-scan</span>
      </div>
    </el-alert>
    <el-alert
      v-if="drawerOverdue"
      type="error"
      :closable="false"
      show-icon
      title="到了到达期限仍不满足（目录不存在、文件数不达标或未就绪）"
    />
    <el-alert
      v-if="detailLanding.stale"
      type="warning"
      :closable="false"
      show-icon
      title="库存已过期：这是上一次扫描的结果，不能据此判断上游「没到」"
    />

    <el-alert
      v-if="residuals.length"
      class="residual-box"
      type="warning"
      :closable="false"
      show-icon
      title="为什么这一天被标为「有残差」"
    >
      <div v-for="(reason, index) in residuals" :key="index" class="warn-line">
        <span class="mono">{{ reason.layer }}</span> · {{ reason.text }}
      </div>
      <div class="faint note residual-next">
        消除方法：按上面的根因重跑对应作业（命令见页面底部「下一步」）；处理完后刷新或等下一次轮询，状态会自动更新。
      </div>
    </el-alert>

    <div class="section-title">四层状态</div>
    <el-table :data="detail.cells" size="small" style="width: 100%">
      <el-table-column label="层" width="92">
        <template #default="{ row }"><span class="mono">{{ row.layer }}</span></template>
      </el-table-column>
      <el-table-column label="状态" width="106">
        <template #default="{ row }">
          <el-tag size="small" :type="statusType(row.status)" effect="light">{{ statusText(row.status) }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="关键数字" min-width="250">
        <template #default="{ row }">
          <div class="summary-lines mono" :title="cellSummaryTitle(row)">
            <div v-for="(line, index) in cellSummaryLines(row)" :key="index" class="summary-line">
              {{ line }}
            </div>
          </div>
        </template>
      </el-table-column>
      <el-table-column label="时间（次数 · 首末 · 相对到达）" width="300">
        <template #default="{ row }">
          <div class="mono" :title="cellTimeTitle(row)">{{ cellTime(row) }}</div>
          <div
            v-for="(line, index) in cellTimeRangeLines(row)"
            :key="`range-${index}`"
            class="faint note mono"
          >
            {{ line }}
          </div>
          <div class="faint note">{{ cellTimeNote(row) }}</div>
        </template>
      </el-table-column>
    </el-table>

    <div class="faint note summary-note">
      关键数字口径：ODS 的「投递日入湖」按投递日 <code>source_dt = 当天</code> 统计（只含当天目录的批次），
      「业务日事件」按事件时间 <code>event_time</code> 落在当天统计（含其他投递日带来的早到/迟到批次），
      两者口径不同，所以数字可以不相等（例如 12-18 是 2,056 vs 2,058）。
      ADS 的 gold 行数是聚合结果行数，不等于订单数（订单数看单独的「单」）。
    </div>

    <div class="faint note time-legend">
      同一天的数据可能被投递多次、也被处理多次，所以这一列先给「几次」再给「首末」：
      LANDING 的 ×N 是看到过 N 批不同文件（同一批被扫多次只算一次），ODS 的 ×N 是 bronze 里 N 个 run；
      DWD 的 ×N 是 silver 里留存的不同 updated_at 个数（MERGE 只更新有变化的行，没被碰过的旧行保留
      当时写入的 updated_at；完全没改动任何行的 run 不留痕，所以这是写入次数的下限）；
      ADS（gold）是 INSERT OVERWRITE 全量覆盖，表里只剩最近一次写入时刻，但能对照首次完成记账与最近覆盖写：
      两者时刻不同就是 ×2 次、相同或没记账就是 1 次（中间次数已被覆盖抹掉，只能是下限）。
      「首」是这一层这天最早留下的写入时刻：有首次完成记账时 DWD 仍取 silver 留存旧行的
      min(updated_at)（可能早于首次完成，说明更早一轮就写过），ADS 没有旧行可取、用首次完成；
      DWD 无记账时也由 min(updated_at) 推断（弱于记账，鼠标悬停第一行有说明）；
      ADS 无记账时只能给最近写入。最后一行是相对「首次到达」的位置，基准是「首」展示的时刻——
      「早于首次到达」说明这层的这一天来自更早一轮处理，不是本次投递的结果；同一天重投过时
      基准仍是第一次到达，不会因为最近一次重投把等待时间抹掉。
    </div>

    <div class="section-title">跨层对账</div>
    <div v-if="reconciliationItems().length" class="recon-grid">
      <div v-for="item in reconciliationItems()" :key="item.key" class="recon-item" :title="item.hint">
        <span class="faint">{{ item.label }}</span>
        <b :class="item.tone ? `tone-${item.tone}` : ''">{{ item.value }}</b>
      </div>
    </div>
    <div v-else class="faint note">
      {{ hasDetailWarning('RECONCILE')
        ? '对账查询失败，这次没读到——不是「对账干净」'
        : '该日窗口内没有事件归属，没有对账数据——不是「对账干净」' }}
    </div>
    <div class="faint note recon-note">
      <b>残差是什么：</b>「有残差」= 这一天已经处理过、各层也有数据，但层与层没对齐，或有本日新到的数据还没处理完
      （不是所有差额都算残差）。<b>怎么出现：</b>① 本日投递批次已入湖但 transform 未跑（已入湖未处理）；
      ② 订单最新事件在上次处理前就到了、silver 却缺这一天（`staleMissing`）；③ gold 订单数 / GMV 与 silver
      非取消行对不平（恒等式 1/2 残差）；④ 上游断链或有残差时下游被封顶。灰=正常现象（重复事件、跨日搬出、
      silver 落后、宽限期内的迟到未处理），不参与配色；红=要动手。对账事件窗口为 `[D, D+9)`：D+7 看穿 + 2 天缓冲，
      右端是排他上界 D+9，与矩阵同口径。
    </div>

    <div class="section-title">各层耗时</div>
    <div class="latency-grid">
      <div v-for="item in latencyItems" :key="item.layer" class="latency-card">
        <div class="latency-head">
          <span class="faint">{{ item.label }}</span>
          <el-tag size="small" effect="plain" :type="item.tagType">{{ item.tag }}</el-tag>
        </div>
        <b class="mono latency-value">{{ item.value !== null && item.value !== undefined ? fmtDuration(item.value) : '—' }}</b>
        <span class="faint latency-hint">{{ item.hint }}</span>
      </div>
    </div>
    <div class="faint note latency-note">
      各层耗时按链路拆成三段：到达 → ODS 入湖 → DWD 写入 → ADS 写入，三段相加即端到端延迟（主表「累计耗时」列仍显示累计值：首次到达 → ADS，ADS 缺失时退回 DWD）。
      看的是数据落地后多久能被下游查到，不是作业运行耗时（作业耗时看下方「当日运行」）。
      只有标「真实延迟」才是按首次完成记录算的；「推断 / 含重算」是缺少首次完成记录时的估算，可能包含后续重算时间。
    </div>

    <div class="section-title">当日运行</div>
    <el-table v-if="detail.runs?.length" :data="detail.runs" size="small" style="width: 100%">
      <el-table-column label="运行" min-width="180">
        <template #default="{ row }">
          <a class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
        </template>
      </el-table-column>
      <el-table-column prop="job" label="作业" width="96" />
      <el-table-column label="状态" width="92">
        <template #default="{ row }">
          <el-tag size="small" :type="tagType(statusTone(row.status))" effect="light">{{ fmtJobStatus(row.status) }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="退出码" width="76" align="right">
        <template #default="{ row }">
          <span v-if="row.exitCode === null || row.exitCode === undefined" class="faint">—</span>
          <span v-else :class="row.exitCode === 0 ? 'mono ok-text' : 'mono err-text'">{{ row.exitCode }}</span>
        </template>
      </el-table-column>
      <el-table-column label="耗时" width="86" align="right">
        <template #default="{ row }"><span class="mono">{{ fmtDuration(row.durationMs) }}</span></template>
      </el-table-column>
      <el-table-column label="开始/结束" width="350">
        <template #default="{ row }">
          <span class="faint mono">{{ fmtMinute(row.startedMs) }} / {{ fmtMinute(row.finishedMs) }}</span>
        </template>
      </el-table-column>
      <el-table-column label="说明" min-width="120">
        <template #default="{ row }">
          <span class="faint">{{ row.failureClass ? fmtFailureClass(row.failureClass) : row.message || '—' }}</span>
        </template>
      </el-table-column>
    </el-table>
    <div v-else class="faint note">
      {{ hasDetailWarning('RUN') ? '运行记录查询失败，这次没读到' : '该日没有 logical_date 对应的运行记录' }}
    </div>

    <div class="section-title">质量检查</div>
    <el-table v-if="detail.dq?.length" :data="detail.dq" size="small" style="width: 100%">
      <el-table-column prop="check" label="检查项" min-width="150" />
      <el-table-column label="级别" width="86">
        <template #default="{ row }">
          <el-tag size="small" :type="row.severity === 'ERROR' ? 'danger' : 'warning'" effect="light">
            {{ row.severity }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="实测" width="88" align="right">
        <template #default="{ row }"><span class="mono">{{ fmtNum(row.observed) }}</span></template>
      </el-table-column>
      <el-table-column label="阈值" width="88" align="right">
        <template #default="{ row }"><span class="mono">{{ fmtNum(row.threshold) }}</span></template>
      </el-table-column>
      <el-table-column label="结论" width="76">
        <template #default="{ row }">
          <el-tag size="small" :type="row.passed ? 'success' : 'danger'" effect="light">
            {{ row.passed ? '通过' : '失败' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="证据" min-width="150">
        <template #default="{ row }">
          <span class="mono evidence" :title="row.detail || ''">{{ row.detail || '—' }}</span>
        </template>
      </el-table-column>
    </el-table>
    <div v-else class="faint note">
      {{ hasDetailWarning('DQ')
        ? '质量检查查询失败，这次没读到'
        : '该日没有按日的质量检查；全表口径（logical_date=NULL）不并入任何一天' }}
    </div>

    <div class="section-title">到达批次（LANDING · 一批一行，时刻是落地区文件的真实 mtime）</div>
    <div v-if="landingBatches.length" class="faint note">{{ landingBatchSummary }}</div>
    <el-table v-if="landingBatches.length" :data="landingBatches" size="small" style="width: 100%">
      <el-table-column label="到达时刻（文件 mtime）" width="180">
        <template #default="{ row }"><span class="mono">{{ fmtMinute(row.arrivedMs) }}</span></template>
      </el-table-column>
      <el-table-column label="文件 / 字节" min-width="150">
        <template #default="{ row }">
          <span class="mono">{{ fmtNum(row.files) }} 文件 · {{ fmtBytes(row.bytes) }}</span>
        </template>
      </el-table-column>
      <el-table-column label="就绪" width="76">
        <template #default="{ row }">
          <el-tag size="small" :type="row.ready ? 'success' : 'info'" effect="light">
            {{ row.ready ? '是' : '否' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="被扫到" min-width="330">
        <template #default="{ row }">
          <div class="mono">{{ fmtNum(row.scans) }} 次扫描</div>
          <div class="faint note mono">首 {{ fmtMinute(row.firstCheckedMs) }}</div>
          <div class="faint note mono">近 {{ fmtMinute(row.lastCheckedMs) }}</div>
        </template>
      </el-table-column>
    </el-table>
    <div v-else class="faint note">
      {{ hasDetailWarning('LANDING')
        ? '落地扫描记录查询失败，这次没读到'
        : '该日没有落地记录（扫描没覆盖到这一天，不等于上游没投）' }}
    </div>
    <div v-if="landingBatches.length" class="faint note">
      到达时刻直接取自落地区：有 `_SUCCESS` 用它，没有就用最新 parquet 的 mtime，所以它比扫描时刻早、也不会因为被反复扫到而变化。
      「被扫到 N 次」是库存扫描的观测次数，不是又到了几批；两次扫描之间的重投会被新 mtime 覆盖，
      因此这张表给的是「至少几批」。扫描启用之前的投递追不到，只能从下面的入湖记录看。
    </div>

    <div class="section-title">入湖记录（ODS · 按业务日归集：贡献本日的每次 ingest）</div>
    <div v-if="detail.bronzeBatches?.length" class="faint note">{{ bronzeBatchSummary }}</div>
    <el-table v-if="detail.bronzeBatches?.length" :data="detail.bronzeBatches" size="small" style="width: 100%">
      <el-table-column label="运行" min-width="160">
        <template #default="{ row }">
          <a class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
        </template>
      </el-table-column>
      <el-table-column label="投递日 source_dt" width="160">
        <template #default="{ row }">
          <span class="mono">{{ row.sourceDt ? fmtDay(row.sourceDt) : '—' }}</span>
          <el-tag
            v-if="bronzeBatchKind(row)"
            size="small"
            effect="plain"
            :type="bronzeBatchKind(row) === '迟到' ? 'warning' : 'info'"
          >
            {{ bronzeBatchKind(row) }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="本业务日行数" width="104" align="right">
        <template #default="{ row }"><span class="mono">{{ fmtNum(row.rows) }}</span></template>
      </el-table-column>
      <el-table-column label="入湖时刻" width="160">
        <template #default="{ row }"><span class="faint mono">{{ fmtMinute(row.firstIngest) }}</span></template>
      </el-table-column>
    </el-table>
    <div v-else class="faint note">
      {{ hasDetailWarning('ODS')
        ? '入湖批次查询失败，这次没读到'
        : '该日没有 bronze 行（或者还没跑过 ingest）' }}
    </div>
    <div v-if="detail.unattributedBronzeRows > 0" class="unattributed-block">
      <el-alert
        type="warning"
        :closable="false"
        show-icon
        :title="`未归属 ${fmtNum(detail.unattributedBronzeRows)} 行`"
        description="bronze 里 source_dt IS NULL 的迁移前历史行：无法从 source_file 解析出投递目录，不知道属于哪一天；不并进任何业务日，也不计入上面的入湖批次与当日入湖量。"
      />
    </div>
    <div v-if="detail.bronzeBatches?.length" class="faint note">
      本表按<b>业务日</b>归集：列出所有把行写进这一天的 ingest 批次（按 run + 投递日分组），
      行数加上单独列出的「未归属」行等于上方 ODS 的「业务日事件数」。投递日早于业务日的是早到事件，
      晚于业务日的是迟到事件（迟到批次入湖晚于 transform 时就会出现在「迟到未处理」里）。
      这里的行数是<b>事件行数</b>；跨层对账的「迟到未处理（单）」按<b>订单去重</b>且只看每个订单的最新事件，
      所以同一订单当天多条事件会合并（例如 226 行 → 220 单）。ODS 摘要里的「入湖行数 / 批次数」仍按
      <b>投递日 source_dt = 当天</b>统计，只含当天目录的那一批，两者口径不同。
      一次 ingest 是单条 INSERT，`ingest_time` 用 `CURRENT_TIMESTAMP()`，整条 SQL 写出的所有行都是同一个时刻，
      所以同一 run 的「首次入湖」与「最后入湖」必然相等，页面只显示一个。重投看上面的「运行」列：
      每多一个 run_id 就是又入湖一批。
    </div>

    <div class="section-title">写入记录（DWD / ADS）</div>
    <el-table v-if="detail.layerWrites?.length" :data="detail.layerWrites" size="small" style="width: 100%">
      <el-table-column label="层" width="70">
        <template #default="{ row }"><span class="mono">{{ row.layer }}</span></template>
      </el-table-column>
      <el-table-column label="口径" width="108">
        <template #default="{ row }">
          <el-tag
            size="small"
            effect="plain"
            :type="row.basis === 'FIRST_DONE' ? 'success' : row.basis === 'REWRITE' ? 'primary' : row.basis === 'EARLIEST_WRITE' ? 'warning' : 'info'"
          >
            {{ writeBasisLabel(row.basis) }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="时刻" width="170">
        <template #default="{ row }"><span class="mono">{{ fmtMinute(row.atMs) }}</span></template>
      </el-table-column>
      <el-table-column label="运行" min-width="230">
        <template #default="{ row }">
          <a v-if="row.runId" class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
          <span v-else-if="row.basis === 'EARLIEST_WRITE'" class="faint">不记 run，由 silver 旧行的 min(updated_at) 与账本推断</span>
          <span v-else class="faint">不记 run，只剩 max(updated_at) 推断</span>
        </template>
      </el-table-column>
    </el-table>
    <div v-else class="faint note">该日 DWD/ADS 没有写入痕迹</div>
    <div class="faint note">
      transform 每写完 DWD/ADS 一层，都把本轮实际写过的业务日逐日记进 <code>ops.layer_writes</code>
      （带 run_id；写入前该日尚无数据记「首次完成」，重写/回填记「重写」），抽屉里可点回对应运行。
      账本启用之前的历史日没有写入事件：DWD（silver）用 MERGE 时没被碰过的旧行保留当时的 updated_at，
      可用 min(updated_at) 推断「最早留存写入」（弱于账本，标为推断）；ADS（gold）是 INSERT OVERWRITE
      全量覆盖，没有账本时只剩最近一次写入时刻。推断行不编造 run_id，页面如实标注。
    </div>

    <div class="section-title">下一步</div>
    <div class="next-action">
      <pre>{{ detail.nextAction || '—' }}</pre>
      <el-button v-if="extractCommand(detail.nextAction)" size="small" @click="copyCommand(detail.nextAction)">
        复制命令
      </el-button>
    </div>

    <div class="faint note drawer-note">
      本页只读聚合：没有逐文件清单，文件级明细请到落地区查看（`spark-batch --job show` 或对象存储控制台）。
      跨作业的 run_id 不能拼成同一条 DAG（回填按作业各自编号），抽屉只按 logical_date 关联运行记录。
    </div>
  </template>
</el-drawer>
</template>

<style scoped src="./pipelineDrawer.css"></style>
