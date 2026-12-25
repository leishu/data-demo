<script setup>
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { Loading } from '@element-plus/icons-vue'
import { api } from '@/api'
import { auth } from '@/auth'
import {
  copyText,
  displayZone,
  fmtDay,
  fmtDayCompact,
  fmtDuration,
  fmtJobStatus,
  fmtMinute,
  fmtMonth,
  toIsoDate,
  todayDate
} from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'
import PipelineDayDrawer from './pipeline/PipelineDayDrawer.vue'
import {
  FILTERS,
  FILTER_LABEL,
  LAYERS,
  VIEWS,
  WINDOWS,
  WEEKDAY_LABELS,
  dayOffset,
  dqClass,
  dqGlyph,
  extractCommand,
  fmtBytes,
  fmtMoney,
  fmtNum,
  landingReadFailed,
  layerName,
  monthBounds,
  overallStatus,
  residualReasons,
  runClass,
  runGlyph,
  runHref,
  statusClass,
  statusGlyph,
  statusLabel,
  statusText,
  statusType,
  writeBasisLabel
} from './pipeline/pipelineFormat.js'

/** 页面轮询间隔：服务端缓存 120s，轮询 60s，最多每两次轮询真查一次（§6.4） */
const POLL_MS = 60000
/**
 * 某一层没读到（服务端给 QUERY_FAILED / QUERY_CANCELLED）时的补查间隔。
 *
 * 那种响应页面会画成「这一层没有值」——最典型的就是「文件/批次」列里文件有数、批次整列是横线，
 * 而点开单日抽屉又一切正常（抽屉每次现查）。服务端已经不再缓存这种残结果，
 * 所以 10 秒后补一次通常就好了，不必等满 60 秒的轮询，也不必让用户自己点刷新。
 */
const INCOMPLETE_RETRY_MS = 10000
/** P2：两种渲染。矩阵=运维向（哪一步坏了），月历=业务向（这天能不能用）；同一份 days[]，不同排版 */

const route = useRoute()
const router = useRouter()

const calendar = ref(null)
const loading = ref(false)
const error = ref(null)
const fromInput = ref('')
const toInput = ref('')
const axis = ref('BIZ_DATE')
// 空串 = 没指定，按角色默认（服务端决定）；只有用户手动切换后才写进 URL
const view = ref('')
const statusFilter = ref('all')

const drawerDate = ref('')
const alertList = ref(null)
const alertsLoading = ref(false)
const alertsError = ref(null)
let alertsSeq = 0
let alertsAbort = null
const alertEvaluating = ref(false)
const ackingAlert = ref(null)
const canBatch = computed(() => (auth.roles || []).includes('BATCH'))
const detail = ref(null)
const detailLoading = ref(false)
const detailError = ref(null)
let detailSeq = 0
let detailAbort = null
let calendarSeq = 0
let calendarAbort = null
let pollTimer = null
/** 单层没读到时的补查定时器（见 {@link scheduleIncompleteRetry}），同一时刻最多一个 */
let incompleteTimer = null
/**
 * 加载中又轮到后台轮询刷新：记一笔，等当前请求收尾后再补一次，避免轮询把慢查询打断。
 * 用户主动换窗口/刷新则直接 abort 旧请求（服务端把它记为 QUERY_CANCELLED，不写缓存）。
 */
let reloadPending = false

const kpi = computed(() => calendar.value?.kpi || {})
const todayKpi = computed(() => kpi.value.today || {})
const rangeKpi = computed(() => kpi.value.range || {})
const scanKpi = computed(() => kpi.value.scan || {})
const warnings = computed(() => calendar.value?.warnings || [])
const scanReminders = computed(() => calendar.value?.scanReminders || [])
const days = computed(() => calendar.value?.days || [])
/**
 * 生效视图：**用户的选择优先**，没选过才用服务端回显的角色默认。
 * 反过来的话，点「月历」要等响应回来才换排版，按钮也一直高亮在上一个视图上，
 * 看起来像点了没反应；而服务端只会按请求回显、不会改写显式传的 view，所以这个顺序是安全的。
 */
const effectiveView = computed(() => view.value || calendar.value?.view || 'MATRIX')
/** 月历网格：服务端按周一到周日重排好的 7 列网格，窗口外的格子是 null（没查过≠无数据） */
const calendarWeeks = computed(() => calendar.value?.calendar?.weeks || [])
/**
 * 月历标题：同一自然月显示 `YYYY年MM月`；用户手选了跨月区间就显示 `from ~ to`。
 * 只写 `to` 的月份会在跨月时撒一个谎——网格里有一半格子属于上个月。
 */
const monthLabel = computed(() => {
  const from = calendar.value?.from
  const to = calendar.value?.to
  if (!from || !to) return ''
  return String(from).slice(0, 7) === String(to).slice(0, 7)
    ? fmtMonth(String(from).slice(0, 7))
    : `${fmtDay(from)} ~ ${fmtDay(to)}`
})

const spanDays = computed(() => {
  const from = calendar.value?.from
  const to = calendar.value?.to
  if (!from || !to) return 0
  return Math.round((new Date(`${to}T00:00:00Z`) - new Date(`${from}T00:00:00Z`)) / 86400000) + 1
})

const gapCount = computed(
  () => (rangeKpi.value.missing || 0) + (rangeKpi.value.partial || 0) + (rangeKpi.value.unknown || 0)
)

/**
 * 服务端 §6.1 的整体状态归约（与 PipelineStatus.overall 逐条对齐）：
 * 任一层 MISSING > 任一层 PARTIAL > 四层全 OK > 四层全 NO_DATA > 其余（含 UNKNOWN 或混合已知态）→ UNKNOWN。
 * 不能把「NO_DATA + OK」的混合日算成 OK，否则表格会显示「完成」、而 kpi.range 把它计入 unknown。
 */
/** 库存过期时不判「应到未到」：按该行自己的库存新鲜度判（§4.5），不让别的行的过期状态误伤了它 */
function isOverdue(row) {
  return Boolean(row?.overdue) && !row.landing?.stale
}

/** 表格行：把 cells 展开成固定字段，便于排序与列渲染 */
const rows = computed(() =>
  days.value.map((day) => {
    const landing = day.cells?.[0] || {}
    const ods = day.cells?.[1] || {}
    const dwd = day.cells?.[2] || {}
    const ads = day.cells?.[3] || {}
    // 完成时间优先取服务端的 completion（首次完成记账），没有记账才退回 max(updated_at)。
    // 两种来源必须一起带上 basis，否则页面会把「最近写入」说成「完成」。
    const completion = day.completion || {}
    const fallbackMs = ads.lastUpdatedMs ?? dwd.lastUpdatedMs ?? null
    const doneMs = completion.doneMs ?? fallbackMs
    const doneLayer = completion.layer || (ads.lastUpdatedMs != null ? 'ADS' : dwd.lastUpdatedMs != null ? 'DWD' : '')
    const doneBasis = completion.basis || (fallbackMs != null ? 'LAST_WRITE' : null)
    const durationMs = day.latency?.arriveToAdsMs ?? day.latency?.arriveToDwdMs ?? null
    return {
      ...day,
      landing,
      ods,
      dwd,
      ads,
      overall: overallStatus(day),
      statusLabel: statusLabel(day),
      doneMs,
      doneLayer,
      doneBasis,
      durationMs
    }
  })
)

/**
 * 数据日期列的副标题：source_dt（投递日）；与业务日 dt 不齐时标黄，不把两个口径混成一个日期。
 * 服务端给的是「当天事件占比最高的投递日」（众数），不是最早的那个：每天都有几条早到事件
 * 落在前一天的投递目录里，按「最早」取会让每一天都标黄。
 */
function sourceDtTitle(row) {
  if (!row?.sourceDt) return ''
  if (row.sourceDt !== row.date) {
    return `投递日 source_dt=${fmtDay(row.sourceDt)} 与业务日 dt=${fmtDay(row.date)} 不齐：这一天的 bronze 事件主要来自另一天的投递目录`
  }
  return `投递日 source_dt=${fmtDay(row.sourceDt)}（与业务日 dt=${fmtDay(row.date)} 一致）`
}

function arrivalFirstMs(row) {
  return row?.landing?.firstTimeMs ?? row?.landing?.arrivedMs ?? null
}

function arrivalLastMs(row) {
  return row?.landing?.lastTimeMs ?? row?.landing?.arrivedMs ?? null
}

/** 到达列展示首次到达；被重投过时把最近一次到达与批次数写进副行和 tooltip（§7.2） */
function arrivalTitle(row) {
  const first = arrivalFirstMs(row)
  const last = arrivalLastMs(row)
  if (first === null || first === undefined) return ''
  const rounds = Number(row?.landing?.rounds || 0)
  if (last !== null && last !== undefined && Number(last) !== Number(first)) {
    return `首次到达 ${fmtMinute(first)}；最近一次到达 ${fmtMinute(last)}${rounds > 1 ? `（共 ${rounds} 批）` : ''}`
  }
  return rounds > 1 ? `首次到达 ${fmtMinute(first)}（共 ${rounds} 批，多次扫描同一批文件）` : `首次到达 ${fmtMinute(first)}`
}

function showedArrivalRows(row) {
  const first = arrivalFirstMs(row)
  const last = arrivalLastMs(row)
  return first !== null && last !== null && Number(first) !== Number(last)
}

/**
 * 「文件/批次」列的两个批次说的不是一件事：
 * 到达批次 = 落地区看到过几批不同文件（`arrived_ms` 去重，同一批被多次扫描仍算 1 批）；
 * 入湖批次 = bronze 里这个 `source_dt` 有几个 ingest run。
 * 两者不等很常见：到了还没跑 ingest（到达 1 · 入湖 0），或重投了但只处理过第一批（到达 2 · 入湖 1）。
 */
function batchTitle(row) {
  const files = row?.landing?.files
  const arrivals = row?.landing?.rounds ?? 0
  const ingests = row?.ods?.batches ?? 0
  return `落地文件 ${fmtNum(files)} 个；到达 ${fmtNum(arrivals)} 批（按到达时刻去重，同一批被扫多次算 1 批）；`
    + `入湖 ${fmtNum(ingests)} 批（bronze 中该业务日的 ingest run 数）`
}

/** 完成时间有不同口径，页面上必须说清是哪一种（§7.2） */
function doneTitle(row) {
  if (row.doneBasis === 'FIRST_DONE') {
    return `${row.doneLayer} 首次完成：ops.layer_writes 里这个业务日该层 first_done=true 的首条写入记录，不含后来重算的时间`
  }
  if (row.doneBasis === 'EARLIEST_WRITE') {
    return `${row.doneLayer} 最早留存写入：没有首次完成记账，由 silver 旧行保留的 min(updated_at) 推断`
      + '（MERGE 只更新有变化的行，没被碰过的旧行留着首次写入时刻；只有一种 updated_at 时也表示只写过一次）；弱于记账，不是最近重算的时间'
  }
  return `${row.doneLayer} 最近写入：这一天没有首次完成记账（记账启用前就已处理完的日子），`
    + '这里只能给 max(updated_at)，含后来重算的时间'
}

function durationTitle(row) {
  const endpoint = row.doneLayer || 'ADS'
  const endpointNote = endpoint === 'DWD' ? '（ADS 缺失时累计终点退回 DWD）' : ''
  if (row.doneBasis === 'FIRST_DONE') {
    return `首次到达 → ${endpoint} 首次完成${endpointNote}：真实端到端延迟；作业耗时在「运行记录」里按 run 给`
  }
  if (row.doneBasis === 'EARLIEST_WRITE') {
    return `首次到达 → ${endpoint} 最早留存写入${endpointNote}（由 silver 旧行 min(updated_at) 推断，弱于首次完成记账）；作业耗时在「运行记录」里按 run 给`
  }
  return `首次到达 → ${endpoint} 最近写入${endpointNote}：含后来重算的时间，不是这一次作业的耗时；作业耗时在「运行记录」里按 run 给`
}


/** 状态条取最近一个有数据的业务日：最近一天可能还没到达，拿它当「最新业务日」会全是空值 */
const statusRow = computed(() => {
  const past = rows.value.filter((row) => !row.future)
  const withData = [...past]
    .reverse()
    .find(
      (row) =>
        Number(row.landing?.bytes || 0) > 0 ||
        Number(row.ods?.ingestRows || 0) > 0 ||
        Number(row.dwd?.rows || 0) > 0 ||
        Number(row.ads?.rows || 0) > 0
    )
  return withData || past[past.length - 1] || rows.value[rows.value.length - 1] || null
})

const failedDays = computed(() => rows.value.filter((row) => row.run?.failed))
/** 顶部红条只回答「现在有没有」：日期列表直接来自 kpi.range.overdue 对应的行，不做告警历史 */
const overdueDays = computed(() => rows.value.filter((row) => isOverdue(row)))
const drawerOpen = computed(() => Boolean(drawerDate.value))
const drawerTitle = computed(() => (drawerDate.value ? `${fmtDay(drawerDate.value)} 明细` : '单日明细'))

const filteredRows = computed(() => rows.value.filter((row) => matchesFilter(row)))

function matchesFilter(row) {
  switch (statusFilter.value) {
    case 'done':
      return row.overall === 'OK'
    case 'gap':
      return ['MISSING', 'PARTIAL', 'UNKNOWN'].includes(row.overall)
    case 'missing':
      return row.overall === 'MISSING'
    case 'partial':
      return row.overall === 'PARTIAL'
    case 'nodata':
      return row.overall === 'NO_DATA'
    case 'unknown':
      return row.overall === 'UNKNOWN'
    case 'failed':
      return Boolean(row.run?.failed)
    case 'overdue':
      return isOverdue(row)
    default:
      return true
  }
}

function setFilter(filter) {
  if (!FILTERS.includes(filter)) return
  statusFilter.value = filter
  syncUrl()
}

/*
 * 时刻一律按展示时区渲染（`@/utils` 的 displayZone，服务端 config 下发），服务端只发绝对时刻。
 * 日轴仍是**业务日 = UTC 日标签**：业务日 D 的零点（UTC）对应展示时区的偏移时刻，
 * 所以「未来」按 UTC 今天判，与展示时区无关（docs/PIPELINE_CALENDAR_DESIGN.md §12.10）。
 */
const displayClock = computed(() => {
  const offsetMinutes = Math.round(displayZone.offsetMs / 60000)
  const abs = Math.abs(offsetMinutes)
  // 西时区（负偏移）的 UTC 00:00 落在前一日，换算成前一日 24:00 - |offset|
  const minutesOfDay = offsetMinutes >= 0 ? abs : (1440 - (abs % 1440)) % 1440
  const hours = String(Math.floor(minutesOfDay / 60)).padStart(2, '0')
  const minutes = String(minutesOfDay % 60).padStart(2, '0')
  return `${hours}:${minutes}`
})
const businessDayWindowNote = computed(() => {
  const offsetMinutes = Math.round(displayZone.offsetMs / 60000)
  return offsetMinutes >= 0
    ? `业务日 D 覆盖${displayZone.label} D ${displayClock.value} 到 D+1 ${displayClock.value}`
    : `业务日 D 覆盖${displayZone.label} D-1 ${displayClock.value} 到 D ${displayClock.value}`
})
const businessDayStartNote = computed(() => {
  const offsetMinutes = Math.round(displayZone.offsetMs / 60000)
  return offsetMinutes >= 0
    ? `业务日按 UTC 日算，${displayZone.label} ${displayClock.value} 起算`
    : `业务日按 UTC 日算，${displayZone.label} 前一日 ${displayClock.value} 起算`
})

function deltaText() {
  const delta = todayKpi.value.deltaPctVsYesterday
  if (delta === null || delta === undefined) return '环比：无可比数据'
  if (Math.abs(delta) < 0.05) return '环比：持平'
  return `环比：${delta > 0 ? '↑' : '↓'} ${Math.abs(delta).toFixed(1)}%`
}

function deltaClass() {
  const delta = todayKpi.value.deltaPctVsYesterday
  if (delta === null || delta === undefined || Math.abs(delta) < 0.05) return 'delta-flat'
  return delta > 0 ? 'delta-up' : 'delta-down'
}

function percent(value) {
  const total = rangeKpi.value.bizDates || 0
  return total ? Math.round(((value || 0) * 100) / total) : 0
}

/**
 * 时间轴顶部柱：业务日视图取当日落地字节；到达日视图按 arrived_ms 归集（§4.1）。
 * 「哪一天到的」是时刻问题，所以按**展示时区**的日期归集——与服务端 `kpi.arrivalDays`
 * 同一口径（同一天界，`arrived_ms` 为空不进组），否则柱子会落在日界前后的错日上。
 */
const arrivalGroups = computed(() => {
  const groups = new Map()
  for (const row of rows.value) {
    // 分组键必须是机器值 `YYYY-MM-DD`：下面用 `row.date`（同样是这个格式）去取
    const date = toIsoDate(row.landing?.arrivedMs)
    if (!date) continue
    const group = groups.get(date) || { bytes: 0, files: 0, bizDates: [] }
    group.bytes += Number(row.landing?.bytes || 0)
    group.files += Number(row.landing?.files || 0)
    group.bizDates.push(row.date)
    groups.set(date, group)
  }
  return groups
})

function barValue(row) {
  if (axis.value === 'ARRIVAL_DATE') {
    return arrivalGroups.value.get(row.date)?.bytes || 0
  }
  return Number(row.landing?.bytes || 0)
}

const maxBar = computed(() => Math.max(1, ...rows.value.map((row) => barValue(row))))

function barHeight(row) {
  const value = barValue(row)
  if (!value) return '0%'
  return `${Math.max(4, Math.round((value / maxBar.value) * 100))}%`
}

function barTitle(row) {
  if (axis.value === 'ARRIVAL_DATE') {
    const group = arrivalGroups.value.get(row.date)
    if (!group) return `${fmtDay(row.date)}：没有批次在这一天到达`
    return `${fmtDay(row.date)} 到达：${fmtBytes(group.bytes)} / ${fmtNum(group.files)} 文件，覆盖业务日 ${group.bizDates.map(fmtDay).join('、')}`
  }
  const landing = row.landing || {}
  if (landing.arrivedMs === null || landing.arrivedMs === undefined) {
    return `${fmtDay(row.date)}：未扫描或没有到达量`
  }
  const first = arrivalFirstMs(row)
  const last = arrivalLastMs(row)
  const at = Number(first) !== Number(last)
    ? `首 ${fmtMinute(first)} · 近 ${fmtMinute(last)}`
    : fmtMinute(first)
  return `${fmtDay(row.date)}（业务日）到达 ${fmtBytes(landing.bytes)} / ${fmtNum(landing.files)} 文件；到达时间 ${at}`
}

function cellTooltip(row, cell) {
  if (!cell) return fmtDay(row.date)
  const head = `${fmtDay(row.date)} · ${cell.layer || ''}（${layerName(cell.layer)}）· ${statusText(cell.status)}`
  const lines = [head]
  switch (cell.layer) {
    case 'LANDING':
      lines.push(`文件 ${fmtNum(cell.files)} · 字节 ${fmtBytes(cell.bytes)} · ${cell.ready === true ? '就绪' : '未就绪'}`)
      if (cell.arrivedMs !== null && cell.arrivedMs !== undefined) {
        const first = cell.firstTimeMs ?? cell.arrivedMs
        const last = cell.lastTimeMs ?? cell.arrivedMs
        const at = Number(first) !== Number(last)
          ? `首 ${fmtMinute(first)} · 近 ${fmtMinute(last)}`
          : fmtMinute(first)
        lines.push(`到达 ${at}（${cell.arrivalBasis || '无依据'}）`)
      }
      lines.push(`库存扫描 ${fmtMinute(cell.checkedAt)}${cell.stale ? '（已过期）' : ''}`)
      if (cell.reason) lines.push(`原因：${cell.reason}`)
      break
    case 'ODS':
      lines.push(`投递日入湖 ${fmtNum(cell.ingestRows)} 行 · ${fmtNum(cell.batches)} 批`)
      // 批次属于入湖账；业务日口径来自对账，两者可以只有一个有值（§4.7）
      if (cell.bizRows === null || cell.bizRows === undefined) {
        lines.push('业务日口径这次没读到（对账查询失败或请求被取消），不是 0 行')
      } else {
        lines.push(`业务日事件 ${fmtNum(cell.bizRows)} 行 · ${fmtNum(cell.distinctOrders)} 单`)
      }
      lines.push(`最近入湖 ${fmtMinute(cell.lastIngestMs)}`)
      break
    case 'DWD':
      lines.push(`silver 行数 ${fmtNum(cell.rows)}`)
      lines.push(
        `${writeBasisLabel(cell.lastWriteBasis)} ${fmtMinute(cell.lastUpdatedMs)}`
      )
      break
    case 'ADS':
      lines.push(`gold 行数 ${fmtNum(cell.rows)}`)
      lines.push(`订单 ${fmtNum(cell.orderCnt)} 单`)
      lines.push(`GMV ${fmtMoney(cell.gmv)}`)
      lines.push(
        `${writeBasisLabel(cell.lastWriteBasis)} ${fmtMinute(cell.lastUpdatedMs)}`
      )
      break
    default:
      break
  }
  if (isOverdue(row) && cell.layer === 'LANDING') lines.push('应到未到：超过了到达期限仍不满足')
  if (cell.layer === 'ODS' && Number(cell.batches) > 1) lines.push('重投：同一投递日出现多个批次')
  if (cell.status === 'PARTIAL') {
    const reasons = residualReasons(row).filter((reason) => reason.layer === cell.layer)
    if (reasons.length) lines.push('有残差的原因：')
    for (const reason of reasons) lines.push(`· ${reason.text}`)
  }
  if (row.future) lines.push(`未来：${businessDayStartNote.value}`)
  return lines.join('\n')
}

function monthCellTooltip(cell) {
  const lines = [`${fmtDay(cell.date)} · ${statusText(cell.status)}`]
  lines.push(`到达 ${fmtBytes(cell.arrivedBytes)} / ${fmtNum(cell.arrivedFiles)} 文件 · 入湖 ${fmtNum(cell.ingestRows)} 行`)
  if (cell.stale) lines.push('库存过期：这是上一次扫描的结果，不是今天的结论')
  if (cell.overdue) lines.push('应到未到：超过到达期限仍不满足')
  if (cell.runFailed) lines.push('该日有失败的运行记录（角标，不覆盖数据状态）')
  if (cell.dqStatus && cell.dqStatus !== 'NOT_CHECKED') lines.push(`质量检查：${cell.dqStatus}`)
  if (cell.status === 'PARTIAL') lines.push('有残差：点开当日明细看具体原因与下一步命令')
  if (cell.future) lines.push(`未来日期：业务日还没开始（${businessDayStartNote.value}），没有数据属于正常`)
  lines.push('点击查看当日明细')
  return lines.join('\n')
}

function runTitle(row) {
  if (!row.run || !row.run.count) return `${fmtDay(row.date)}：没有运行记录`
  return `${fmtDay(row.date)}：${row.run.count} 次运行，最后一次 ${fmtJobStatus(row.run.lastStatus)}（${fmtMinute(
    row.run.lastFinishedMs
  )}）${row.run.failed ? '，有失败' : ''}`
}

function dqTitle(row) {
  const status = row.dq?.status
  if (!status || status === 'NOT_CHECKED') return `${fmtDay(row.date)}：没有按日质量检查（全表口径不并入任何一天）`
  return `${fmtDay(row.date)}：${status}，共 ${fmtNum(row.dq.checks)} 项，失败 ${fmtNum(row.dq.failed)} 项`
}

const gridStyle = computed(() => ({
  gridTemplateColumns: `88px repeat(${Math.max(days.value.length, 1)}, minmax(30px, 1fr))`
}))

function validationHint() {
  if (!fromInput.value || !toInput.value) {
    ElMessage.warning('起止日期都要填')
    return false
  }
  if (fromInput.value > toInput.value) {
    ElMessage.error('起始日期不能晚于结束日期')
    return false
  }
  // 接口硬上限 92 天（含首尾），超出直接 400；这里先挡一下，避免整页变成错误态
  const span = Math.round(
    (new Date(`${toInput.value}T00:00:00Z`) - new Date(`${fromInput.value}T00:00:00Z`)) / 86400000
  )
  if (span + 1 > 92) {
    ElMessage.error('跨度最多 92 天，请分批查询')
    return false
  }
  return true
}

async function load({ abortInFlight = true } = {}) {
  if (loading.value && !abortInFlight) {
    reloadPending = true
    return
  }
  // 用户换窗口/手动刷新：取消还在跑的请求，JDBC 随之中断（服务端记 QUERY_CANCELLED 且不缓存）
  if (loading.value) {
    calendarAbort?.abort()
    reloadPending = false
  }
  const seq = ++calendarSeq
  const controller = new AbortController()
  calendarAbort = controller
  loading.value = true
  try {
    const data = await api.pipelineCalendar({
      from: fromInput.value || undefined,
      to: toInput.value || undefined,
      axis: axis.value,
      view: view.value || undefined
    }, controller.signal)
    if (seq !== calendarSeq) return
    calendar.value = data
    // 首次加载后把服务端的默认窗口回填到控件，后面的快捷切换以它为锚点
    if (!fromInput.value && !toInput.value) {
      fromInput.value = String(data.from)
      toInput.value = String(data.to)
    }
    if (error.value) error.value = null
    scheduleIncompleteRetry(data)
    // 告警历史跟当前日历窗口/源保持一致；轮询时也顺带刷新未消解告警
    loadAlerts()
  } catch (e) {
    // 主动取消不算失败
    if (e?.name === 'AbortError' || seq !== calendarSeq) return
    error.value = e
    // 失败时不要停在「已选中但没数据」的视图上：退回上一次成功渲染的那个，
    // 否则月历会拿旧窗口的 calendar 块硬画，标题与网格对不上控件里的日期。
    // URL 一起改回去，不然刷新一次又会带着同一个失败参数重试，来回打转。
    view.value = calendar.value?.view || ''
    syncUrl()
  } finally {
    if (seq === calendarSeq) {
      loading.value = false
      calendarAbort = null
      if (reloadPending) {
        reloadPending = false
        load()
      }
    }
  }
}

function onRangeChange() {
  if (!validationHint()) return
  syncUrl()
  load()
}

function applyWindow(daysInWindow) {
  const anchor = calendar.value?.to || toInput.value || todayDate()
  toInput.value = String(anchor)
  fromInput.value = dayOffset(anchor, -(daysInWindow - 1))
  syncUrl()
  load()
}

/**
 * 切视图要同时换窗口：矩阵近 14 个业务日、月历整月。
 * 锚点用当前 to，避免「切一下跳到今天」；窗口换完由服务端回显，两边口径只有一份。
 */
function onViewChange(next) {
  if (!VIEWS.some((item) => item.key === next) || effectiveView.value === next) return
  const anchor = anchorDate()
  view.value = next
  if (next === 'CALENDAR') {
    const bounds = monthBounds(anchor)
    fromInput.value = bounds.from
    toInput.value = bounds.to
  } else {
    fromInput.value = dayOffset(anchor, -13)
    toInput.value = anchor
  }
  syncUrl()
  load()
}

/**
 * 切视图的锚点：优先当前 to，但它不能落在未来——月历的 to 通常是月末，
 * 直接拿它当锚点会让矩阵窗口整段落在未来（14 个「未来」日看着像全挂了）。
 *
 * 上界取**展示时区的今天**（窗口是展示口径，与服务端缺省窗口同一个日界）。
 * 别改成 UTC 今天：展示时区日界与 UTC 日界之间的那几个小时里，会比服务端默认值早/晚一天。
 */
function anchorDate() {
  const today = todayDate()
  const candidate = toInput.value || calendar.value?.to || today
  return candidate > today ? today : candidate
}

function applyMonth() {
  const anchor = anchorDate()
  const bounds = monthBounds(anchor)
  fromInput.value = bounds.from
  toInput.value = bounds.to
  syncUrl()
  load()
}

function onAxisChange() {
  syncUrl()
  load()
}

function queryValue(value) {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value) ? value : ''
}

function applyQuery(query) {
  const nextFrom = queryValue(query.from)
  const nextTo = queryValue(query.to)
  const nextAxis = query.axis === 'ARRIVAL_DATE' ? 'ARRIVAL_DATE' : 'BIZ_DATE'
  const nextView = viewValue(query.view)
  const nextStatus = FILTERS.includes(query.status) ? query.status : 'all'
  const changed =
    nextFrom !== fromInput.value ||
    nextTo !== toInput.value ||
    nextAxis !== axis.value ||
    nextView !== view.value ||
    nextStatus !== statusFilter.value
  fromInput.value = nextFrom
  toInput.value = nextTo
  axis.value = nextAxis
  view.value = nextView
  statusFilter.value = nextStatus
  return { changed, date: queryValue(query.date) }
}

function viewValue(value) {
  return value === 'MATRIX' || value === 'CALENDAR' ? value : ''
}

function syncUrl() {
  const query = {}
  if (fromInput.value) query.from = fromInput.value
  if (toInput.value) query.to = toInput.value
  if (axis.value !== 'BIZ_DATE') query.axis = axis.value
  if (view.value) query.view = view.value
  if (statusFilter.value !== 'all') query.status = statusFilter.value
  if (drawerDate.value) query.date = drawerDate.value
  router.replace({ path: '/pipeline', query }).catch(() => {})
}

async function openDrawer(date, { sync = true } = {}) {
  if (!date) return
  const target = String(date)
  if (drawerDate.value === target && detail.value?.date === target) {
    if (sync) syncUrl()
    return
  }
  drawerDate.value = target
  if (sync) syncUrl()
  await loadDetail(target)
}

async function loadDetail(date) {
  detailAbort?.abort()
  const seq = ++detailSeq
  const controller = new AbortController()
  detailAbort = controller
  detailLoading.value = true
  detailError.value = null
  try {
    const data = await api.pipelineDay(date, calendar.value?.source, controller.signal)
    if (seq === detailSeq) detail.value = data
  } catch (e) {
    if (e?.name === 'AbortError' || seq !== detailSeq) return
    detail.value = null
    detailError.value = e
  } finally {
    if (seq === detailSeq) {
      detailLoading.value = false
      detailAbort = null
    }
  }
}

function closeDrawer(sync = true) {
  detailSeq += 1
  detailAbort?.abort()
  detailAbort = null
  drawerDate.value = ''
  detail.value = null
  detailError.value = null
  detailLoading.value = false
  if (sync) syncUrl()
}

function openRow(row) {
  openDrawer(row.date)
}

async function loadAlerts() {
  if (typeof api.pipelineAlerts !== 'function') return
  alertsAbort?.abort()
  const seq = ++alertsSeq
  const controller = new AbortController()
  alertsAbort = controller
  alertsLoading.value = true
  alertsError.value = null
  try {
    const data = await api.pipelineAlerts({
      from: calendar.value?.from,
      to: calendar.value?.to,
      source: calendar.value?.source,
      limit: 50
    }, controller.signal)
    if (seq !== alertsSeq) return false
    alertList.value = data
    return true
  } catch (e) {
    if (e?.name === 'AbortError' || seq !== alertsSeq) return false
    alertsError.value = e
    return false
  } finally {
    if (seq === alertsSeq) {
      alertsLoading.value = false
      alertsAbort = null
    }
  }
}

async function evaluateAlerts() {
  if (alertEvaluating.value) return
  alertEvaluating.value = true
  alertsError.value = null
  try {
    const result = await api.evaluatePipelineAlerts()
    const refreshed = await loadAlerts()
    const warnings = result?.warnings || []
    if (warnings.length) {
      ElMessage.warning(`评估已执行但存在降级：${warnings[0]}`)
      return
    }
    if (!refreshed) {
      ElMessage.warning('评估完成，但告警列表刷新失败')
      return
    }
    ElMessage.success(`告警已重新评估（当前窗口未消解 ${(alertList.value?.counts?.open || 0) + (alertList.value?.counts?.acked || 0)} 条）`)
  } catch (e) {
    alertsError.value = e
    ElMessage.error(e.message || '告警评估失败')
  } finally {
    alertEvaluating.value = false
  }
}

async function ackAlert(id) {
  if (ackingAlert.value || !id) return
  ackingAlert.value = id
  try {
    await api.ackPipelineAlert(id)
    ElMessage.success('告警已确认')
    await loadAlerts()
  } catch (e) {
    ElMessage.error(e.message || '确认失败')
  } finally {
    ackingAlert.value = null
  }
}

function alertStatusLabel(status) {
  return { OPEN: '未确认', ACKED: '已确认', RESOLVED: '已消解' }[status] || status || '—'
}

function alertStatusType(status) {
  return { OPEN: 'danger', ACKED: 'warning', RESOLVED: 'success' }[status] || 'info'
}

function alertTypeLabel(type) {
  return {
    OVERDUE: '应到未到',
    LAYER_MISSING: '层断链',
    LAYER_PARTIAL: '层有残差',
    JOB_FAILED: '作业失败',
    DQ_FAILED: '质量失败',
    SCAN_REMINDER: '未扫描'
  }[type] || type || '—'
}

function reloadDetail() {
  if (drawerDate.value) loadDetail(drawerDate.value)
}

/** 表格里的「复制回填」按需读一次单日详情，避免主表为每行多打一次接口 */
async function copyBackfill(row) {
  try {
    const data = detail.value?.date === row.date ? detail.value : await api.pipelineDay(row.date, calendar.value?.source)
    const command = extractCommand(data.nextAction)
    if (!command) {
      ElMessage.info(`${fmtDay(row.date)} 没有建议的回填命令`)
      return
    }
    await copyText(command)
    ElMessage.success(`已复制 ${fmtDay(row.date)} 的回填命令`)
  } catch (e) {
    ElMessage.error(e.message || '读取单日建议失败')
  }
}

/** 单层读失败/被取消时排一次补查；已经在排就不叠加，避免连续失败时打成一串请求 */
function scheduleIncompleteRetry(data) {
  const incomplete = (data?.warnings || []).some(
    (warning) => warning.code === 'QUERY_FAILED' || warning.code === 'QUERY_CANCELLED'
  )
  if (!incomplete || incompleteTimer) return
  incompleteTimer = setTimeout(() => {
    incompleteTimer = null
    if (!document.hidden) load({ abortInFlight: false })
  }, INCOMPLETE_RETRY_MS)
}

function startPolling() {
  stopPolling()
  pollTimer = setInterval(() => {
    if (!document.hidden) load({ abortInFlight: false })
  }, POLL_MS)
}

function stopPolling() {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
  if (incompleteTimer) {
    clearTimeout(incompleteTimer)
    incompleteTimer = null
  }
}

function onVisibility() {
  if (document.hidden) {
    stopPolling()
    return
  }
  // 切回前台立刻补一次，再恢复轮询（后台期间完全不发请求）
  load({ abortInFlight: false })
  startPolling()
}

onMounted(async () => {
  const initial = applyQuery(route.query)
  await load()
  if (initial.date) await openDrawer(initial.date, { sync: false })
  // 把服务端生效的默认窗口（近 14 个业务日）写回 URL，保证链接可分享
  syncUrl()
  startPolling()
  document.addEventListener('visibilitychange', onVisibility)
})

onUnmounted(() => {
  stopPolling()
  calendarSeq += 1
  calendarAbort?.abort()
  detailSeq += 1
  detailAbort?.abort()
  alertsSeq += 1
  alertsAbort?.abort()
  document.removeEventListener('visibilitychange', onVisibility)
})

watch(
  () => route.query,
  (query) => {
    if (route.path !== '/pipeline') return
    const next = applyQuery(query)
    if (next.changed) load()
    if (next.date && next.date !== drawerDate.value) openDrawer(next.date, { sync: false })
    else if (!next.date && drawerDate.value) closeDrawer(false)
  }
)
</script>

<template>
  <div class="pipeline">
    <el-card v-if="error && !calendar">
      <template #header><span class="card-title">数据到达与处理监控</span></template>
      <ErrorNotice :error="error" title="读不到到达与处理数据" @retry="load()" />
    </el-card>

    <div v-else-if="!calendar" class="state-box">
      <el-icon class="is-loading loading-icon"><Loading /></el-icon>
      <span class="faint note">正在读取业务日矩阵与库存…</span>
    </div>

    <template v-else>
      <el-alert
        v-if="error"
        type="warning"
        :closable="false"
        show-icon
        title="刷新失败，下面是上一次成功的结果"
        :description="error.message"
      />

      <el-alert v-if="warnings.length" type="warning" :closable="false" show-icon>
        <template #title>部分层没有读到：这些格子是「未知」，不是「无数据」</template>
        <div v-for="(warning, index) in warnings" :key="index" class="warn-line">
          <b>{{ warning.layer }}</b>
          <span class="mono">{{ warning.code }}</span>
          <span>{{ warning.message }}</span>
        </div>
      </el-alert>

      <el-alert
        v-if="scanReminders.length"
        type="warning"
        :closable="false"
        show-icon
        :title="`有新数据但缺少 readiness-scan 库存：${scanReminders.length} 个业务日无法判断到达状态`"
      >
        <div class="overdue-note">
          判断数据是否到达依赖 readiness-scan 任务写入的库存行。以下业务日已有数据，但没有对应的库存扫描
          （未执行 readiness-scan，或最近一次扫描早于入湖时刻）：请先执行 readiness-scan（库存扫描）任务，再判断到达状态。
        </div>
        <div class="overdue-dates">
          <button
            v-for="reminder in scanReminders"
            :key="`scan-${reminder.date}`"
            type="button"
            class="date-chip"
            :title="`${reminder.message}（${reminder.evidence}）`"
            @click="openDrawer(reminder.date)"
          >
            {{ reminder.date }}
          </button>
          <span class="overdue-note">
            命令：<span class="mono">bin/dev-batch.sh --job readiness-scan</span>
            （也可在批次页提交「库存扫描」）
          </span>
        </div>
      </el-alert>

      <el-alert
        v-if="overdueDays.length"
        type="error"
        :closable="false"
        show-icon
        :title="`应到未到：${overdueDays.length} 个业务日过了到达期限仍未就绪`"
      >
        <div class="overdue-dates">
          <button
            v-for="row in overdueDays"
            :key="`overdue-${row.date}`"
            type="button"
            class="date-chip"
            @click="openDrawer(row.date)"
          >
            {{ row.date }}
          </button>
          <el-button size="small" text @click="setFilter('overdue')">只看这些日期</el-button>
          <span class="overdue-note">只判 LANDING：处理慢不算上游没到；库存过期时不判到期。</span>
        </div>
      </el-alert>

      <el-card class="status-card">
        <div class="status-bar">
          <div v-if="statusRow" class="status-main">
            <span
class="faint"
                  :title="`最近一个有数据的业务日（${businessDayWindowNote}）。它不是「今天」，也不是${displayZone.label}日期`"
            >
              最新业务日
            </span>
            <b class="mono">{{ fmtDay(statusRow.date) }}</b>
            <span class="sep"></span>
            <span class="faint">到达</span>
            <b class="mono" :title="`${arrivalTitle(statusRow)}；${displayZone.label}`">
              {{ fmtMinute(arrivalFirstMs(statusRow)) }}
            </b>
            <span>{{ fmtBytes(statusRow.landing.bytes) }} / {{ fmtNum(statusRow.landing.files) }} 文件</span>
            <span class="sep"></span>
            <span class="faint">已处理</span>
            <b class="mono" :title="`${doneTitle(statusRow)}；显示为${displayZone.label}`">
              {{ fmtMinute(statusRow.doneMs) }}
            </b>
            <span v-if="statusRow.doneMs" class="ok-text" title="最远一层已写出">✓</span>
            <span v-if="statusRow.doneLayer" class="faint">{{ statusRow.doneLayer }}</span>
            <span v-if="statusRow.doneBasis === 'LAST_WRITE'" class="faint" title="没有首次完成记账，退回最近写入">最近写入</span>
            <span v-if="statusRow.doneBasis === 'EARLIEST_WRITE'" class="faint" title="没有首次完成记账，由 silver 旧行的 min(updated_at) 推断最早写入">最早留存写入</span>
            <span v-if="statusRow.durationMs !== null" :title="durationTitle(statusRow)">{{
              fmtDuration(statusRow.durationMs)
            }}</span>
          </div>
          <div class="status-right">
            <el-tag v-if="scanKpi.stale" size="small" type="warning" effect="light">库存过期</el-tag>
            <!-- 作用域是本窗口，不是全表：查很久以前的区间时那批库存可能已被 retention 清掉，
                 显示「未扫描」是诚实的，不代表扫描没跑过（§6.1） -->
            <span
class="faint"
                  :title="`本区间内最新一次库存扫描（按 INVENTORY 行的 checked_ms 取最大值）；查历史区间时可能已被 retention 清理，显示「未扫描」不等于扫描没跑。时间为${displayZone.label}`"
            >
              库存扫描 {{ scanKpi.lastScannedAt ? fmtMinute(scanKpi.lastScannedAt) : '未扫描' }}
            </span>
            <span class="faint" :title="`本次结果的生成时刻，${displayZone.label}`">
              最后更新 {{ fmtMinute(calendar.generatedAt) }}
            </span>
            <el-button size="small" text :loading="loading" @click="load()">刷新</el-button>
          </div>
        </div>
        <div class="status-sub">
          <el-tag size="small" effect="plain">源 {{ calendar.source }}</el-tag>
          <el-tag size="small" effect="plain" type="info">{{ calendar.from }} → {{ calendar.to }}</el-tag>
          <span class="faint">60s 轮询 · 服务端缓存 120s · 页面切到后台时暂停</span>
          <!-- 这句是整页时区口径的锚：数据按 UTC 日切，人看的时刻按展示时区，两者不是一回事 -->
          <span class="faint" :title="`湖表分区 dt / source_dt 是 UTC 自然日，${businessDayWindowNote}`">
            时刻均为{{ displayZone.label }} · {{ businessDayStartNote }}
          </span>
        </div>
      </el-card>

      <div class="kpi-grid">
        <button
          type="button"
          class="kpi"
          :title="`今日到达按 arrived_ms 归集，日界是${displayZone.label}的 00:00（不是 UTC 日界）；arrivedBytes 是这些业务日目录的当前大小之和，不是今日新增字节。环比只按字节算，行数重投会翻倍。`"
          @click="setFilter('all')"
        >
          <span class="kpi-head">
            <span>今日到达</span>
            <span class="scope">{{ displayZone.label }} 00:00 起</span>
          </span>
          <span class="kpi-value">{{ fmtBytes(todayKpi.arrivedBytes) }}</span>
          <span class="kpi-sub">
            <span>{{ fmtNum(todayKpi.arrivedFiles) }} 文件 · 覆盖 {{ todayKpi.coveredBizDates ?? 0 }} 个业务日</span>
            <span :class="deltaClass()">{{ deltaText() }}（按字节）</span>
          </span>
        </button>

        <button
          type="button"
          class="kpi"
          title="覆盖业务日 = 今天到达的批次覆盖了几个业务日。单源单分区下平时为 1，大于 1 说明发生了迟到批次，它不是日常指标。"
          @click="setFilter('all')"
        >
          <span class="kpi-head">
            <span>覆盖业务日</span>
            <span class="scope">今日到达</span>
          </span>
          <span class="kpi-value">{{ todayKpi.coveredBizDates ?? 0 }}</span>
          <span class="kpi-sub">
            <span>迟到探测器</span>
            <span>平时为 1，大于 1 说明一个到达批次覆盖多个业务日</span>
          </span>
        </button>

        <button
          type="button"
          class="kpi"
          :class="{ active: statusFilter === 'gap' }"
          title="有缺口 = 断链 + 残差 + 未扫描/读不到，不含「本来就没有数据」的日子。计数满足 done + partial + missing + noData + unknown = 业务日数。"
          @click="setFilter('gap')"
        >
          <span class="kpi-head">
            <span>有缺口</span>
            <span class="scope">区间内</span>
          </span>
          <span class="kpi-value">{{ gapCount }}</span>
          <span class="kpi-sub">
            <span>
              断链 {{ rangeKpi.missing ?? 0 }} · 残差 {{ rangeKpi.partial ?? 0 }} · 未扫描/读不到
              {{ rangeKpi.unknown ?? 0 }}
            </span>
            <span>失败运行 {{ rangeKpi.failedRunDays ?? 0 }} 天</span>
          </span>
        </button>

        <button
          type="button"
          class="kpi kpi-danger"
          :class="{ active: statusFilter === 'overdue' }"
          :title="`业务日 D 的落地目录应在 D+1 的到达期限（服务端配置的 UTC 到达小时换算到${displayZone.label}）之前出现且 ready=true；库存过期时不判到期。`"
          @click="setFilter('overdue')"
        >
          <span class="kpi-head">
            <span>应到未到</span>
            <span class="scope">按到达期限</span>
          </span>
          <span class="kpi-value">{{ rangeKpi.overdue ?? 0 }}</span>
          <span class="kpi-sub">
            <span>{{ (rangeKpi.overdue ?? 0) > 0 ? '● 有日期过了期限仍未就绪' : '没有到期限未到的日期' }}</span>
            <span>只判 LANDING，不把处理慢算成上游没到</span>
          </span>
        </button>
      </div>

      <details class="residual-help">
        <summary>什么是「残差」？怎么出现的</summary>
        <div class="residual-help-body">
          <p>
            <b>残差</b>（琥珀色「有残差」，接口状态 <span class="mono">PARTIAL</span>）= 这一天已经处理过、各层也有数据，
            但层与层没对齐，或有本日新到的数据还没处理完。<b>不是所有差额都算残差</b>。
          </p>
          <p>常见来源（点开某一天，抽屉会给出当日具体原因和下一步命令）：</p>
          <ol>
            <li><b>已入湖未处理</b>：本日投递批次已进 bronze，但 silver 还缺这些订单（transform 还没跑）。</li>
            <li><b>该处理却没处理（staleMissing）</b>：订单最新事件在上次 transform 之前就到了，silver 里却根本没有这个订单（跨日搬行不算，归「跨日搬出」）。</li>
            <li><b>跨层不平（恒等式 1/2）</b>：gold 的订单数 / GMV 与 silver 非取消行对不上。</li>
            <li><b>上游有缺口</b>：ODS/DWD 断链或有残差时，下游会被封顶为有残差。</li>
          </ol>
          <p class="faint">
            重复事件、跨日搬出、silver 落后、宽限期内的迟到未处理是灰色正常现象，不会单独把一天标成残差；
            默认宽限期 2 天：D+2 当天仍为灰色，D+3 起超过宽限期才升级为残差。鼠标悬停时间轴格子也会显示该层残差原因。
          </p>
        </div>
      </details>

      <el-card>
        <template #header>
          <div class="card-head">
            <div class="head-left">
              <span class="card-title">{{ effectiveView === 'MATRIX' ? '时间轴' : '月历' }}</span>
              <el-tag size="small" effect="plain">{{ days.length }} 个业务日</el-tag>
              <el-tag v-if="effectiveView === 'MATRIX' && axis === 'ARRIVAL_DATE'" size="small" type="info" effect="light">
                柱按到达日归集，阶段行仍按业务日
              </el-tag>
              <el-tag v-if="effectiveView === 'CALENDAR'" size="small" type="info" effect="light">
                与时间轴同一份事实，只是按周重排
              </el-tag>
            </div>
            <div class="extra">
              <el-button-group>
                <el-button
                  v-for="item in VIEWS"
                  :key="item.key"
                  size="small"
                  :type="effectiveView === item.key ? 'primary' : ''"
                  :title="item.hint"
                  @click="onViewChange(item.key)"
                >
                  {{ item.label }}
                </el-button>
              </el-button-group>
              <el-radio-group v-if="effectiveView === 'MATRIX'" v-model="axis" size="small" @change="onAxisChange">
                <el-radio-button value="BIZ_DATE">业务日</el-radio-button>
                <el-radio-button value="ARRIVAL_DATE">到达日</el-radio-button>
              </el-radio-group>
              <el-button-group v-if="effectiveView === 'MATRIX'">
                <el-button
                  v-for="windowDays in WINDOWS"
                  :key="windowDays"
                  size="small"
                  :type="spanDays === windowDays ? 'primary' : ''"
                  @click="applyWindow(windowDays)"
                >
                  {{ windowDays }} 天
                </el-button>
              </el-button-group>
            </div>
          </div>
        </template>

        <div class="range-bar">
          <span class="faint note">区间</span>
          <el-date-picker
            v-model="fromInput"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            format="YYYY年MM月DD日"
            placeholder="起始日期"
            class="date-input"
            @change="onRangeChange"
          />
          <span class="faint">→</span>
          <el-date-picker
            v-model="toInput"
            type="date"
            size="small"
            value-format="YYYY-MM-DD"
            format="YYYY年MM月DD日"
            placeholder="结束日期"
            class="date-input"
            @change="onRangeChange"
          />
          <el-button v-if="effectiveView === 'MATRIX'" size="small" text @click="applyWindow(14)">回到 14 天</el-button>
          <el-button v-else size="small" text @click="applyMonth">回到本月</el-button>
          <span class="faint note">最大跨度 92 天；超出请分批查询，接口不截断</span>
        </div>

        <div class="timeline-split">
          <div v-if="effectiveView === 'MATRIX'" class="tl-scroll">
            <div class="tl-grid" :style="gridStyle">
              <div class="tl-corner">业务日</div>
              <div
                v-for="row in rows"
                :key="`date-${row.date}`"
                class="tl-date"
                :class="{ future: row.future }"
                :title="`${fmtDay(row.date)}${row.future ? '（未来：' + businessDayStartNote + '）' : ''}${isOverdue(row) ? ' · 应到未到' : ''}`"
                @click="openDrawer(row.date)"
              >
                {{ fmtDayCompact(row.date) }}
              </div>

              <div class="tl-row-label" title="到达量用字节，不用行数；重投不改 bytes">到达量</div>
              <div
                v-for="row in rows"
                :key="`bar-${row.date}`"
                class="tl-bar-cell"
                :title="barTitle(row)"
                @click="openDrawer(row.date)"
              >
                <div class="tl-bar" :style="{ height: barHeight(row) }"></div>
              </div>

              <template v-for="layer in LAYERS" :key="layer.key">
                <div class="tl-row-label" :title="`${layer.label} · ${layer.name}`">{{ layer.label }}</div>
                <div v-for="row in rows" :key="`${layer.key}-${row.date}`" class="tl-cell-wrap">
                  <button
                    type="button"
                    class="tl-cell"
                    :class="[
                      statusClass(row[layer.prop]?.status),
                      {
                        future: row.future,
                        stale: layer.key === 'LANDING' && row.landing?.stale
                      }
                    ]"
                    :title="cellTooltip(row, row[layer.prop])"
                    :aria-label="`${fmtDay(row.date)} ${layer.label} ${statusText(row[layer.prop]?.status)}`"
                    @click="openDrawer(row.date)"
                  >
                    {{ row.future ? '·' : statusGlyph(row[layer.prop]?.status) }}
                    <span
                      v-if="layer.key === 'LANDING' && isOverdue(row)"
                      class="dot-overdue"
                      title="应到未到"
                    ></span>
                    <span
                      v-if="layer.key === 'ODS' && Number(row.ods?.batches) > 1"
                      class="tri-batch"
                      title="重投：多个批次"
                    ></span>
                  </button>
                </div>
              </template>

              <div class="tl-row-label" title="运行记录只是旁证：一次运行可能写多天">RUN</div>
              <div
                v-for="row in rows"
                :key="`run-${row.date}`"
                class="tl-signal"
                :class="runClass(row)"
                :title="runTitle(row)"
              >
                {{ runGlyph(row) }}
              </div>

              <div class="tl-row-label" title="按 logical_date 归集；全表口径不并入任何一天">DQ</div>
              <div
                v-for="row in rows"
                :key="`dq-${row.date}`"
                class="tl-signal"
                :class="dqClass(row)"
                :title="dqTitle(row)"
              >
                {{ dqGlyph(row) }}
              </div>
            </div>
          </div>

          <div v-else class="month-wrap">
            <div class="month-head">
              <span class="month-title">{{ monthLabel }}</span>
              <span class="faint note">周一起算；格内数字是到达量与入湖量，颜色只表达状态</span>
            </div>
            <div class="month-weekdays">
              <span v-for="label in WEEKDAY_LABELS" :key="`wd-${label}`">{{ label }}</span>
            </div>
            <div v-for="(week, index) in calendarWeeks" :key="`week-${index}`" class="month-week">
              <button
                v-for="(cell, cellIndex) in week"
                :key="`cell-${index}-${cellIndex}`"
                type="button"
                class="month-cell"
                :class="[
                  cell ? statusClass(cell.status) : 'is-outside',
                  { future: cell && cell.future, stale: cell && cell.stale }
                ]"
                :title="cell ? monthCellTooltip(cell) : '不在本次查询窗口内'"
                :aria-label="cell ? `${fmtDay(cell.date)} ${statusText(cell.status)}` : '窗口外'"
                @click="cell && openDrawer(cell.date)"
              >
                <span class="mc-day">{{ cell ? Number(cell.date.slice(8)) : '' }}</span>
                <template v-if="cell">
                  <span v-if="cell.status === 'UNKNOWN'" class="mc-meta faint">未扫描</span>
                  <span v-else-if="cell.status === 'NO_DATA'" class="mc-meta faint">无数据</span>
                  <template v-else>
                    <span class="mc-meta">{{ fmtBytes(cell.arrivedBytes) }}</span>
                    <span v-if="Number(cell.ingestRows) > 0" class="mc-meta faint">
                      入湖 {{ fmtNum(cell.ingestRows) }}
                    </span>
                  </template>
                  <span v-if="cell.overdue" class="dot-overdue" title="应到未到"></span>
                  <span v-if="cell.runFailed" class="mc-badge mc-badge-run" title="该日有失败运行">✗</span>
                  <span v-if="cell.dqStatus === 'ERROR'" class="mc-badge mc-badge-dq" title="质量检查 ERROR">DQ</span>
                </template>
              </button>
            </div>
          </div>

          <aside class="panel">
            <div class="panel-head">区间状态</div>
            <div class="panel-row" :class="{ active: statusFilter === 'done' }" @click="setFilter('done')">
              <span>完成</span>
              <b>{{ rangeKpi.done ?? 0 }}</b>
              <span class="panel-bar"><i :style="{ width: `${percent(rangeKpi.done)}%` }"></i></span>
              <span class="faint">{{ percent(rangeKpi.done) }}%</span>
            </div>
            <div class="panel-row" :class="{ active: statusFilter === 'gap' }" @click="setFilter('gap')">
              <span>有缺口</span>
              <b>{{ gapCount }}</b>
              <span class="panel-bar warn"><i :style="{ width: `${percent(gapCount)}%` }"></i></span>
              <span class="faint">{{ percent(gapCount) }}%</span>
            </div>
            <div class="panel-row" :class="{ active: statusFilter === 'missing' }" @click="setFilter('missing')">
              <span>· 断链</span>
              <b>{{ rangeKpi.missing ?? 0 }}</b>
              <span class="panel-bar err"><i :style="{ width: `${percent(rangeKpi.missing)}%` }"></i></span>
              <span class="faint">{{ percent(rangeKpi.missing) }}%</span>
            </div>
            <div
              class="panel-row"
              :class="{ active: statusFilter === 'partial' }"
              title="残差 = 已处理过但层间没对齐，或有本日新到数据没处理完；点开某一天看具体原因"
              @click="setFilter('partial')"
            >
              <span>· 残差</span>
              <b>{{ rangeKpi.partial ?? 0 }}</b>
              <span class="panel-bar warn"><i :style="{ width: `${percent(rangeKpi.partial)}%` }"></i></span>
              <span class="faint">{{ percent(rangeKpi.partial) }}%</span>
            </div>
            <div class="panel-row" :class="{ active: statusFilter === 'nodata' }" @click="setFilter('nodata')">
              <span>无数据</span>
              <b>{{ rangeKpi.noData ?? 0 }}</b>
              <span class="panel-bar"><i :style="{ width: `${percent(rangeKpi.noData)}%` }"></i></span>
              <span class="faint">{{ percent(rangeKpi.noData) }}%</span>
            </div>
            <div class="panel-row" :class="{ active: statusFilter === 'unknown' }" @click="setFilter('unknown')">
              <span>未扫描/读不到</span>
              <b>{{ rangeKpi.unknown ?? 0 }}</b>
              <span class="panel-bar warn"><i :style="{ width: `${percent(rangeKpi.unknown)}%` }"></i></span>
              <span class="faint">{{ percent(rangeKpi.unknown) }}%</span>
            </div>

            <div class="panel-divider"></div>
            <div class="running-line">
              <span class="running-dot"></span>
              运行中 {{ kpi.running ?? 0 }}
              <span class="faint">来自服务状态库，不是湖表</span>
            </div>
            <div class="panel-divider"></div>
            <div class="panel-head">失败明细</div>
            <div v-if="!failedDays.length" class="faint note">区间内没有失败的运行记录</div>
            <button
              v-for="row in failedDays.slice(0, 6)"
              :key="`fail-${row.date}`"
              type="button"
              class="fail-item"
              :class="{ active: statusFilter === 'failed' }"
              @click="setFilter('failed')"
            >
              <span class="mono">{{ row.date }}</span>
              <span class="err-text">{{ fmtJobStatus(row.run?.lastStatus) }}</span>
              <span class="faint">{{ fmtMinute(row.run?.lastFinishedMs) }}</span>
            </button>
            <button v-if="failedDays.length" type="button" class="fail-more" @click="setFilter('failed')">
              查看全部 {{ failedDays.length }} 天
            </button>
          </aside>
        </div>

        <div class="legend">
          <span v-for="status in ['OK', 'PARTIAL', 'MISSING', 'NO_DATA']" :key="status" class="legend-item">
            <i class="swatch" :class="statusClass(status)"></i>
            {{ statusText(status) }}
          </span>
          <span class="legend-item"><i class="swatch is-unknown"></i>未扫描 / 读不到</span>
          <span class="legend-item">△ 重投</span>
          <span class="legend-item"><i class="dot-inline"></i>应到未到</span>
          <span class="legend-item">斜纹 = 未知</span>
          <span class="legend-item" :title="`业务日按 UTC 日切割：${businessDayWindowNote}。今天这一列在业务日起点前仍算「未来」——这段数据还没开始产生`">虚线框 = 未来</span>
          <span class="legend-item" :title="`服务端只发绝对时刻，页面统一换算成${displayZone.label}；业务日 / 分区仍是 UTC 日`">
            时间均为{{ displayZone.label }}
          </span>
        </div>
      </el-card>

      <el-card>
        <template #header>
          <div class="card-head">
            <div class="head-left">
              <span class="card-title">明细表</span>
              <el-tag size="small" effect="plain">{{ filteredRows.length }} / {{ rows.length }} 个业务日</el-tag>
              <el-tag v-if="statusFilter !== 'all'" size="small" type="primary" effect="light">
                筛选：{{ FILTER_LABEL[statusFilter] }}
              </el-tag>
            </div>
            <div class="extra">
              <span class="faint note">点击行打开抽屉：运行、DQ、入湖批次与回填命令</span>
              <el-button v-if="statusFilter !== 'all'" size="small" text @click="setFilter('all')">清除筛选</el-button>
            </div>
          </div>
        </template>

        <el-table
          :data="filteredRows"
          row-key="date"
          size="small"
          stripe
          style="width: 100%"
          empty-text="没有匹配的业务日"
          @row-click="openRow"
        >
          <el-table-column prop="date" label="数据日期" width="174" sortable>
            <template #default="{ row }">
              <div class="date-cell">
                <span class="date-main">
                  <span class="mono">{{ fmtDay(row.date) }}</span>
                  <el-tag v-if="row.future" size="small" type="info" effect="plain" class="inline-tag">未来</el-tag>
                  <span v-if="isOverdue(row)" class="overdue-dot" title="应到未到：到了期限仍不满足">●</span>
                </span>
                <span
                  v-if="row.sourceDt"
                  class="date-sub mono"
                  :class="{ 'mismatch-text': row.sourceDt !== row.date }"
                  :title="sourceDtTitle(row)"
                >
                  投递 {{ fmtDay(row.sourceDt) }}
                </span>
              </div>
            </template>
          </el-table-column>

          <el-table-column label="到达时间" width="238">
            <template #default="{ row }">
              <template v-if="row.landing?.arrivedMs !== null && row.landing?.arrivedMs !== undefined">
                <span class="mono" :title="arrivalTitle(row)">{{ fmtMinute(arrivalFirstMs(row)) }}</span>
                <el-tag
                  v-if="row.landing.arrivalBasis === 'FILE_MTIME'"
                  size="small"
                  type="info"
                  effect="plain"
                  class="inline-tag basis-tag"
                  title="没有 _SUCCESS，用文件 mtime 估算，仅供参考"
                >
                  参考
                </el-tag>
                <span v-if="row.landing.stale" class="stale-mark" title="库存过期：这是上一次扫描的结果">⚠</span>
                <div v-if="showedArrivalRows(row)" class="faint note mono arrival-sub" :title="arrivalTitle(row)">
                  共 {{ fmtNum(row.landing.rounds) }} 批 · 近 {{ fmtMinute(arrivalLastMs(row)) }}
                </div>
              </template>
              <span v-else-if="row.landing?.status === 'UNKNOWN'" class="faint">{{ landingReadFailed(row.landing) ? '读取失败' : '未扫描' }}</span>
              <span v-else class="faint">—</span>
            </template>
          </el-table-column>

          <el-table-column
            label="到达量"
            width="78"
            align="right"
            sortable
            :sort-method="(a, b) => Number(a.landing?.bytes || 0) - Number(b.landing?.bytes || 0)"
          >
            <template #default="{ row }">
              <span class="mono">{{ fmtBytes(row.landing?.bytes) }}</span>
            </template>
          </el-table-column>

          <el-table-column label="文件/批次" width="124">
            <template #default="{ row }">
              <span class="mono">{{ fmtNum(row.landing?.files) }}</span>
              <span class="faint"> 文件</span>
              <div class="mono batch-breakdown" :title="batchTitle(row)">
                <span class="faint">到达 </span>
                <b :class="{ 'warn-text': Number(row.landing?.rounds) > 1 }">{{
                  fmtNum(row.landing?.rounds ?? 0)
                }}</b>
                <span class="faint"> · 入湖 </span>
                <b :class="{ 'warn-text': Number(row.ods?.batches) > 1 }">{{ fmtNum(row.ods?.batches ?? 0) }}</b>
              </div>
            </template>
          </el-table-column>

          <el-table-column label="状态" width="136">
            <template #default="{ row }">
              <el-tag
                size="small"
                :type="statusType(row.overall)"
                effect="light"
                :class="{ 'tag-unknown': row.overall === 'UNKNOWN' }"
              >
                {{ row.statusLabel }}
              </el-tag>
              <span v-if="row.dq?.status === 'ERROR'" class="dq-dot" title="质量检查有 ERROR 失败">●</span>
            </template>
          </el-table-column>

          <el-table-column label="完成时间" width="170">
            <template #default="{ row }">
              <span
                v-if="row.doneMs"
                class="mono"
                :class="{ faint: row.doneBasis === 'LAST_WRITE' || row.doneBasis === 'EARLIEST_WRITE' }"
                :title="doneTitle(row)"
              >
                {{ fmtMinute(row.doneMs) }}
              </span>
              <span v-else class="faint">—</span>
            </template>
          </el-table-column>

          <el-table-column label="累计耗时" width="96" align="right" title="首次到达 → ADS 完成（ADS 缺失退回 DWD）">
            <template #default="{ row }">
              <span class="mono" :title="durationTitle(row)">{{
                row.durationMs !== null ? fmtDuration(row.durationMs) : '—'
              }}</span>
            </template>
          </el-table-column>

          <el-table-column label="操作" width="150">
            <template #default="{ row }">
              <div class="ops" @click.stop>
                <button type="button" class="op-link" @click="openDrawer(row.date)">详情</button>
                <button
                  type="button"
                  class="op-link"
                  title="复制回填命令（只复制文本，不在页面触发作业）"
                  @click="copyBackfill(row)"
                >
                  复制回填命令
                </button>
                <a
                  v-if="row.ods?.lastRunId"
                  class="op-link mono"
                  :href="runHref(row.ods.lastRunId)"
                  title="最近一次入湖运行日志"
                  @click.stop
                >
                  日志
                </a>
                <span v-else class="faint note" title="没有可跳转的入湖运行">日志</span>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </el-card>
    </template>

    <el-card class="alerts-card">
      <template #header>
        <div class="alerts-head">
          <div class="alerts-title">
            <span class="card-title">告警历史</span>
            <el-tag v-if="alertList" size="small" effect="light" type="danger">
              未确认 {{ alertList.counts?.open || 0 }}
            </el-tag>
            <el-tag v-if="alertList" size="small" effect="light" type="warning">
              已确认 {{ alertList.counts?.acked || 0 }}
            </el-tag>
            <el-tag v-if="alertList" size="small" effect="light" type="success">
              已消解 {{ alertList.counts?.resolved || 0 }}
            </el-tag>
            <span v-if="alertList" class="faint note">
              后台评估每 {{ alertList.evaluationSeconds }}s 一次{{ alertList.evaluateEnabled ? '' : '（当前已关闭）' }}
            </span>
          </div>
          <div class="alerts-ops">
            <el-button size="small" text :loading="alertsLoading" @click="loadAlerts">刷新</el-button>
            <el-button
              v-if="canBatch"
              size="small"
              text
              type="primary"
              :loading="alertEvaluating"
              :disabled="alertList && alertList.evaluateEnabled === false"
              @click="evaluateAlerts"
            >
              立即评估
            </el-button>
          </div>
        </div>
      </template>

      <el-alert
        v-for="(warning, index) in alertList?.warnings || []"
        :key="index"
        type="warning"
        :closable="false"
        show-icon
        :title="warning"
      />
      <ErrorNotice v-if="alertsError" :error="alertsError" title="告警历史读取失败" @retry="loadAlerts" />
      <el-empty
        v-else-if="!alertList?.alerts?.length"
        :description="alertsLoading ? '正在读取告警历史…' : '当前查询窗口内没有告警事件'"
      />
      <el-table v-else :data="alertList.alerts" size="small" class="alerts-table">
        <el-table-column label="业务日" width="104">
          <template #default="{ row }"><span class="mono faint">{{ row.logicalDate }}</span></template>
        </el-table-column>
        <el-table-column label="类型" width="104">
          <template #default="{ row }">
            <el-tag size="small" effect="light" :type="row.severity === 'CRITICAL' ? 'danger' : 'warning'">
              {{ alertTypeLabel(row.type) }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="层" width="84">
          <template #default="{ row }"><span class="mono faint">{{ row.layer || '—' }}</span></template>
        </el-table-column>
        <el-table-column label="状态" width="90">
          <template #default="{ row }">
            <el-tag size="small" effect="light" :type="alertStatusType(row.status)">
              {{ alertStatusLabel(row.status) }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="责任人" width="104">
          <template #default="{ row }"><span class="faint">{{ row.owner || '—' }}</span></template>
        </el-table-column>
        <el-table-column label="说明" min-width="240">
          <template #default="{ row }">
            <div>{{ row.message }}</div>
            <div v-if="row.detail" class="faint note">{{ row.detail }}</div>
          </template>
        </el-table-column>
        <el-table-column label="最近出现" width="104">
          <template #default="{ row }"><span class="faint">{{ fmtMinute(row.lastSeenMs) }}</span></template>
        </el-table-column>
        <el-table-column label="通知" width="96">
          <template #default="{ row }"><span class="faint">{{ row.notifyStatus || '—' }}</span></template>
        </el-table-column>
        <el-table-column label="操作" width="88">
          <template #default="{ row }">
            <el-button
              v-if="row.status === 'OPEN' && canBatch"
              size="small"
              text
              type="primary"
              :loading="ackingAlert === row.id"
              @click="ackAlert(row.id)"
            >
              确认
            </el-button>
            <span v-else class="faint note">{{ row.ackedBy ? `by ${row.ackedBy}` : '—' }}</span>
          </template>
        </el-table-column>
      </el-table>
    </el-card>

    <PipelineDayDrawer
      :open="drawerOpen"
      :title="drawerTitle"
      :loading="detailLoading"
      :error="detailError"
      :detail="detail"
      @close="closeDrawer()"
      @retry="reloadDetail"
    />
  </div>
</template>

<style scoped src="./pipeline/pipeline.css"></style>
