<script setup>
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { Loading } from '@element-plus/icons-vue'
import { api } from '@/api'
import {
  copyText,
  displayZone,
  fmtDay,
  fmtDayCompact,
  fmtDuration,
  fmtFailureClass,
  fmtJobStatus,
  fmtMinute,
  fmtMonth,
  statusTone,
  tagType,
  toIsoDate,
  todayDate
} from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'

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
const WINDOWS = [7, 14, 30, 92]
const FILTERS = ['all', 'done', 'gap', 'missing', 'partial', 'nodata', 'unknown', 'failed', 'overdue']
const FILTER_LABEL = {
  all: '全部',
  done: '已完成',
  gap: '有缺口',
  missing: '断链',
  partial: '有残差',
  nodata: '无数据',
  unknown: '未扫描/读不到',
  failed: '运行失败',
  overdue: '应到未到'
}
const STATUS_TEXT = {
  OK: '正常',
  PARTIAL: '有残差',
  MISSING: '断链',
  NO_DATA: '无数据',
  UNKNOWN: '未知'
}
/** P2：两种渲染。矩阵=运维向（哪一步坏了），月历=业务向（这天能不能用）；同一份 days[]，不同排版 */
const VIEWS = [
  { key: 'MATRIX', label: '矩阵', hint: '按天铺开四层阶段：看哪一步坏了' },
  { key: 'CALENDAR', label: '月历', hint: '按周对齐成月网格：看这天能不能用' }
]
const WEEKDAY_LABELS = ['一', '二', '三', '四', '五', '六', '日']
const LAYERS = [
  { key: 'LANDING', prop: 'landing', label: 'LANDING', name: '上游落地' },
  { key: 'ODS', prop: 'ods', label: 'ODS', name: 'bronze' },
  { key: 'DWD', prop: 'dwd', label: 'DWD', name: 'silver' },
  { key: 'ADS', prop: 'ads', label: 'ADS', name: 'gold' }
]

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
function overallStatus(day) {
  const states = (day.cells || []).map((cell) => cell.status)
  if (states.includes('MISSING')) return 'MISSING'
  if (states.includes('PARTIAL')) return 'PARTIAL'
  if (states.length && states.every((status) => status === 'OK')) return 'OK'
  if (states.length && states.every((status) => status === 'NO_DATA')) return 'NO_DATA'
  return 'UNKNOWN'
}

function statusLabel(day) {
  if (day.future) return '未来'
  const overall = overallStatus(day)
  if (overall === 'OK') return '完成'
  const cells = day.cells || []
  const last = [...cells].reverse().find((cell) => cell.status !== 'OK')
  if (!last) return '完成'
  const layer = LAYERS.find((item) => item.key === last.layer)?.label || last.layer
  if (last.layer === 'LANDING' && last.status === 'UNKNOWN') return '未扫描'
  switch (last.status) {
    case 'MISSING':
      return `${layer} 断链`
    case 'PARTIAL':
      return `${layer} 有残差`
    case 'UNKNOWN':
      return `${layer} 读不到`
    case 'NO_DATA':
      return `${layer} 无数据`
    default:
      return STATUS_TEXT[last.status] || last.status || '—'
  }
}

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

function writeBasisLabel(basis) {
  if (basis === 'FIRST_DONE') return '首次完成'
  if (basis === 'REWRITE') return '重写'
  if (basis === 'EARLIEST_WRITE') return '最早留存写入'
  if (basis === 'LAST_WRITE') return '最近写入'
  return '—'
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
  if (row.doneBasis === 'FIRST_DONE') {
    return '到达 → 首次完成。这是真实的端到端延迟；作业耗时在「运行记录」里按 run 给'
  }
  if (row.doneBasis === 'EARLIEST_WRITE') {
    return '到达 → 最早留存写入（由 silver 旧行 min(updated_at) 推断，弱于首次完成记账）；作业耗时在「运行记录」里按 run 给'
  }
  return '到达 → 最近写入。含后来重算的时间，不是这一次作业的耗时；作业耗时在「运行记录」里按 run 给'
}

const LATENCY_BASIS_META = {
  FIRST_DONE: { tag: '真实延迟', type: 'success', hint: '首次到达 → 首次写入完成' },
  EARLIEST_WRITE: { tag: '推断', type: 'warning', hint: '无首次完成记录，按最早留存写入估算' },
  LAST_WRITE: { tag: '含重算', type: 'warning', hint: '无首次完成记录，按最近写入估算，含后来重算时间' }
}

/** 端到端延迟展示：每层带上口径标签，并解释为什么算不出来（而不是只给一个横线或裸秒数） */
const latencyItems = computed(() => {
  const current = detail.value
  if (!current) return []
  const cells = current.cells || []
  const cellOf = (layer) => cells.find((cell) => cell.layer === layer) || null
  const landingCell = cellOf('LANDING')
  const landedMs = landingCell?.firstTimeMs ?? landingCell?.arrivedMs ?? null
  const items = [
    { layer: 'DWD', label: '到达 → DWD 写入', value: current.latency?.arriveToDwdMs ?? null },
    { layer: 'ADS', label: '到达 → ADS 写入', value: current.latency?.arriveToAdsMs ?? null }
  ]
  return items.map((item) => {
    const cell = cellOf(item.layer)
    const meta = LATENCY_BASIS_META[cell?.lastWriteBasis] || {
      tag: '不可算',
      type: 'info',
      hint: '缺少到达或写入时间'
    }
    if (item.value === null || item.value === undefined) {
      const doneMs = cell?.lastUpdatedMs ?? null
      const hint = landedMs !== null && doneMs !== null && doneMs < landedMs
        ? '写入早于首次到达（更早一轮处理），不显示负延迟'
        : '缺少首次到达或该层写入时间，暂时算不出'
      return { ...item, tag: '不可算', tagType: 'info', hint }
    }
    return { ...item, tag: meta.tag, tagType: meta.type, hint: meta.hint }
  })
})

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
/** 抽屉四层数据以单日详情为准：详情每次现查，不能和 120s 缓存的矩阵行混用 */
const detailCells = computed(() => detail.value?.cells || [])
const detailLanding = computed(
  () => detailCells.value.find((cell) => cell.layer === 'LANDING') || {}
)
const detailWarnings = computed(() => detail.value?.warnings || [])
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

function statusText(status) {
  return STATUS_TEXT[status] || status || '—'
}

function statusType(status) {
  switch (status) {
    case 'OK':
      return 'success'
    case 'PARTIAL':
      return 'warning'
    case 'MISSING':
      return 'danger'
    default:
      return 'info'
  }
}

function statusClass(status) {
  return `is-${String(status || 'UNKNOWN').toLowerCase().replace('_', '')}`
}

function statusGlyph(status) {
  switch (status) {
    case 'OK':
      return '✓'
    case 'PARTIAL':
      return '△'
    case 'MISSING':
      return '✕'
    case 'NO_DATA':
      return '·'
    default:
      return '?'
  }
}

function layerName(key) {
  return LAYERS.find((item) => item.key === key)?.name || key
}

function fmtNum(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number.toLocaleString('zh-CN')
}

function fmtBytes(value) {
  if (value === null || value === undefined || value === '') return '—'
  let number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  if (number === 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let index = 0
  while (number >= 1024 && index < units.length - 1) {
    number /= 1024
    index += 1
  }
  const digits = index === 0 ? 0 : number >= 100 ? 0 : 1
  return `${number.toFixed(digits)} ${units[index]}`
}

function fmtMoney(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
}

function fmtSigned(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number > 0 ? `+${fmtNum(number)}` : fmtNum(number)
}

function fmtSignedMoney(value) {
  if (value === null || value === undefined || value === '') return '—'
  const number = Number(value)
  if (!Number.isFinite(number)) return String(value)
  return number > 0 ? `+${fmtMoney(number)}` : fmtMoney(number)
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
      lines.push(`入湖 ${fmtNum(cell.ingestRows)} 行 / ${fmtNum(cell.batches)} 批`)
      // 批次属于入湖账；业务日口径来自对账，两者可以只有一个有值（§4.7）
      if (cell.bizRows === null || cell.bizRows === undefined) {
        lines.push('业务日口径这次没读到（对账查询失败或请求被取消），不是 0 行')
      } else {
        lines.push(`业务日事件 ${fmtNum(cell.bizRows)} 行 · ${fmtNum(cell.distinctOrders)} 个订单`)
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
      lines.push(`gold 行数 ${fmtNum(cell.rows)} · 订单 ${fmtNum(cell.orderCnt)} · GMV ${fmtMoney(cell.gmv)}`)
      lines.push(
        `${writeBasisLabel(cell.lastWriteBasis)} ${fmtMinute(cell.lastUpdatedMs)}`
      )
      break
    default:
      break
  }
  if (isOverdue(row) && cell.layer === 'LANDING') lines.push('应到未到：超过了到达期限仍不满足')
  if (cell.layer === 'ODS' && Number(cell.batches) > 1) lines.push('重投：同一投递日出现多个批次')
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
  if (cell.future) lines.push(`未来日期：业务日还没开始（${businessDayStartNote.value}），没有数据属于正常`)
  lines.push('点击查看当日明细')
  return lines.join('\n')
}

function cellSummary(cell) {
  if (!cell) return '—'
  switch (cell.layer) {
    case 'LANDING':
      if (cell.files === null || cell.files === undefined) return '没有库存行（未扫描）'
      return `${fmtNum(cell.files)} 文件 · ${fmtBytes(cell.bytes)}${cell.ready === false ? ' · 未就绪' : ''}${
        cell.reason ? ` · ${cell.reason}` : ''
      }`
    case 'ODS':
      if (cell.ingestRows === null && cell.bizRows === null) return '—'
      if (cell.bizRows === null || cell.bizRows === undefined) {
        return `入湖 ${fmtNum(cell.ingestRows)} 行（${fmtNum(cell.batches)} 批） · 业务日口径未取到`
      }
      return `入湖 ${fmtNum(cell.ingestRows)} 行（${fmtNum(cell.batches)} 批） · 业务日 ${fmtNum(
        cell.bizRows
      )} 行 · ${fmtNum(cell.distinctOrders)} 单`
    case 'DWD':
      return `${fmtNum(cell.rows)} 行`
    case 'ADS':
      return `${fmtNum(cell.rows)} 行 · ${fmtNum(cell.orderCnt)} 单 · GMV ${fmtMoney(cell.gmv)}`
    default:
      return '—'
  }
}

/** 业务日 / `dt` 是 UTC 日标签，把时刻归到 UTC 日的零点，用来算「D+n」 */
function utcDayStart(ms) {
  const date = new Date(Number(ms))
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate())
}

/** 天级跨度：`2d 23h`；不看符号，正负由调用方决定措辞 */
function fmtLag(ms) {
  const minutes = Math.round(Math.abs(Number(ms)) / 60000)
  const days = Math.floor(minutes / 1440)
  const hours = Math.floor((minutes % 1440) / 60)
  const mins = minutes % 60
  if (days > 0) return `${days}d ${hours}h`
  if (hours > 0) return `${hours}h ${mins}m`
  return `${mins}m`
}

/**
 * 时间列：每层只给一个「这一层的这一天是什么时候的事」，并且把口径写出来。
 *
 * 四个层的时刻天然不是一件事（到达 / 入湖 / 落库），同列横向比较没有意义；
 * 但把口径写在数字前面，至少不会把「最近重写」读成「这天跑完」。
 */
function cellTime(cell) {
  if (!cell) return '—'
  if (cell.layer === 'LANDING') {
    if (cell.arrivedMs === null || cell.arrivedMs === undefined) return '未见文件'
    // 次数是这一列真正要回答的事：同一天被重投过几批，比"最后一次是什么时候"重要
    // 单位用「批」不用「次」：这里的数按 arrived_ms 去重，同一批被扫多次只算一批
    return cell.rounds > 1 ? `到达 ×${cell.rounds} 批` : '到达'
  }
  if (cell.layer === 'ODS') {
    if (cell.lastIngestMs === null || cell.lastIngestMs === undefined) return '未入湖'
    return cell.rounds > 1 ? `入湖 ×${cell.rounds} 批` : '入湖'
  }
  // 本列口径是「次数 · 首末 · 相对到达」：第一行只给次数，口径（首次完成 / 推断 / 最近写入）
  // 放 tooltip 与图例，不能挤占第一行——那会让同列四层没法横向读。
  if (cell.rounds > 1) return `写入 ×${cell.rounds} 次`
  return '写入'
}

/** 时间列第一行对 DWD/ADS 的口径说明（挂在 title 上，不占正文）。 */
function cellTimeTitle(cell) {
  if (!cell || (cell.layer !== 'DWD' && cell.layer !== 'ADS')) return ''
  if (cell.lastWriteBasis === 'FIRST_DONE') {
    return cell.layer === 'DWD'
      ? `DWD 有首次完成记账（ops.layer_writes）：完成时刻 ${fmtMinute(cell.lastUpdatedMs)}；`
        + '首末列取 silver 留存写入与账本事件的最早/最近时刻（MERGE 保留没被更新过的旧行，首可能早于完成）；'
        + '×N 次是可观测到的写入时刻数（账本事件 + 留存的不同 updated_at，取并集去重），只是下限'
      : `ADS 有首次完成记账（ops.layer_writes）：首 = 首次完成，近 = 最近一次写入；`
        + '×N 是可观测到的写入时刻数（账本事件 + 最近覆盖写，取并集去重），'
        + 'gold 是 INSERT OVERWRITE，中间次数只能靠账本补齐，N 仍是下限'
  }
  if (cell.lastWriteBasis === 'EARLIEST_WRITE') {
    return `${cell.layer} 无首次完成记账：首由 silver 留存旧行的 min(updated_at) 与账本里最早的写入事件推断，弱于首次完成记账；`
      + `×N 次是可观测到的写入时刻数下限`
  }
  if (cell.lastWriteBasis === 'LAST_WRITE') {
    return `${cell.layer} 无首次完成记账：ADS 是 INSERT OVERWRITE 覆盖写，只剩 max(updated_at)（以及账本里若有的事件），按可见时刻数次`
  }
  return ''
}

/**
 * 时间列的第二行：首次与最近两个时刻。
 *
 * <p>只列一个时刻会把"多次到达、多次处理"抹平：12-04 的 bronze 入了 4 批，最早与最晚
 * 相差三天多，只显示最后一次就会读成"这批数据是那天才来的"。首次与最近都列出来，
 * 重投和重算才看得见；两者相同（只到过一次、只写过一次）时只写一个，不啰嗦。</p>
 */
function cellTimeRange(cell) {
  if (!cell) return ''
  const first = cell.firstTimeMs ?? null
  const last =
    cell.lastTimeMs ??
    (cell.layer === 'LANDING'
      ? cell.arrivedMs
      : cell.layer === 'ODS'
        ? cell.lastIngestMs
        : cell.lastUpdatedMs) ??
    null
  if (first !== null && last !== null && Number(first) !== Number(last)) {
    return `首 ${fmtMinute(first)} · 近 ${fmtMinute(last)}`
  }
  const single = first ?? last
  return single === null || single === undefined ? '' : fmtMinute(single)
}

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

function runHref(runId) {
  return `#/jobs?run=${encodeURIComponent(runId || '')}`
}

function runGlyph(row) {
  if (!row.run || !row.run.count) return '·'
  return row.run.failed ? '✗' : '✓'
}

function runClass(row) {
  if (!row.run || !row.run.count) return 'sig-none'
  return row.run.failed ? 'sig-err' : 'sig-ok'
}

function runTitle(row) {
  if (!row.run || !row.run.count) return `${fmtDay(row.date)}：没有运行记录`
  return `${fmtDay(row.date)}：${row.run.count} 次运行，最后一次 ${fmtJobStatus(row.run.lastStatus)}（${fmtMinute(
    row.run.lastFinishedMs
  )}）${row.run.failed ? '，有失败' : ''}`
}

function dqGlyph(row) {
  switch (row.dq?.status) {
    case 'PASS':
      return '✓'
    case 'WARN':
      return '!'
    case 'ERROR':
      return '✗'
    default:
      return '·'
  }
}

function dqClass(row) {
  switch (row.dq?.status) {
    case 'PASS':
      return 'sig-ok'
    case 'WARN':
      return 'sig-warn'
    case 'ERROR':
      return 'sig-err'
    default:
      return 'sig-none'
  }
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
 * 下面三个都是**纯日期标签**的加减（`YYYY-MM-DD` 当坐标轴用，不涉及时刻），
 * 所以统一用 `Z` 锚点 + UTC getter 做算术：与展示时区无关，也不会被浏览器的夏令时带偏。
 */
function isoDate(date) {
  return date.toISOString().slice(0, 10)
}

function dayOffset(iso, days) {
  return isoDate(new Date(new Date(`${iso}T00:00:00Z`).getTime() + days * 86400000))
}

/** 某一天所在的整月：月历的缺省窗口就是它 */
function monthBounds(iso) {
  const day = new Date(`${iso}T00:00:00Z`)
  const first = new Date(Date.UTC(day.getUTCFullYear(), day.getUTCMonth(), 1))
  const last = new Date(Date.UTC(day.getUTCFullYear(), day.getUTCMonth() + 1, 0))
  return { from: isoDate(first), to: isoDate(last) }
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

function reloadDetail() {
  if (drawerDate.value) loadDetail(drawerDate.value)
}

function extractCommand(text) {
  const lines = String(text || '')
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
  return [...lines].reverse().find((line) => line.startsWith('bin/')) || ''
}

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

function reconciliationItems() {
  // 抽屉一律读单日详情（每次现查、D+7 对账窗口）；`reconciliation` 只是早期响应名的兜底。
  // 服务端在这一天没有对账口径时给 null，所以「没有数字」与「残差为 0」在这里是两种不同的显示。
  const value = detail.value?.reconcile ?? detail.value?.reconciliation
  if (!value) return []
  const dwdCell = detailCells.value.find((cell) => cell.layer === 'DWD') || {}
  const adsCell = detailCells.value.find((cell) => cell.layer === 'ADS') || {}
  const dwdRows = Number(dwdCell.rows ?? 0)
  const adsRows = Number(adsCell.rows ?? 0)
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
      hint: '本日有事件，但该订单的最新事件在别日；正常 upsert 行为'
    },
    { key: 'cancelled', label: '取消', value: fmtNum(value.cancelled), tone: 'muted', hint: 'silver 中 CANCELLED 行数' },
    {
      key: 'lateMissing',
      label: '迟到未处理',
      value: fmtNum(value.lateMissing),
      tone: 'muted',
      hint: '到得比上次处理晚；宽限期内只做灰标记'
    },
    {
      key: 'staleMissing',
      label: '该处理却没处理',
      value: fmtNum(value.staleMissing),
      tone: Number(value.staleMissing) > 0 ? 'err' : '',
      hint: '唯一要动手的数字：事件在上次处理之前就到了，但 silver 没有这一天'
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
            <span class="faint"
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
            <span v-if="statusRow.durationMs !== null">{{ fmtDuration(statusRow.durationMs) }}</span>
          </div>
          <div class="status-right">
            <el-tag v-if="scanKpi.stale" size="small" type="warning" effect="light">库存过期</el-tag>
            <!-- 作用域是本窗口，不是全表：查很久以前的区间时那批库存可能已被 retention 清掉，
                 显示「未扫描」是诚实的，不代表扫描没跑过（§6.1） -->
            <span class="faint"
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
            <div class="panel-row" :class="{ active: statusFilter === 'partial' }" @click="setFilter('partial')">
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
              <span v-else-if="row.landing?.status === 'UNKNOWN'" class="faint">未扫描</span>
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

          <el-table-column label="状态" width="106">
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

          <el-table-column label="耗时" width="80" align="right">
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

    <el-drawer
      :model-value="drawerOpen"
      :title="drawerTitle"
      size="680px"
      destroy-on-close
      @close="closeDrawer()"
    >
      <div v-if="detailLoading" class="state-box">
        <el-icon class="is-loading loading-icon"><Loading /></el-icon>
        <span class="faint note">正在读取单日详情…</span>
      </div>

      <ErrorNotice v-else-if="detailError" :error="detailError" title="单日详情读取失败" @retry="reloadDetail" />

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
            <template #default="{ row }"><span class="mono">{{ cellSummary(row) }}</span></template>
          </el-table-column>
          <el-table-column label="时间（次数 · 首末 · 相对到达）" width="330">
            <template #default="{ row }">
              <div class="mono" :title="cellTimeTitle(row)">{{ cellTime(row) }}</div>
              <div class="faint note mono">{{ cellTimeRange(row) }}</div>
              <div class="faint note">{{ cellTimeNote(row) }}</div>
            </template>
          </el-table-column>
        </el-table>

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
          灰=正常现象（迟到、搬日、重复事件）；红=要动手：`staleMissing` 与恒等式 1/2 残差。对账窗口右边界多取一天（覆盖到 to+1 那天：右端是排他上界 `to+2`）。
        </div>

        <div class="section-title">端到端延迟</div>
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
          端到端延迟 = 首次到达 → 首次写入完成，看的是数据落地后多久能被下游查到，不是作业运行耗时（作业耗时看下方「当日运行」）。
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
              <div class="faint note mono">首 {{ fmtMinute(row.firstCheckedMs) }} · 近 {{ fmtMinute(row.lastCheckedMs) }}</div>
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

        <div class="section-title">入湖记录（ODS · 每次 ingest 一批）</div>
        <el-table v-if="detail.bronzeBatches?.length" :data="detail.bronzeBatches" size="small" style="width: 100%">
          <el-table-column label="运行" min-width="200">
            <template #default="{ row }">
              <a class="run-link mono" :href="runHref(row.runId)">{{ row.runId }}</a>
            </template>
          </el-table-column>
          <el-table-column label="行数" width="100" align="right">
            <template #default="{ row }"><span class="mono">{{ fmtNum(row.rows) }}</span></template>
          </el-table-column>
          <el-table-column label="入湖时刻" width="170">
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
  </div>
</template>

<style scoped>
.pipeline {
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
  flex-wrap: wrap;
}

.card-title {
  font-size: 13px;
  font-weight: 600;
}

.note {
  font-size: 11.5px;
}

.status-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.status-main {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  font-size: 12.5px;
}

.status-main b {
  font-weight: 600;
}

.status-right {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  font-size: 11.5px;
}

.status-sub {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-top: 8px;
  font-size: 11.5px;
}

.sep {
  width: 1px;
  height: 14px;
  background: var(--border);
  display: inline-block;
}

.kpi-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 12px;
}

.kpi {
  text-align: left;
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 12px 14px;
  color: inherit;
  font: inherit;
  cursor: pointer;
  display: grid;
  gap: 6px;
  transition: border-color 0.15s ease;
}

.kpi:hover {
  border-color: #2f3a4b;
}

.kpi.active {
  border-color: var(--accent);
  box-shadow: 0 0 0 1px var(--accent-weak);
}

.kpi-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  font-size: 12px;
  color: var(--muted);
}

.kpi-value {
  font-family: var(--mono);
  font-size: 24px;
  font-weight: 600;
  line-height: 1.2;
}

.kpi-danger .kpi-value {
  color: var(--err);
}

.kpi-sub {
  display: flex;
  flex-direction: column;
  gap: 2px;
  font-size: 11.5px;
  color: var(--faint);
}

.scope {
  font-size: 10.5px;
  color: var(--faint);
  border: 1px solid var(--border-soft);
  border-radius: 999px;
  padding: 0 6px;
  line-height: 16px;
  white-space: nowrap;
}

.delta-up {
  color: var(--ok);
}

.delta-down {
  color: var(--warn);
}

.delta-flat {
  color: var(--faint);
}

.range-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 12px;
}

.date-input {
  width: 138px;
}

.timeline-split {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 248px;
  gap: 14px;
  align-items: start;
}

.tl-scroll {
  overflow-x: auto;
  overflow-y: hidden;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
}

.tl-grid {
  display: grid;
  align-items: stretch;
  min-width: max-content;
}

.tl-corner,
.tl-row-label {
  position: sticky;
  left: 0;
  z-index: 2;
  background: var(--panel);
  border-right: 1px solid var(--border-soft);
  border-bottom: 1px solid var(--border-soft);
  color: var(--faint);
  font-size: 11px;
  display: flex;
  align-items: center;
  padding: 0 8px;
  height: 28px;
}

.tl-corner {
  height: 28px;
}

.tl-date {
  height: 28px;
  line-height: 28px;
  text-align: center;
  font-family: var(--mono);
  font-size: 10px;
  letter-spacing: 0;
  padding: 0 1px;
  color: var(--faint);
  border-bottom: 1px solid var(--border-soft);
  cursor: pointer;
  white-space: nowrap;
  overflow: hidden;
}

.tl-date:hover {
  color: var(--text);
}

.tl-date.future {
  opacity: 0.5;
}

.tl-bar-cell {
  height: 44px;
  display: flex;
  align-items: flex-end;
  justify-content: center;
  border-bottom: 1px solid var(--border-soft);
  padding: 2px;
  cursor: pointer;
}

.tl-bar-cell:hover {
  background: rgba(90, 162, 240, 0.06);
}

.tl-bar {
  width: 72%;
  background: linear-gradient(180deg, var(--accent), #2f6dab);
  border-radius: 2px 2px 0 0;
  transition: height 0.2s ease;
}

.tl-cell-wrap {
  display: flex;
  align-items: center;
  justify-content: center;
  border-bottom: 1px solid var(--border-soft);
  min-height: 30px;
}

.tl-cell {
  position: relative;
  width: 22px;
  height: 22px;
  border-radius: 5px;
  border: 1px solid transparent;
  display: grid;
  place-items: center;
  padding: 0;
  font: 11px/1 var(--mono);
  cursor: pointer;
}

.tl-cell:hover {
  filter: brightness(1.18);
}

.tl-cell.is-ok {
  background: var(--ok);
  color: #062016;
}

.tl-cell.is-partial {
  background: var(--warn);
  color: #231a06;
}

.tl-cell.is-missing {
  background: var(--err);
  color: #2a0707;
}

.tl-cell.is-nodata {
  background: #333d4d;
  color: var(--muted);
}

.tl-cell.is-unknown {
  background: repeating-linear-gradient(45deg, #2b3442, #2b3442 3px, #1d2531 3px, #1d2531 6px);
  color: #a9b3c1;
}

.tl-cell.future {
  outline: 1px dashed var(--faint);
}

.tl-cell.stale {
  opacity: 0.48;
}

.dot-overdue {
  position: absolute;
  top: -3px;
  right: -3px;
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--err);
  border: 1px solid var(--panel);
}

.tri-batch {
  position: absolute;
  right: -1px;
  bottom: -1px;
  width: 0;
  height: 0;
  border-left: 5px solid transparent;
  border-bottom: 5px solid var(--accent);
}

.tl-signal {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 26px;
  border-bottom: 1px solid var(--border-soft);
  font-family: var(--mono);
  font-size: 11px;
}

.sig-ok {
  color: var(--ok);
}

.sig-warn {
  color: var(--warn);
}

.sig-err {
  color: var(--err);
}

.sig-none {
  color: var(--faint);
}

.panel {
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  padding: 10px;
  display: grid;
  gap: 8px;
  background: var(--panel-2);
}

.panel-head {
  font-size: 12px;
  font-weight: 600;
}

.panel-row {
  display: grid;
  grid-template-columns: 1fr auto 52px auto;
  align-items: center;
  gap: 6px;
  padding: 3px 6px;
  border-radius: 6px;
  font-size: 12px;
  cursor: pointer;
}

.panel-row:hover {
  background: rgba(90, 162, 240, 0.08);
}

.panel-row.active {
  background: var(--accent-weak);
}

.panel-row b {
  font-family: var(--mono);
}

.panel-bar {
  height: 4px;
  background: var(--border);
  border-radius: 2px;
  overflow: hidden;
}

.panel-bar i {
  display: block;
  height: 100%;
  background: var(--accent);
}

.panel-bar.warn i {
  background: var(--warn);
}

.panel-bar.err i {
  background: var(--err);
}

.panel-divider {
  height: 1px;
  background: var(--border-soft);
  margin: 2px 0;
}

.running-line {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  flex-wrap: wrap;
}

.running-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--warn);
  display: inline-block;
}

.fail-item {
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 0 6px;
  text-align: left;
  border: 1px solid transparent;
  background: transparent;
  color: inherit;
  font: inherit;
  font-size: 11.5px;
  padding: 3px 6px;
  border-radius: 6px;
  cursor: pointer;
}

.fail-item:hover,
.fail-item.active {
  background: rgba(255, 111, 111, 0.08);
  border-color: rgba(255, 111, 111, 0.25);
}

.fail-item .faint {
  grid-column: 1 / -1;
}

.fail-more {
  text-align: left;
  background: transparent;
  border: none;
  color: var(--accent);
  font: inherit;
  font-size: 11.5px;
  padding: 0 6px;
  cursor: pointer;
}

.fail-more:hover {
  text-decoration: underline;
}

.legend {
  display: flex;
  align-items: center;
  gap: 10px 14px;
  flex-wrap: wrap;
  margin-top: 10px;
  font-size: 11px;
  color: var(--faint);
}

.legend-item {
  display: inline-flex;
  align-items: center;
  gap: 5px;
}

.swatch {
  width: 10px;
  height: 10px;
  border-radius: 2px;
  display: inline-block;
}

.swatch.is-ok {
  background: var(--ok);
}

.swatch.is-partial {
  background: var(--warn);
}

.swatch.is-missing {
  background: var(--err);
}

.swatch.is-nodata {
  background: #333d4d;
}

.swatch.is-unknown {
  background: repeating-linear-gradient(45deg, #2b3442, #2b3442 3px, #1d2531 3px, #1d2531 6px);
}

.dot-inline {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--err);
  display: inline-block;
}

.inline-tag {
  margin-left: 5px;
  vertical-align: 1px;
}

.basis-tag {
  padding: 0 3px;
  height: 16px;
  line-height: 16px;
  font-size: 10px;
}

.date-cell {
  position: relative;
  display: inline-flex;
  flex-direction: column;
  align-items: flex-start;
  white-space: nowrap;
  line-height: 1.35;
}

.date-main {
  position: relative;
  display: inline-block;
}

.date-sub {
  font-size: 10.5px;
  line-height: 1.25;
  color: var(--faint);
}

.date-sub.mismatch-text {
  color: var(--warn);
}

.overdue-dot {
  position: absolute;
  top: -1px;
  right: -7px;
  color: var(--err);
  font-size: 10px;
}

.stale-mark {
  margin-left: 4px;
  color: var(--warn);
  font-size: 11px;
}

.arrival-sub {
  line-height: 1.35;
  white-space: nowrap;
}

.unattributed-block {
  margin-top: 8px;
}

.batch-breakdown {
  margin-top: 2px;
  font-size: 11px;
  line-height: 1.35;
  white-space: nowrap;
}

.batch-mark {
  color: var(--accent);
  margin-left: 3px;
}

.dq-dot {
  color: var(--err);
  margin-left: 4px;
  font-size: 10px;
}

.tag-unknown {
  background: repeating-linear-gradient(45deg, #2b3442, #2b3442 3px, #1d2531 3px, #1d2531 6px) !important;
  color: #c9d2df !important;
  border-color: #394556 !important;
}

.ops {
  display: flex;
  align-items: center;
  gap: 5px;
  flex-wrap: nowrap;
}

.op-link {
  padding: 0;
  border: none;
  background: transparent;
  color: var(--accent);
  font: inherit;
  font-size: 11px;
  line-height: 1.6;
  text-decoration: none;
  cursor: pointer;
  white-space: nowrap;
}

.op-link:hover {
  text-decoration: underline;
}

.run-link {
  color: var(--accent);
  text-decoration: none;
}

.run-link:hover {
  text-decoration: underline;
}

.warn-line {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
  font-size: 12px;
  line-height: 1.7;
}

.overdue-dates {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  margin-top: 4px;
}

.date-chip {
  border: 1px solid var(--err);
  background: transparent;
  color: var(--err);
  border-radius: 999px;
  padding: 0 8px;
  line-height: 18px;
  font: 11.5px var(--mono);
  cursor: pointer;
}

.date-chip:hover {
  background: rgba(255, 111, 111, 0.12);
}

.overdue-note {
  font-size: 11.5px;
  color: var(--muted);
}

.state-box {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 26px 8px;
}

.loading-icon {
  font-size: 18px;
  color: var(--accent);
}

.drawer-top {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 10px;
}

.section-title {
  margin: 14px 0 6px;
  font-size: 12px;
  font-weight: 600;
}

.recon-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
}

.recon-item {
  display: grid;
  gap: 2px;
  padding: 8px 10px;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: var(--panel-2);
}

.recon-item span {
  font-size: 11px;
}

.recon-item b {
  font-family: var(--mono);
  font-size: 15px;
}

.tone-err {
  color: var(--err);
}

.tone-muted {
  color: var(--muted);
}

.recon-note {
  margin-top: 6px;
}

.time-legend {
  margin-top: 8px;
  line-height: 1.55;
}

.latency-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
}

.latency-card {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 10px 12px;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: var(--panel-2);
}

.latency-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12px;
}

.latency-value {
  font-family: var(--mono);
  font-size: 16px;
}

.latency-hint {
  font-size: 11px;
  line-height: 1.5;
}

.latency-note {
  margin-top: 6px;
  line-height: 1.55;
}

.next-action {
  display: flex;
  align-items: flex-start;
  gap: 10px;
}

.next-action pre {
  flex: 1;
  margin: 0;
  padding: 10px 12px;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: var(--panel-2);
  font: 12px/1.6 var(--mono);
  color: var(--text);
  white-space: pre-wrap;
  word-break: break-word;
}

.drawer-note {
  margin-top: 14px;
  line-height: 1.7;
}

:deep(.el-table th .cell) {
  white-space: nowrap;
}

.evidence {
  display: inline-block;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  vertical-align: bottom;
}

@media (max-width: 1120px) {
  .timeline-split {
    grid-template-columns: 1fr;
  }

  .kpi-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .recon-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 680px) {
  .kpi-grid {
    grid-template-columns: 1fr;
  }

  .recon-grid {
    grid-template-columns: 1fr;
  }
}

/* ---------------- 月历（P2 的第二种渲染） ---------------- */
.month-wrap {
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  padding: 10px 12px 12px;
  display: grid;
  gap: 6px;
  align-content: start;
}

.month-head {
  display: flex;
  align-items: baseline;
  gap: 10px;
  flex-wrap: wrap;
}

.month-title {
  font-family: var(--mono);
  font-size: 12.5px;
}

.month-weekdays,
.month-week {
  display: grid;
  grid-template-columns: repeat(7, minmax(0, 1fr));
  gap: 6px;
}

.month-weekdays span {
  font-size: 11px;
  color: var(--faint);
  text-align: center;
}

.month-cell {
  position: relative;
  min-height: 62px;
  display: grid;
  align-content: start;
  gap: 1px;
  padding: 5px 6px;
  border-radius: 6px;
  border: 1px solid var(--border-soft);
  background: var(--panel-2);
  color: var(--text);
  font: 11px/1.3 var(--mono);
  text-align: left;
  cursor: pointer;
  transition: filter 0.15s ease;
}

.month-cell:hover {
  filter: brightness(1.22);
}

/* 窗口外的格子：这次查询没覆盖，不是「无数据」——留虚框空位，不画状态色 */
.month-cell.is-outside {
  background: transparent;
  border-style: dashed;
  cursor: default;
}

.month-cell:disabled {
  cursor: default;
}

.month-cell.future {
  outline: 1px dashed var(--faint);
  outline-offset: -1px;
}

.month-cell.stale {
  opacity: 0.5;
}

/* 颜色只表达状态，不表达数量：数量在格内文字里 */
.month-cell.is-ok {
  border-left: 3px solid var(--ok);
  background: rgba(61, 220, 151, 0.09);
}

.month-cell.is-partial {
  border-left: 3px solid var(--warn);
  background: rgba(240, 183, 76, 0.1);
}

.month-cell.is-missing {
  border-left: 3px solid var(--err);
  background: rgba(255, 111, 111, 0.1);
}

.month-cell.is-nodata {
  border-left: 3px solid #333d4d;
}

.month-cell.is-unknown {
  border-left: 3px solid #2b3442;
  background: repeating-linear-gradient(45deg, #1a2230, #1a2230 4px, #151c26 4px, #151c26 8px);
}

.mc-day {
  font-size: 11.5px;
}

.mc-meta {
  font-size: 10.5px;
  color: var(--muted);
}

.mc-badge {
  position: absolute;
  top: 4px;
  right: 4px;
  padding: 0 3px;
  border-radius: 3px;
  font-size: 9px;
  line-height: 12px;
}

.mc-badge-run {
  background: rgba(255, 111, 111, 0.2);
  color: var(--err);
}

.mc-badge-dq {
  top: 19px;
  background: rgba(240, 183, 76, 0.2);
  color: var(--warn);
}
</style>
