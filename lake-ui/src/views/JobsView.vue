<script setup>
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { ElMessageBox } from 'element-plus/es/components/message-box/index.mjs'
import { Loading } from '@element-plus/icons-vue'
import { api, watchBackfillBatches, watchRun, watchRuns } from '@/api'
import { loadConfig, store } from '@/store'
import { fmtDay, fmtDuration, fmtFailureClass, fmtJobStatus, fmtTime, statusTone, tagType } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'
import JobCard from '@/components/JobCard.vue'

const route = useRoute()

const runs = ref([])
// 湖表历史这份的可用性：OK / NOT_INITIALIZED / UNAVAILABLE / ERROR，读不到只降级提示
const historyInfo = ref(null)
const runsError = ref(null)
/** 提交与详情读取分开存，避免互覆盖，也不会把详情错误显示成「作业提交失败」 */
const submitError = ref(null)
const detailError = ref(null)
let lastJob = null
let lastSubmitParams = {}
/** P1 作业参数表单：逻辑日 / 运行类型 / 幂等键（后端 SubmitRequest 已支持，前端不再只发空 body） */
const submitForm = ref({ logicalDate: '', runKind: 'daily', idempotencyKey: '' })
/** P1 回填批次：多日 BACKFILL 提交 + 批次进度 */
const batches = ref([])
const batchWarnings = ref([])
const batchError = ref(null)
const batchesLoading = ref(false)
const creatingBatch = ref(false)
/** 回填批次 SSE 是否在跟随：断线退避期间为 false */
const batchWatching = ref(false)
const batchForm = ref({ job: '', from: '', to: '', batchKey: '' })
const submitting = ref(null)
const canceling = ref(null)
const activeRun = ref(null)
const logTail = ref([])
const logWrap = ref(null)
/** SSE 链路是否在跟着：断线退避期间为 false，模板上显示「重连中」 */
const watching = ref(false)

/** 列表 SSE 连接与断线重连状态（不参与渲染） */
let listWatch = null
let listSeq = 0
let listRetryTimer = null
let listRetryDelay = 1000
/** 回填批次 SSE 连接与断线重连状态 */
let batchWatch = null
let batchSeq = 0
let batchRetryTimer = null
let batchRetryDelay = 1000
/** 列表请求是否在飞：首帧/手动刷新共用，刷新按钮的 loading 也绑它 */
const runsLoading = ref(false)

/** SSE 监控流与断线重连状态（不放到 ref：它们不参与渲染） */
let watch = null
let watchSeq = 0
let retryTimer = null
let retryDelay = 1000

/** 详情面板最多留多少行日志：SSE 是增量推送，不截断会一直涨 */
const MAX_LOG_LINES = 400

// 卡片内容全部由服务端下发（源头是 platform-common 的 LakeJobs.METAS），这里只分组
const jobCards = computed(() => store.config?.batch?.jobs || [])
const pipelineJobs = computed(() => jobCards.value.filter((j) => j.group !== 'other'))
const otherJobs = computed(() => jobCards.value.filter((j) => j.group === 'other'))
const batchEnabled = computed(() => store.config?.batch?.enabled !== false)
const backfillJobs = computed(() => jobCards.value.filter((job) => !job.cliOnly))
/** 与后端 BackfillBatchService.expandPipeline 同口径：按依赖展开目标作业的完整回填链 */
const batchPipeline = computed(() => {
  const target = batchForm.value.job
  if (!target) return []
  const dependencies = store.config?.batch?.dependencies || {}
  const visible = new Set(backfillJobs.value.map((j) => j.name))
  const order = []
  const visiting = new Set()
  const dfs = (job) => {
    if (order.includes(job) || visiting.has(job)) return
    visiting.add(job)
    for (const dep of String(dependencies[job] || '').split(',').map((s) => s.trim())) {
      if (dep && visible.has(dep)) dfs(dep)
    }
    visiting.delete(job)
    order.push(job)
  }
  dfs(target)
  return order
})
/** 从 dependencies 还原主链路，给单作业提交卡片做事前提示（与后端 expandPipeline 同口径） */
const dependencyChain = computed(() => {
  const dependencies = store.config?.batch?.dependencies || {}
  const visible = new Set(backfillJobs.value.map((j) => j.name))
  const upstream = new Set()
  for (const raw of Object.values(dependencies)) {
    for (const dep of String(raw || '').split(',').map((s) => s.trim())) {
      if (dep) upstream.add(dep)
    }
  }
  const roots = Object.keys(dependencies).filter((job) => !upstream.has(job) && visible.has(job))
  const orderOf = (start) => {
    const order = []
    const visiting = new Set()
    const dfs = (job) => {
      if (order.includes(job) || visiting.has(job) || !visible.has(job)) return
      visiting.add(job)
      for (const dep of String(dependencies[job] || '').split(',').map((s) => s.trim())) {
        if (dep) dfs(dep)
      }
      visiting.delete(job)
      order.push(job)
    }
    dfs(start)
    return order
  }
  return roots.map(orderOf).sort((a, b) => b.length - a.length)[0] || []
})
/** 依赖门拦截时给出「一键转入回填批次」的引导，避免用户反复点同一个必失败的请求 */
const backfillHelp = computed(() =>
  submitError.value?.code === 'BATCH_NOT_READY'
  && lastJob
  && backfillJobs.value.some((j) => j.name === lastJob))
const commandTemplate = computed(() => store.config?.batch?.commandTemplate || '—')
const logText = computed(() => (logTail.value.length ? logTail.value.join('\n') : '暂无日志'))
/** 未选中时也渲染同样的详情骨架，避免点击时卡片高度突变导致页面闪一下 */
const detailRun = computed(() => activeRun.value || {
  id: null, job: null, command: null, status: null, exitCode: null,
  startedAt: null, finishedAt: null, durationMs: null, logFile: null, message: null,
  logicalDate: null, runKind: null, failureClass: null
})
/** 未终态（排队中或运行中）：加载图标、取消按钮、SSE 跟随都看它 */
const isActive = computed(() => {
  const status = activeRun.value?.status
  return status === 'RUNNING' || status === 'QUEUED'
})
const historyNotice = computed(() => {
  const info = historyInfo.value
  if (!info || info.status === 'OK') return null
  return {
    type: info.status === 'NOT_INITIALIZED' ? 'info' : 'warning',
    text: info.hint || `运行历史不可用（${info.status}）`
  }
})

async function scrollLogBottom() {
  await nextTick()
  const el = logWrap.value?.querySelector('.log')
  if (el) el.scrollTop = el.scrollHeight
}

async function loadRuns() {
  // 上一轮还没回来就跳过：Trino 慢的时候别让请求排队叠加
  if (runsLoading.value) return
  runsLoading.value = true
  try {
    const res = await api.runs(20)
    applyList(res)
  } catch (e) {
    runsError.value = e
  } finally {
    runsLoading.value = false
  }
}

/** 校验并整理提交参数：backfill 必须显式逻辑日；幂等键只用字母数字与 . _ : - */
function collectSubmitParams() {
  const form = submitForm.value
  const params = {}
  if (form.logicalDate) params.logicalDate = form.logicalDate
  if (form.runKind === 'backfill') params.runKind = 'backfill'
  if (form.runKind === 'daily') params.runKind = 'daily'
  if (form.idempotencyKey) {
    const key = String(form.idempotencyKey).trim()
    if (!/^[A-Za-z0-9._:-]{1,128}$/.test(key)) {
      throw new Error('幂等键只能是字母数字与 . _ : -，最长 128 字符')
    }
    params.idempotencyKey = key
  }
  if (params.runKind === 'backfill' && !params.logicalDate) {
    throw new Error('回填（backfill）必须选择逻辑日')
  }
  return params
}

async function submit(job) {
  submitting.value = job
  submitError.value = null
  let params = {}
  try {
    params = collectSubmitParams()
  } catch (e) {
    // 本地校验失败不是网络/服务端错误：只弹提示，不填 submitError（否则会渲染成带重试按钮的错误框）
    lastJob = null
    lastSubmitParams = {}
    submitError.value = null
    ElMessage.error(e.message)
    submitting.value = null
    return
  }
  lastJob = job
  lastSubmitParams = params
  try {
    const run = await api.submitJob(job, params)
    activeRun.value = run
    logTail.value = []
    const suffix = params.logicalDate ? `（逻辑日 ${params.logicalDate}）` : ''
    ElMessage.success(`已提交 ${job}${suffix}，运行 ID ${run.id}`)
    follow(run.id)
    await loadRuns()
  } catch (e) {
    submitError.value = e
    ElMessage.error(e.message || '提交失败')
  } finally {
    submitting.value = null
  }
}

/** 依赖门拦截后，把失败的作业和逻辑日带入回填批次，按 DAG 一键连带回填 */
function useBackfill() {
  if (!lastJob) return
  const date = lastSubmitParams?.logicalDate || ''
  batchForm.value.job = lastJob
  if (date) {
    batchForm.value.from = date
    batchForm.value.to = date
  }
  submitError.value = null
  document.querySelector('.backfill-card')?.scrollIntoView?.({ behavior: 'smooth' })
  ElMessage.info(`已带入回填批次，点「创建回填批次」按依赖顺序连带回填 ${lastJob}`)
}

function retrySubmit() {
  if (!lastJob) return
  submitting.value = lastJob
  submitError.value = null
  api
    .submitJob(lastJob, lastSubmitParams)
    .then(async (run) => {
      activeRun.value = run
      logTail.value = []
      ElMessage.success(`已提交 ${lastJob}，运行 ID ${run.id}`)
      follow(run.id)
      await loadRuns()
    })
    .catch((e) => {
      submitError.value = e
      ElMessage.error(e.message || '提交失败')
    })
    .finally(() => {
      submitting.value = null
    })
}

async function loadBatches() {
  if (batchesLoading.value) return
  batchesLoading.value = true
  batchError.value = null
  try {
    const res = await api.backfillBatches(20)
    applyBatches(res)
  } catch (e) {
    batchError.value = e
  } finally {
    batchesLoading.value = false
  }
}

/** 回填批次 SSE 的统一落库口：首帧 REST 与后续 batches 事件共用 */
function applyBatches(view) {
  batches.value = view?.batches || []
  batchWarnings.value = view?.warnings || []
  batchError.value = null
  batchWatching.value = true
}

/** 停掉回填批次流与待执行的重连；序号让迟到事件失效 */
function stopBatchWatch() {
  batchSeq++
  if (batchRetryTimer) {
    clearTimeout(batchRetryTimer)
    batchRetryTimer = null
  }
  if (batchWatch) {
    batchWatch.close()
    batchWatch = null
  }
}

/** 回填批次流：服务端按内容版本号去重，断线按 1s/2s/4s/5s 重连 */
function startBatchWatch() {
  stopBatchWatch()
  if (document.hidden) return
  const seq = ++batchSeq
  batchRetryDelay = 1000
  batchWatch = watchBackfillBatches(20, {
    onList(view) {
      if (seq !== batchSeq) return
      applyBatches(view)
      batchRetryDelay = 1000
    },
    onError() {
      if (seq !== batchSeq) return
      batchWatch = null
      batchWatching.value = false
      scheduleBatchReconnect(seq)
    }
  })
}

function scheduleBatchReconnect(seq) {
  if (document.hidden || batchRetryTimer) return
  batchRetryTimer = setTimeout(() => {
    batchRetryTimer = null
    if (document.hidden || seq !== batchSeq) return
    startBatchWatch()
  }, batchRetryDelay)
  batchRetryDelay = Math.min(batchRetryDelay * 2, 5000)
}

async function createBackfillBatch() {
  const form = batchForm.value
  if (!form.job) {
    ElMessage.warning('先选择回填作业')
    return
  }
  if (!form.from || !form.to) {
    ElMessage.warning('回填批次需要填写起止逻辑日')
    return
  }
  if (form.from > form.to) {
    ElMessage.error('起始逻辑日不能晚于结束逻辑日')
    return
  }
  const span = Math.round((new Date(`${form.to}T00:00:00Z`) - new Date(`${form.from}T00:00:00Z`)) / 86400000) + 1
  if (span > 92) {
    ElMessage.error('回填批次跨度最多 92 天，请分批提交')
    return
  }
  const batchKey = String(form.batchKey || '').trim()
  if (batchKey && !/^[A-Za-z0-9._:-]{1,128}$/.test(batchKey)) {
    ElMessage.error('批次键只能是字母数字与 . _ : -，最长 128 字符')
    return
  }
  creatingBatch.value = true
  batchError.value = null
  try {
    const payload = { job: form.job, from: form.from, to: form.to }
    if (batchKey) payload.batchKey = batchKey
    const batch = await api.createBackfillBatch(payload)
    const chain = batchPipeline.value.length > 1
      ? `，含前置 ${batchPipeline.value.slice(0, -1).join(' → ')}`
      : ''
    ElMessage.success(`已创建回填批次 ${batch.batchId}（${batch.counts?.total || 0} 项${chain}）`)
    batchForm.value.from = ''
    batchForm.value.to = ''
    batchForm.value.batchKey = ''
    await Promise.all([loadBatches(), loadRuns()])
  } catch (e) {
    batchError.value = e
    ElMessage.error(e.message || '创建回填批次失败')
  } finally {
    creatingBatch.value = false
  }
}

/** 用户取消：服务端先落 ABORTED 再停子进程 / K8s Job，确认后不再重复弹框 */
async function cancelRun() {
  const run = activeRun.value
  if (!run || canceling.value) return
  try {
    await ElMessageBox.confirm(
      `中止 ${run.job}（${run.id}）？排队中的作业将被移除，运行中的作业会被强制结束。`,
      '取消作业',
      { type: 'warning', confirmButtonText: '确认取消', cancelButtonText: '返回' }
    )
  } catch (e) {
    // 点「返回」或右上角关闭时 reject 的是 'cancel'/'close'；其它异常说明确认框根本没打开
    // （缺样式、组件未注册）。以前这里一律静默 return，症状就是「点了没反应、服务端也没有请求」。
    if (e !== 'cancel' && e !== 'close') {
      ElMessage.error(`取消确认框打开失败：${e?.message || e}`)
    }
    return
  }
  canceling.value = run.id
  try {
    const updated = await api.cancelRun(run.id)
    // 主动停流：否则 SSE 还会收到 ABORTED 的 end，再弹一次「作业结束」
    stopFollow()
    watching.value = false
    activeRun.value = updated
    if (updated.status === 'ABORTED') {
      ElMessage.success('作业已取消')
    } else {
      ElMessage.info('作业已结束，无需取消')
    }
    await loadRuns()
  } catch (e) {
    detailError.value = e
    ElMessage.error(e.message || '取消失败')
  } finally {
    canceling.value = null
  }
}

function retryDetail() {
  if (activeRun.value) showDetail(activeRun.value.id)
}

/** 网络错误（status=0）在服务恢复后自动消掉，别把上一次重启时的提示一直挂在页面上 */
function clearRecoveredNetworkErrors() {
  if (submitError.value?.status === 0) submitError.value = null
  if (detailError.value?.status === 0) detailError.value = null
}

/** 停掉当前监控流与待执行的重连 */
function stopFollow() {
  watchSeq++ // 让旧流的迟到回调失效
  watching.value = false
  if (retryTimer) {
    clearTimeout(retryTimer)
    retryTimer = null
  }
  if (watch) {
    watch.close()
    watch = null
  }
}

/**
 * 跟随一次运行的 SSE：status 推状态、log 推日志增量、end 推终态。
 *
 * 断线按 1s/2s/4s/5s 退避重连；重连后服务端会重发尾部 80 行日志，
 * 所以首个 status 到达时先清空日志，避免与断线前的内容重复。
 */
function follow(id) {
  stopFollow()
  if (document.hidden) return // 后台标签页不建流，切回前台由 visibilitychange 拉起
  const seq = ++watchSeq
  retryDelay = 1000
  let firstStatus = true
  watch = watchRun(id, {
    tail: 80,
    onStatus(run) {
      if (seq !== watchSeq) return
      activeRun.value = run
      watching.value = true
      clearRecoveredNetworkErrors() // 详情流恢复，旧的网络错误可以撤掉
      retryDelay = 1000 // 收到帧说明链路通，下次断线从 1s 重新退避
      if (firstStatus) {
        firstStatus = false
        logTail.value = []
      }
    },
    onLog(lines) {
      if (seq !== watchSeq || !lines.length) return
      logTail.value.push(...lines)
      if (logTail.value.length > MAX_LOG_LINES) {
        logTail.value.splice(0, logTail.value.length - MAX_LOG_LINES)
      }
      scrollLogBottom()
    },
    onEnd(run) {
      if (seq !== watchSeq) return
      watch = null
      watching.value = false
      watchSeq++ // 终态后不再重连，也不接受迟到事件
      finishRun(run)
    },
    onError() {
      if (seq !== watchSeq) return
      watch = null
      watching.value = false
      scheduleReconnect(id, seq)
    }
  })
}

/** 终态：详情定格，提示结果并刷新列表 */
function finishRun(run) {
  activeRun.value = run
  const ok = run.status === 'SUCCEEDED'
  const text = `${run.job} ${fmtJobStatus(run.status)}` +
    `（耗时 ${fmtDuration(run.durationMs)}）`
  ok ? ElMessage.success(text) : ElMessage.error(text)
  loadRuns()
}

/** 断线重连：后台标签页不重试，切回前台由 visibilitychange 拉起 */
function scheduleReconnect(id, seq) {
  if (document.hidden || retryTimer) return
  retryTimer = setTimeout(() => {
    retryTimer = null
    if (document.hidden || seq !== watchSeq) return
    if (!isActive.value) {
      // 断线期间作业已经结束：补一次详情即可，不再建流
      showDetail(id)
      return
    }
    follow(id)
  }, retryDelay)
  retryDelay = Math.min(retryDelay * 2, 5000)
}

async function inspect(run) {
  activeRun.value = run
  logTail.value = []
  // 排队中与运行中都要建流：状态从 QUEUED 变 RUNNING 靠它推过来
  if (isActive.value) {
    follow(run.id)
    return
  }
  await showDetail(run.id)
}

/** 支持 #/jobs?run=xxx 直达某次运行（便于贴链接给别人看） */
async function showDetail(id) {
  detailError.value = null
  try {
    const detail = await api.run(id, 80)
    activeRun.value = detail.run
    logTail.value = detail.tail || []
    await scrollLogBottom()
    if (isActive.value) follow(detail.run.id)
  } catch (e) {
    detailError.value = e
  }
}

/** 列表 SSE 的统一落库口：首帧 REST 与后续 runs 事件共用 */
function applyList(view) {
  runs.value = view?.runs || []
  historyInfo.value = view?.history || null
  runsError.value = null
  clearRecoveredNetworkErrors()
}

/** 停掉列表流与待执行的重连；序号让迟到事件失效 */
function stopListWatch() {
  listSeq++
  if (listRetryTimer) {
    clearTimeout(listRetryTimer)
    listRetryTimer = null
  }
  if (listWatch) {
    listWatch.close()
    listWatch = null
  }
}

/** 列表流：服务端的 ETag 式去重保证只在真的变化时推帧，断线按 1s/2s/4s/5s 重连 */
function startListWatch() {
  stopListWatch()
  if (document.hidden) return
  const seq = ++listSeq
  listRetryDelay = 1000
  listWatch = watchRuns(20, {
    onList(view) {
      if (seq !== listSeq) return
      applyList(view)
      listRetryDelay = 1000
    },
    onError() {
      if (seq !== listSeq) return
      listWatch = null
      scheduleListReconnect(seq)
    }
  })
}

function scheduleListReconnect(seq) {
  if (document.hidden || listRetryTimer) return
  listRetryTimer = setTimeout(() => {
    listRetryTimer = null
    if (document.hidden || seq !== listSeq) return
    startListWatch()
  }, listRetryDelay)
  listRetryDelay = Math.min(listRetryDelay * 2, 5000)
}

function onVisibility() {
  if (document.hidden) {
    // 后台三条流都停掉，不白占连接
    stopListWatch()
    stopBatchWatch()
    batchWatching.value = false
    stopFollow()
    return
  }
  loadRuns().then(startListWatch)
  loadBatches().then(startBatchWatch)
  if (!activeRun.value) return
  if (isActive.value) {
    follow(activeRun.value.id)
  } else {
    // 隐藏期间作业可能已经结束：补一次详情，SSE 就不必再建
    showDetail(activeRun.value.id)
  }
}

onMounted(async () => {
  await loadConfig()
  if (!batchForm.value.job) {
    batchForm.value.job = backfillJobs.value[0]?.name || ''
  }
  await Promise.all([loadRuns(), loadBatches()])
  const target = route.query.run
  if (target) {
    const hit = runs.value.find((r) => r.id === target)
    if (hit) await inspect(hit)
    else await showDetail(String(target))
  }
  startListWatch()
  startBatchWatch()
  document.addEventListener('visibilitychange', onVisibility)
})

onUnmounted(() => {
  stopListWatch()
  stopBatchWatch()
  stopFollow()
  document.removeEventListener('visibilitychange', onVisibility)
})
</script>

<template>
  <el-alert v-if="!batchEnabled" type="warning" :closable="false" show-icon title="作业编排已关闭">
    <code>lake.batch.enabled=false</code>，接口返回 403。需要时改 application.yml 后重启。
  </el-alert>

  <el-card>
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">触发作业</span>
          <el-tag size="small" effect="light" type="info">{{ jobCards.length }} 个作业</el-tag>
        </div>
        <span class="faint note">命令模板 <code class="mono">{{ commandTemplate }}</code></span>
      </div>
    </template>

    <div class="param-bar">
      <span class="param-label">提交参数</span>
      <el-date-picker
        v-model="submitForm.logicalDate"
        type="date"
        size="small"
        value-format="YYYY-MM-DD"
        placeholder="逻辑日（默认 UTC 今天）"
        :disabled="!batchEnabled"
        class="param-date"
      />
      <el-select v-model="submitForm.runKind" size="small" class="param-select" :disabled="!batchEnabled">
        <el-option label="日常 daily" value="daily" />
        <el-option label="回填 backfill" value="backfill" />
      </el-select>
      <el-input
        v-model="submitForm.idempotencyKey"
        size="small"
        clearable
        placeholder="幂等键（可选）"
        :disabled="!batchEnabled"
        class="param-key"
      />
      <span class="faint note">回填必须带逻辑日；业务写入作业同逻辑日只有一条记录</span>
    </div>
    <div v-if="dependencyChain.length > 1" class="faint note dep-chain">
      依赖顺序：{{ dependencyChain.join(' → ') }}。直接提交单作业需同逻辑日前置已成功，否则请用下方「回填批次」按依赖顺序一键连带回填
    </div>

    <el-empty
      v-if="!jobCards.length"
      description="白名单里没有可用的作业，检查 lake.batch.allowed-jobs"
    />

    <template v-else>
      <div class="job-grid">
        <JobCard
          v-for="job in pipelineJobs"
          :key="job.name"
          :job="job"
          :submitting="submitting"
          :disabled="!batchEnabled"
          @run="submit"
        />
      </div>

      <template v-if="otherJobs.length">
        <div class="divider"></div>

        <div class="job-grid">
          <JobCard
            v-for="job in otherJobs"
            :key="job.name"
            :job="job"
            :submitting="submitting"
            :disabled="!batchEnabled"
            @run="submit"
          />
        </div>
      </template>
    </template>
  </el-card>

  <ErrorNotice
    v-if="submitError"
    :error="submitError"
    title="作业提交失败"
    :backfill="backfillHelp"
    @retry="retrySubmit"
    @backfill="useBackfill"
  />

  <el-card class="backfill-card">
    <template #header>
      <div class="card-head">
        <div class="head-left">
          <span class="card-title">回填批次</span>
          <el-tag size="small" effect="light" type="info">多日 BACKFILL 进度</el-tag>
        </div>
        <span :class="batchWatching ? 'faint note' : 'warn-text note'">
          {{ batchWatching ? '● 实时跟随' : '○ 重连中…' }}
        </span>
      </div>
    </template>

    <div class="param-bar">
      <el-select v-model="batchForm.job" size="small" class="param-select" :disabled="!batchEnabled">
        <el-option v-for="job in backfillJobs" :key="job.name" :label="`${job.name} · ${job.title}`" :value="job.name" />
      </el-select>
      <el-date-picker
        v-model="batchForm.from"
        type="date"
        size="small"
        value-format="YYYY-MM-DD"
        placeholder="起始逻辑日"
        :disabled="!batchEnabled"
        class="param-date"
      />
      <span class="faint">→</span>
      <el-date-picker
        v-model="batchForm.to"
        type="date"
        size="small"
        value-format="YYYY-MM-DD"
        placeholder="结束逻辑日"
        :disabled="!batchEnabled"
        class="param-date"
      />
      <el-input
        v-model="batchForm.batchKey"
        size="small"
        clearable
        placeholder="批次键（可选）"
        :disabled="!batchEnabled"
        class="param-key"
      />
      <el-button
        size="small"
        type="primary"
        :loading="creatingBatch"
        :disabled="!batchEnabled || !backfillJobs.length"
        @click="createBackfillBatch"
      >
        创建回填批次
      </el-button>
    </div>
    <div v-if="batchPipeline.length > 1" class="faint note batch-chain">
      将按依赖顺序连带回填：{{ batchPipeline.join(' → ') }}
    </div>

    <el-alert
      v-for="(warning, index) in batchWarnings"
      :key="index"
      class="history-hint"
      type="warning"
      :closable="false"
      show-icon
      :title="warning"
    />
    <ErrorNotice v-if="batchError" :error="batchError" title="回填批次读取失败" @retry="loadBatches" />
    <el-empty v-else-if="!batches.length" description="还没有回填批次，选择作业与起止逻辑日后创建" />
    <el-table v-else :data="batches" size="small" row-key="batchId" class="batches">
      <el-table-column type="expand">
        <template #default="{ row }">
          <el-table :data="row.days || []" size="small">
            <el-table-column label="逻辑日" width="110">
              <template #default="{ row: day }"><span class="mono faint">{{ day.logicalDate }}</span></template>
            </el-table-column>
            <el-table-column label="作业" width="100">
              <template #default="{ row: day }"><span class="mono">{{ day.job || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="提交" width="90">
              <template #default="{ row: day }">
                <el-tag size="small" effect="light" :type="day.submitStatus === 'REJECTED' ? 'danger' : 'success'">
                  {{ day.submitStatus === 'REJECTED' ? '被拒' : '已提交' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="运行状态" width="110">
              <template #default="{ row: day }">
                <span :class="day.runStatus ? '' : 'faint'">{{ day.runStatus ? fmtJobStatus(day.runStatus) : '—' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="运行 ID" min-width="150">
              <template #default="{ row: day }">
                <span class="mono faint">{{ day.runId || '—' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="说明" min-width="160">
              <template #default="{ row: day }"><span class="faint">{{ day.message || '—' }}</span></template>
            </el-table-column>
          </el-table>
        </template>
      </el-table-column>
      <el-table-column label="批次" min-width="190">
        <template #default="{ row }">
          <div class="mono">{{ row.batchKey }}</div>
          <div class="faint note">{{ row.batchId }} · {{ row.createdBy }}</div>
        </template>
      </el-table-column>
      <el-table-column label="作业链" min-width="150">
        <template #default="{ row }">
          <span class="mono">{{ (row.jobs || [row.job]).join(' → ') }}</span>
        </template>
      </el-table-column>
      <el-table-column label="逻辑日区间" width="190">
        <template #default="{ row }"><span class="mono faint">{{ row.from }} → {{ row.to }}</span></template>
      </el-table-column>
      <el-table-column label="进度" min-width="300">
        <template #default="{ row }">
          <div class="batch-progress">
            <div>
              <span class="ok-text">成功 {{ row.counts.succeeded }}</span><span class="faint">，</span>
              <span class="err-text">失败 {{ row.counts.failed }}</span><span class="faint">，</span>
              <span class="warn-text">运行中 {{ row.counts.running }}</span><span class="faint">；</span>
            </div>
            <div>
              <span>排队 {{ row.counts.queued }}</span><span class="faint">，</span><span>待跑 {{ row.counts.pending }}</span><span class="faint">，</span>
              <span>被拒 {{ row.counts.rejected }}</span><span class="faint">。共 </span>
              <span class="mono">{{ row.counts.total }}</span><span class="faint"> 次</span>
            </div>
          </div>
        </template>
      </el-table-column>
    </el-table>
  </el-card>

  <div class="split">
    <el-card>
      <template #header>
        <div class="card-head">
          <div class="head-left">
            <span class="card-title">运行记录</span>
            <el-tag size="small" effect="light" type="info">最近 20 次</el-tag>
          </div>
          <el-button size="small" text :loading="runsLoading" @click="loadRuns">刷新</el-button>
        </div>
      </template>

      <ErrorNotice
        v-if="runsError"
        :error="runsError"
        title="读不到运行记录"
        @retry="loadRuns"
      />
      <template v-else>
        <!-- 湖表历史读不到只是降级：本进程记录照常显示，不把整块变成错误 -->
        <el-alert
          v-if="historyNotice"
          class="history-hint"
          :type="historyNotice.type"
          :closable="false"
          show-icon
          :title="historyNotice.text"
        />
        <el-empty v-if="!runs.length" description="还没有运行记录，上面点一个作业就会出现在这里" />
        <el-table
          v-else
          :data="runs"
          size="small"
          max-height="330"
          class="runs"
          :row-style="{ cursor: 'pointer' }"
          @row-click="(row) => inspect(row)"
        >
          <el-table-column label="作业" width="96">
            <template #default="{ row }"><span class="mono">{{ row.job }}</span></template>
          </el-table-column>
          <el-table-column label="状态" width="84">
            <template #default="{ row }">
              <el-tag size="small" effect="light" :type="tagType(statusTone(row.status))">
                {{ fmtJobStatus(row.status) }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column width="136">
            <template #header>
              <span title="业务日标签按 UTC 日：D 覆盖北京时间 D 08:00 到 D+1 08:00">逻辑日</span>
            </template>
            <template #default="{ row }"><span class="mono faint">{{ fmtDay(row.logicalDate) || '—' }}</span></template>
          </el-table-column>
          <el-table-column label="类型" width="76">
            <template #default="{ row }">
              <span :class="row.runKind === 'BACKFILL' ? 'mono warn-text' : 'mono faint'">
                {{ row.runKind === 'BACKFILL' ? '回填' : row.runKind ? '日常' : '—' }}
              </span>
            </template>
          </el-table-column>
          <el-table-column min-width="110">
            <template #header>
              <span title="北京时间（UTC+8）">开始</span>
            </template>
            <template #default="{ row }"><span class="faint">{{ fmtTime(row.startedAt) }}</span></template>
          </el-table-column>
          <el-table-column label="耗时" width="88" align="right">
            <template #default="{ row }"><span class="mono">{{ fmtDuration(row.durationMs) }}</span></template>
          </el-table-column>
          <el-table-column label="退出码" width="76" align="right">
            <template #default="{ row }">
              <span v-if="row.exitCode === null || row.exitCode === undefined" class="faint">—</span>
              <span v-else :class="row.exitCode === 0 ? 'mono ok-text' : 'mono err-text'">{{ row.exitCode }}</span>
            </template>
          </el-table-column>
        </el-table>
      </template>
    </el-card>

    <el-card>
      <template #header>
        <div class="card-head">
          <div class="head-left">
            <span class="card-title">运行详情</span>
            <el-tag size="small" effect="light" :type="tagType(statusTone(detailRun.status))">
              {{ fmtJobStatus(detailRun.status) }}
            </el-tag>
            <span class="faint note mono">{{ detailRun.job || '—' }}</span>
          </div>
          <el-icon v-if="isActive" class="is-loading loading-icon"><Loading /></el-icon>
          <el-button
            v-if="isActive"
            size="small"
            type="danger"
            plain
            :loading="canceling === detailRun.id"
            @click="cancelRun"
          >
            取消作业
          </el-button>
        </div>
      </template>

      <!-- 骨架常驻：选中前后高度一致，页面在底部时不会因为详情展开而跳动 -->
      <el-descriptions :column="2" size="small" class="detail">
        <el-descriptions-item label="运行 ID" :span="2">
          <span class="mono wrap">{{ detailRun.id || '—' }}</span>
        </el-descriptions-item>
        <el-descriptions-item label="命令" :span="2">
          <span class="mono wrap">{{ detailRun.command || '—' }}</span>
        </el-descriptions-item>
        <el-descriptions-item label="逻辑日">{{ fmtDay(detailRun.logicalDate) || '—' }}</el-descriptions-item>
        <el-descriptions-item label="运行类型">
          {{ detailRun.runKind === 'BACKFILL' ? '回填' : detailRun.runKind === 'DAILY' ? '日常' : '—' }}
        </el-descriptions-item>
        <el-descriptions-item label="开始">{{ fmtTime(detailRun.startedAt) }}</el-descriptions-item>
        <el-descriptions-item label="结束">{{ fmtTime(detailRun.finishedAt) }}</el-descriptions-item>
        <el-descriptions-item label="耗时">{{ fmtDuration(detailRun.durationMs) }}</el-descriptions-item>
        <el-descriptions-item label="退出码">
          <span
            :class="
              detailRun.exitCode === 0
                ? 'ok-text mono'
                : detailRun.exitCode
                  ? 'err-text mono'
                  : 'faint mono'
            "
          >
            {{ detailRun.exitCode === null || detailRun.exitCode === undefined ? '—' : detailRun.exitCode }}
          </span>
        </el-descriptions-item>
        <el-descriptions-item label="失败分级">
          <el-tag
            v-if="detailRun.failureClass"
            size="small"
            effect="light"
            :type="detailRun.failureClass === 'RETRYABLE' ? 'warning' : 'danger'"
          >
            {{ fmtFailureClass(detailRun.failureClass) }}
          </el-tag>
          <span v-else class="faint">—</span>
        </el-descriptions-item>
        <el-descriptions-item label="日志文件" :span="2">
          <span class="mono wrap">{{ detailRun.logFile || '—' }}</span>
        </el-descriptions-item>
        <el-descriptions-item label="说明" :span="2">
          {{ detailRun.message || '选一条运行记录，这里显示退出码、耗时与日志尾部' }}
        </el-descriptions-item>
      </el-descriptions>

      <ErrorNotice
        v-if="detailError"
        :error="detailError"
        title="运行详情读取失败"
        @retry="retryDetail"
      />

      <div class="log-head">
        <span class="faint note">日志尾部（{{ logTail.length }} 行）</span>
        <el-tag v-if="isActive" size="small" type="warning" effect="light">
          {{ watching ? '实时跟踪' : '连接中断，重连中…' }}
        </el-tag>
      </div>
      <div ref="logWrap">
        <pre class="log">{{ logText }}</pre>
      </div>
    </el-card>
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
}

.card-title {
  font-size: 13px;
  font-weight: 600;
}

.history-hint {
  margin-bottom: 10px;
  font-size: 11.5px;
}

.note {
  font-size: 11.5px;
}

.param-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 10px;
}

.param-label {
  font-size: 12px;
  color: var(--muted);
}

.param-date {
  width: 160px;
}

.param-select {
  width: 150px;
}

.param-key {
  width: 180px;
}

.backfill-card {
  margin-bottom: 12px;
}

.batch-chain,
.dep-chain {
  margin: -4px 0 10px;
}

.batch-progress {
  display: flex;
  flex-direction: column;
  gap: 2px;
  line-height: 1.6;
}

.batches {
  width: 100%;
}

.wrap {
  font-size: 11.5px;
  word-break: break-all;
}

.job-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(212px, 1fr));
  gap: 10px;
}

.divider {
  height: 1px;
  background: var(--border-soft);
  margin: 14px 0;
}

.split {
  display: grid;
  grid-template-columns: minmax(0, 1.02fr) minmax(0, 1fr);
  gap: 14px;
  align-items: start;
}

/* 详情里标签列固定窄宽，值列占满，比 el-descriptions 默认的均分更像信息面板 */
.detail :deep(.el-descriptions__label) {
  width: 68px;
  white-space: nowrap;
}

/* 运行 ID / 命令有长有短，预留两行高度，选中时描述区不再长高把页面顶走 */
.detail {
  min-height: 220px;
}

.loading-icon {
  font-size: 16px;
  color: var(--accent);
}

.log-head {
  display: flex;
  align-items: center;
  gap: 8px;
  margin: 14px 0 6px;
}

/* Element Plus 没有 Log 组件，日志就是一段等宽 pre，滚动条自己滚 */
.log {
  margin: 0;
  padding: 10px 12px;
  /* 固定高度：日志从一行变成几百行时卡片不会长高，页面滚动位置不跳 */
  height: 232px;
  overflow: auto;
  border: 1px solid var(--border-soft);
  border-radius: 8px;
  background: #0c1118;
  color: #c8d2e0;
  font: 11.5px/1.65 var(--mono);
  white-space: pre;
}

@media (max-width: 1080px) {
  .split {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
