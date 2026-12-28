/**
 * 前端联调用的最小后端：本机没有 Trino / Docker 时也能把页面点通。
 *
 *   node mock/server.mjs            # http://127.0.0.1:4173
 *   node mock/server.mjs --port 4300
 *
 * 它同时提供 /api/**、/actuator/health 和构建产物（static/）静态文件，
 * 所以可以直接对着它截图验版式。真实数据请跑 lake-service。
 */
import http from 'node:http'
import crypto from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { buildExportXlsx } from './xlsx.mjs'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const ROOT = path.resolve(__dirname, '../../lake-service/src/main/resources/static')
const PORT = Number(process.argv[process.argv.indexOf('--port') + 1]) || 4173

function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = ''
    req.on('data', (c) => (raw += c))
    req.on('end', () => resolve(raw))
    req.on('error', reject)
  })
}

const CATALOG = 'iceberg'
const DATABASE = 'lake'
/** PRD Q7 导出审批的 mock 状态（仅内存，重启清空） */
const mockApprovals = new Map()
let mockApprovalSeq = 0

/**
 * 镜像 platform-common 的 LakeTables：字段中文名就是建表 DDL 里的 COMMENT，
 * 真实后端从 iceberg.information_schema.columns.comment 读，这里照抄一份给 mock 用。
 */
const TABLES = [
  {
    table: 'bronze_orders',
    columns: [
      ['order_id', 'varchar', '订单号'],
      ['user_id', 'varchar', '用户号'],
      ['merchant_id', 'varchar', '商户号'],
      ['category', 'varchar', '品类'],
      ['amount', 'decimal(12,2)', '订单金额'],
      ['currency', 'varchar', '币种'],
      ['status', 'varchar', 'PAID/REFUNDED/CANCELLED'],
      ['event_time', 'timestamp', '业务发生时间(分区字段来源)'],
      ['ingest_time', 'timestamp', '入湖时间'],
      ['source_file', 'varchar', '来源文件'],
      ['run_id', 'varchar', '入湖批次运行ID（对应 ops.batch_runs.run_id）']
    ]
  },
  {
    table: 'gold_daily_revenue',
    columns: [
      ['dt', 'date', '业务日期'],
      ['merchant_id', 'varchar', '商户号'],
      ['category', 'varchar', '品类'],
      ['order_cnt', 'bigint', '有效订单数'],
      ['buyer_cnt', 'bigint', '本商户+品类下的下单用户数(跨行不可相加)'],
      ['gmv', 'decimal(18,2)', '成交总额'],
      ['refund_amount', 'decimal(18,2)', '退款金额'],
      ['net_revenue', 'decimal(18,2)', '净收入=GMV-退款'],
      ['updated_at', 'timestamp', '最后更新时间']
    ]
  },
  {
    table: 'silver_orders',
    columns: [
      ['order_id', 'varchar', '订单号(主键)'],
      ['user_id', 'varchar', '用户号'],
      ['merchant_id', 'varchar', '商户号'],
      ['category', 'varchar', '品类'],
      ['amount', 'decimal(12,2)', '订单金额'],
      ['currency', 'varchar', '币种'],
      ['status', 'varchar', 'PAID/REFUNDED/CANCELLED'],
      ['is_refund', 'boolean', '是否退款'],
      ['dt', 'date', '业务日期(UTC)'],
      ['event_time', 'timestamp', '业务发生时间'],
      ['updated_at', 'timestamp', '最后更新时间']
    ]
  }
].map((t) => ({
  schema: DATABASE,
  table: t.table,
  type: 'BASE TABLE',
  columns: t.columns.map(([name, type, comment]) => ({ name, type, comment }))
}))

const DAILY = [
  ['2026-11-16', 412, 186320.5, 7420.0, 178900.5],
  ['2026-11-15', 398, 173880.0, 6980.5, 166899.5],
  ['2026-11-14', 455, 204115.0, 9310.0, 194805.0],
  ['2026-11-13', 377, 158420.8, 5410.0, 153010.8],
  ['2026-11-12', 496, 231740.0, 12040.0, 219700.0],
  ['2026-11-11', 528, 296180.0, 15880.0, 280300.0],
  ['2026-11-10', 341, 142960.5, 4120.0, 138840.5],
  ['2026-11-09', 302, 121480.0, 3860.0, 117620.0],
  ['2026-11-08', 289, 112740.0, 2940.0, 109800.0],
  ['2026-11-07', 311, 128050.0, 3510.0, 124540.0]
]

const MERCHANTS = [
  ['M017', 148920.0, 512],
  ['M003', 132480.5, 471],
  ['M042', 98760.0, 388],
  ['M008', 86420.0, 342],
  ['M031', 74120.5, 296],
  ['M025', 61840.0, 254],
  ['M011', 54320.0, 210],
  ['M006', 48960.5, 187],
  ['M049', 39820.0, 158],
  ['M014', 31240.0, 121]
]

const ORDERS = [
  ['O-20261116-88231', 'M017', '3C', '1288.00', 'PAID', '2026-11-16 21:04:12'],
  ['O-20261116-88214', 'M003', 'HOME', '349.90', 'PAID', '2026-11-16 20:58:44'],
  ['O-20261116-88190', 'M042', 'APPAREL', '259.00', 'REFUNDED', '2026-11-16 20:41:03'],
  ['O-20261116-88173', 'M008', '3C', '4999.00', 'PAID', '2026-11-16 20:22:19'],
  ['O-20261116-88152', 'M031', 'GROCERY', '86.50', 'PAID', '2026-11-16 20:07:56'],
  ['O-20261116-88134', 'M017', '3C', '1599.00', 'CANCELLED', '2026-11-16 19:52:31'],
  ['O-20261116-88110', 'M025', 'HOME', '129.00', 'PAID', '2026-11-16 19:38:02'],
  ['O-20261116-88092', 'M003', 'APPAREL', '699.00', 'PAID', '2026-11-16 19:21:48'],
  ['O-20261116-88071', 'M011', '3C', '379.00', 'PAID', '2026-11-16 19:03:27'],
  ['O-20261116-88045', 'M049', 'GROCERY', '142.30', 'REFUNDED', '2026-11-16 18:47:10']
]

/**
 * 镜像 platform-common 的 LakeJobs.METAS：mock 不进 Java 构建，名字和文案只能靠这几行对齐。
 * group=pipeline 进主链路那组，other 进下面那组；cliOnly 的按钮置灰。
 * repeatable 对应 RunSemantics.allowsRepeatRuns：只读/审计/DDL 为 true（卡片显示「可重复」）。
 */
const JOBS = [
  { name: 'init', title: '建库建表', desc: 'Iceberg DDL：库 + ODS/DWD/ADS 三张表与表属性', group: 'pipeline', repeatable: true },
  { name: 'ingest', title: '数据入湖', desc: '生成上游落地文件并写入 bronze（含 3% 重复 + 10% 迟到）', group: 'pipeline' },
  { name: 'transform', title: '加工汇总', desc: 'MERGE 去重进 silver，再重算 gold 汇总', group: 'pipeline' },
  { name: 'evolve', title: 'Schema 演进', desc: '新增 channel 列并回填，演示 ADD COLUMN 与元数据升级', group: 'other' },
  { name: 'maintain', title: '表维护', desc: 'rewrite_data_files 合并小文件 + expire_snapshots', group: 'pipeline' },
  { name: 'show', title: '数据概览', desc: '打印三层行数与分区分布', group: 'pipeline', repeatable: true },
  { name: 'verify-sql', title: 'SQL 校验', desc: '用 Spark 执行 Trino 脚本，需要 --sql-file 参数', group: 'other', cliOnly: true, repeatable: true },
  { name: 'restore-verify', title: '恢复校验', desc: '对比备份 manifest 与 live 表，不一致退出码 4', group: 'other', cliOnly: true, repeatable: true },
  { name: 'quality', title: '数据质量', desc: '跑七项质量检查，结果写 ops.dq_results', group: 'other' },
  { name: 'retention', title: '保留治理', desc: '按保留期处理旧分区，默认 dry-run', group: 'other' },
  { name: 'readiness', title: '数据就绪', desc: '单日闸门：检查落地区分区/schema 是否就绪', group: 'other', repeatable: true },
  {
    name: 'readiness-scan',
    title: '库存扫描',
    desc: '扫落地区窗口内每天的 dt= 目录，写 INVENTORY 库存行',
    group: 'other',
    repeatable: true
  },
  { name: 'audit-retention', title: '审计清理', desc: '按保留期清理审计事件，默认 dry-run', group: 'other', cliOnly: true },
  { name: 'all', title: '全链路', desc: 'init → ingest → transform → quality → maintain → show', group: 'other', featured: true }
].map((j) => ({ cliOnly: false, featured: false, repeatable: false, ...j }))

const config = {
  // 与 PlatformConfig.describe() 的真实输出保持一致：一句 k=v 摘要，不是对象
  platform:
    'catalog=iceberg(type=hadoop) database=lake warehouse=file:///home/leishu/IdeaProjects/data-demo/warehouse/ ' +
    'formatVersion=2 writeMode=copy-on-write hiveUri=- s3Auth=-',
  catalog: CATALOG,
  database: DATABASE,
  // 展示时区：与服务端 /api/config 的 display 段同形（TIME_SEMANTICS.md 规则 6）。
  // 前端的时刻渲染、日期控件锚点都从这里来，mock 下也要给
  display: { zone: 'Asia/Shanghai', offsetMinutes: 480 },
  warehouse: '/home/leishu/IdeaProjects/data-demo/warehouse',
  writeMode: 'copy-on-write',
  trinoUrl: 'jdbc:trino://127.0.0.1:8080/iceberg/lake',
  query: { maxRows: 1000, timeoutSeconds: 60, poolSize: 8, allowWrites: false },
  batch: {
    enabled: true,
    commandTemplate: 'bin/dev-batch.sh --job {job}',
    allowedJobs: JOBS.map((j) => j.name),
    dependencies: { transform: 'ingest', quality: 'transform' },
    // 与服务端 /api/config 同形：前端拿它直接渲染卡片，不再自己维护文案
    jobs: JOBS
  }
}

const utcDay = (daysAgo) => new Date(Date.now() - daysAgo * 86400000).toISOString().slice(0, 10)
const runs = [
  {
    id: 'run-mock-0001', job: 'ingest', command: 'bin/dev-batch.sh --job ingest',
    status: 'SUCCEEDED', exitCode: 0,
    startedAt: new Date(Date.now() - 2 * 3600000).toISOString(),
    finishedAt: new Date(Date.now() - 2 * 3600000 + 90000).toISOString(),
    durationMs: 90000, logFile: 'logs/batch/run-mock-0001.log', message: 'ok',
    logicalDate: utcDay(0), runKind: 'DAILY', failureClass: null, runSeq: 1
  },
  {
    id: 'run-mock-0002', job: 'transform', command: 'bin/dev-batch.sh --job transform',
    status: 'SUCCEEDED', exitCode: 0,
    startedAt: new Date(Date.now() - 3600000).toISOString(),
    finishedAt: new Date(Date.now() - 3600000 + 420000).toISOString(),
    durationMs: 420000, logFile: 'logs/batch/run-mock-0002.log', message: 'ok',
    logicalDate: utcDay(0), runKind: 'DAILY', failureClass: null, runSeq: 1
  },
  {
    id: 'run-mock-0003', job: 'quality', command: 'bin/dev-batch.sh --job quality',
    status: 'FAILED', exitCode: 4,
    startedAt: new Date(Date.now() - 20 * 3600000).toISOString(),
    finishedAt: new Date(Date.now() - 20 * 3600000 + 60000).toISOString(),
    durationMs: 60000, logFile: 'logs/batch/run-mock-0003.log', message: '质量检查失败',
    logicalDate: utcDay(1), runKind: 'DAILY', failureClass: 'BLOCKING', runSeq: 1
  },
  {
    id: 'run-mock-0004', job: 'show', command: 'bin/dev-batch.sh --job show',
    status: 'SUCCEEDED', exitCode: 0,
    startedAt: new Date(Date.now() - 26 * 3600000).toISOString(),
    finishedAt: new Date(Date.now() - 26 * 3600000 + 150000).toISOString(),
    durationMs: 150000, logFile: 'logs/batch/run-mock-0004.log', message: 'ok',
    logicalDate: utcDay(2), runKind: 'DAILY', failureClass: null, runSeq: 1
  },
  {
    id: 'run-mock-0005', job: 'ingest', command: 'bin/dev-batch.sh --job ingest',
    status: 'SUCCEEDED', exitCode: 0,
    startedAt: new Date(Date.now() - 30 * 86400000).toISOString(),
    finishedAt: new Date(Date.now() - 30 * 86400000 + 80000).toISOString(),
    durationMs: 80000, logFile: 'logs/batch/run-mock-0005.log', message: 'ok',
    logicalDate: utcDay(30), runKind: 'DAILY', failureClass: null, runSeq: 1
  }
]
const mockBatches = []
const idempotency = new Map() // Idempotency-Key -> runId，与后端去重语义保持一致
let seq = 0

// 自助查询门户 P1/P2 的 mock 数据：历史、收藏、模板与导出
const mockFavorites = []
let mockFavoriteSeq = 0
const mockHistory = [
  {
    eventId: 'mock-evt-1',
    atMs: Date.now() - 5 * 60 * 1000,
    sqlFp: '8f2c1a9b0d3e4f56',
    sqlLen: 72,
    outcome: 'success',
    rows: 6,
    sql: 'select dt, sum(gmv) as gmv from iceberg.lake.gold_daily_revenue group by dt order by dt desc',
    favoriteId: null
  },
  {
    eventId: 'mock-evt-2',
    atMs: Date.now() - 40 * 60 * 1000,
    sqlFp: '3b7d0e5a1c9f2a44',
    sqlLen: 51,
    outcome: 'success',
    rows: 10,
    sql: 'select merchant_id, sum(gmv) as gmv from iceberg.lake.gold_daily_revenue group by merchant_id limit 10',
    favoriteId: null
  },
  {
    eventId: 'mock-evt-3',
    atMs: Date.now() - 24 * 60 * 60 * 1000,
    sqlFp: 'c41e9a07be2d5f18',
    sqlLen: 44,
    outcome: 'error',
    rows: 0,
    sql: null,
    favoriteId: null
  }
]
const MOCK_TEMPLATES = [
  {
    id: 'daily_revenue',
    name: '每日营收',
    description: 'ADS 汇总层按业务日区间汇总订单数、GMV、退款与净收入',
    sourceFile: 'sql/adhoc/01_daily_revenue.sql',
    sqlResource: 'sql/templates/01_daily_revenue.sql',
    params: [
      { name: 'from', label: '起始业务日', type: 'DATE', example: '2026-12-01', description: '闭区间起点（含）', minValue: null, maxValue: null },
      { name: 'to', label: '结束业务日', type: 'DATE', example: '2026-12-07', description: '闭区间终点（含）', minValue: null, maxValue: null }
    ]
  },
  {
    id: 'top_merchants',
    name: '商户 GMV 排行',
    description: 'ADS 汇总层按业务日区间统计商户 GMV、净收入与订单数排行',
    sourceFile: 'sql/adhoc/02_top_merchants.sql',
    sqlResource: 'sql/templates/02_top_merchants.sql',
    params: [
      { name: 'from', label: '起始业务日', type: 'DATE', example: '2026-12-01', description: '闭区间起点（含）', minValue: null, maxValue: null },
      { name: 'to', label: '结束业务日', type: 'DATE', example: '2026-12-07', description: '闭区间终点（含）', minValue: null, maxValue: null },
      { name: 'limit', label: '返回行数', type: 'NUMBER', example: '10', description: '正整数，取值范围 1~1000', minValue: 1, maxValue: 1000 }
    ]
  },
  {
    id: 'refund_by_category',
    name: '品类退款率',
    description: 'DWD 明细层按事件时间区间统计品类订单数、退款数与退款率',
    sourceFile: 'sql/adhoc/06_refund_by_category.sql',
    sqlResource: 'sql/templates/06_refund_by_category.sql',
    params: [
      { name: 'from', label: '起始业务日', type: 'DATE', example: '2026-12-01', description: '含', minValue: null, maxValue: null },
      { name: 'to', label: '结束业务日', type: 'DATE', example: '2026-12-07', description: '含当日', minValue: null, maxValue: null }
    ]
  },
  {
    id: 'channel_mix',
    name: '商户渠道结构',
    description: 'DWD 明细层按事件时间区间与商户统计各渠道订单与金额',
    sourceFile: 'sql/adhoc/07_channel_mix.sql',
    sqlResource: 'sql/templates/07_channel_mix.sql',
    params: [
      { name: 'from', label: '起始业务日', type: 'DATE', example: '2026-12-01', description: '含', minValue: null, maxValue: null },
      { name: 'to', label: '结束业务日', type: 'DATE', example: '2026-12-07', description: '含当日', minValue: null, maxValue: null },
      { name: 'merchant_id', label: '商户 ID', type: 'STRING', example: 'M001', description: '字符串字面量转义', minValue: null, maxValue: null }
    ]
  }
]
function templateSql(body) {
  const params = body.params || {}
  const p = (name) => `'${String(params[name] ?? '').replaceAll("'", "''")}'`
  if (body.templateId === 'top_merchants') {
    return `SELECT merchant_id, SUM(gmv) AS gmv FROM iceberg.lake.gold_daily_revenue\nWHERE dt >= DATE ${p('from')} AND dt <= DATE ${p('to')}\nGROUP BY merchant_id ORDER BY gmv DESC LIMIT ${Number(params.limit || 10)}`
  }
  if (body.templateId === 'channel_mix') {
    return `SELECT channel, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS amount FROM iceberg.lake.silver_orders\nWHERE event_time >= DATE ${p('from')} AND event_time < DATE_ADD('day', 1, DATE ${p('to')}) AND merchant_id = ${p('merchant_id')}\nGROUP BY channel ORDER BY amount DESC`
  }
  if (body.templateId === 'refund_by_category') {
    return `SELECT category, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS amount FROM iceberg.lake.silver_orders\nWHERE event_time >= DATE ${p('from')} AND event_time < DATE_ADD('day', 1, DATE ${p('to')})\nGROUP BY category ORDER BY amount DESC`
  }
  return `SELECT dt, SUM(order_cnt) AS orders, SUM(gmv) AS gmv FROM iceberg.lake.gold_daily_revenue\nWHERE dt >= DATE ${p('from')} AND dt <= DATE ${p('to')}\nGROUP BY dt ORDER BY dt`
}

function startRun(job) {
  const id = `run-${Date.now()}-${(seq++).toString(16).padStart(6, '0')}`
  const run = {
    id,
    job,
    command: `bin/dev-batch.sh --job ${job}`,
    status: 'RUNNING',
    exitCode: null,
    startedAt: new Date().toISOString(),
    finishedAt: null,
    durationMs: null,
    logFile: `logs/batch/${id}.log`,
    message: null
  }
  runs.unshift(run)
  // 4s 后自动完成，模拟一次 Spark 作业
  setTimeout(() => {
    const elapsed = 4000 + Math.round(Math.random() * 3000)
    run.status = 'SUCCEEDED'
    run.exitCode = 0
    run.finishedAt = new Date().toISOString()
    run.durationMs = elapsed
    run.message = 'completed'
  }, 4000)
  return run
}

const TAIL = (job) => [
  `[mock] job=${job} 开始`,
  '26/11/18 09:12:01 INFO SparkContext: Running Spark version 4.1.4',
  '26/11/18 09:12:03 INFO IcebergSparkSessionExtensions: Iceberg extensions registered',
  `26/11/18 09:12:05 INFO ${'BatchApp'}: job=${job} warehouse=${config.warehouse}`,
  '26/11/18 09:12:08 INFO SparkSqlParser: Parsing command: CREATE TABLE IF NOT EXISTS ...',
  '26/11/18 09:12:11 INFO IcebergWriter: wrote 1400 rows into lake.bronze_orders',
  '26/11/18 09:12:14 INFO SnapshotProducer: committed snapshot 2187431928',
  '[mock] job 完成，exit=0'
]

function send(res, status, body, type = 'application/json') {
  const payload = Buffer.isBuffer(body) || typeof body === 'string' ? body : JSON.stringify(body)
  res.writeHead(status, { 'Content-Type': `${type}; charset=utf-8`, 'Cache-Control': 'no-store' })
  res.end(payload)
}

function queryResult(columns, rows, elapsedMs = 42) {
  return { columns, rows, rowCount: rows.length, truncated: false, elapsedMs, stats: null }
}

// ---------------------------------------------------------------------------
// /api/pipeline：形状对齐 PipelineCalendarView / PipelineDayView（P0-3），
// 让没有 Trino / lake-service 时也能验「到达与处理」页面。
// ---------------------------------------------------------------------------

const DAY_MS = 86400000
/** 展示时区：与 lake-ui/src/utils.js、PipelineCalendarService.DISPLAY_ZONE 同一口径（UTC+8） */
const DISPLAY_TZ_OFFSET_MS = 8 * 60 * 60 * 1000

function isoDate(date) {
  return date.toISOString().slice(0, 10)
}

/** 业务日 / 分区是 UTC 日：`future` 判「这一天开始了没有」，不跟展示时区 */
function utcToday() {
  return isoDate(new Date())
}

/** 「人看的今天」：缺省窗口、今日到达的日界，按北京时间 */
function displayToday() {
  return isoDate(new Date(Date.now() + DISPLAY_TZ_OFFSET_MS))
}

/** 某个时刻落在北京时间的哪一天（到达日归集） */
function displayDateOf(ms) {
  return isoDate(new Date(Number(ms) + DISPLAY_TZ_OFFSET_MS))
}

function shiftDate(date, days) {
  return isoDate(new Date(Date.parse(`${date}T00:00:00Z`) + days * DAY_MS))
}

function validDate(value) {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value) ? value : ''
}

function overallOf(cells) {
  const states = cells.map((cell) => cell.status)
  if (states.includes('MISSING')) return 'MISSING'
  if (states.includes('PARTIAL')) return 'PARTIAL'
  if (states.every((status) => status === 'NO_DATA')) return 'NO_DATA'
  if (states.includes('UNKNOWN')) return 'UNKNOWN'
  return 'OK'
}

function mockPipelineDay(date, index, scanMs) {
  const future = date > utcToday()
  // index=0 是最新一天，往过去推；用固定的几种形态覆盖五色与三个角标
  const shape = future ? 'future' : ['ok', 'reingest', 'partial', 'missing', 'nodata', 'unknown', 'failed', 'dqerr', 'overdue'][index % 9]
  const baseBytes = 62 * 1024 * 1024 + index * 1_400_000
  const files = 84 + (index % 13)
  const arrived = Date.parse(`${shiftDate(date, 1)}T08:12:00Z`)
  const ingest = Date.parse(`${shiftDate(date, 1)}T09:00:00Z`)
  const dwdDone = Date.parse(`${shiftDate(date, 1)}T12:26:00Z`)
  const adsDone = Date.parse(`${shiftDate(date, 1)}T12:41:00Z`)
  // 应到未到按 §4.5 口径：D+1 06:00 UTC 之后仍未到才判 overdue。
  // 不加这道判断，夹具会把「今天」「还没到期」的日子也标成应到未到（shape 是固定循环的）。
  const deadlineMs = Date.parse(`${shiftDate(date, 1)}T06:00:00Z`)
  const overdue = shape === 'overdue' && Date.now() >= deadlineMs
  const noLanding = future || shape === 'nodata' || shape === 'unknown' || overdue
  // 应到未到 = 上游没到，下游自然也没有可处理的数据（与真实服务一致）；未来日期同理
  const noOds = future || shape === 'nodata' || shape === 'missing' || overdue
  const noDwd = future || shape === 'nodata' || shape === 'missing' || overdue
  const noAds = future || shape === 'nodata' || shape === 'missing' || overdue

  const landing = noLanding
    ? {
        layer: 'LANDING',
        status: shape === 'unknown' ? 'UNKNOWN' : 'NO_DATA',
        reason: null,
        files: shape === 'unknown' ? null : 0,
        bytes: shape === 'unknown' ? null : 0,
        ready: shape === 'unknown' ? null : false,
        arrivedMs: null,
        arrivalBasis: null,
        checkedAt: shape === 'unknown' ? null : new Date(scanMs).toISOString(),
        stale: false,
        firstTimeMs: null,
        lastTimeMs: null,
        rounds: 0
      }
    : {
        layer: 'LANDING',
        status: overdue ? 'NO_DATA' : 'OK',
        reason: overdue ? '落地分区不存在' : null,
        files: overdue ? 0 : files,
        bytes: overdue ? 0 : baseBytes,
        ready: !overdue,
        arrivedMs: overdue ? null : arrived,
        arrivalBasis: overdue ? null : 'SUCCESS_MARKER',
        checkedAt: new Date(scanMs).toISOString(),
        stale: false,
        // 夹具只模拟一次投递；reingest 形状造出「第二批晚一天到」，用来验首末两行
        firstTimeMs: overdue ? null : shape === 'reingest' ? arrived - 86400000 : arrived,
        lastTimeMs: overdue ? null : arrived,
        rounds: overdue ? 0 : shape === 'reingest' ? 2 : 1
      }

  const ods = {
    layer: 'ODS',
    status: noOds ? (shape === 'missing' ? 'MISSING' : 'NO_DATA') : 'OK',
    ingestRows: noOds ? 0 : 1160 + index,
    batches: shape === 'reingest' ? 2 : noOds ? 0 : 1,
    bizRows: noOds ? 0 : 1150 + index,
    distinctOrders: noOds ? 0 : 1140 + index,
    lastRunId: noOds ? null : `mock-ingest-${date}`,
    lastIngestMs: noOds ? null : ingest,
    firstTimeMs: noOds ? null : shape === 'reingest' ? ingest - 86400000 : ingest,
    lastTimeMs: noOds ? null : ingest,
    rounds: noOds ? 0 : shape === 'reingest' ? 2 : 1
  }

  const dwd = {
    layer: 'DWD',
    status: noDwd ? (shape === 'missing' ? 'MISSING' : 'NO_DATA') : shape === 'partial' ? 'PARTIAL' : 'OK',
    rows: noDwd ? 0 : 1140 + index,
    lastUpdatedMs: noDwd ? null : dwdDone,
    // 夹具里首次完成 = 最后写入（同一轮），与 completion 的 basis 保持一致
    lastWriteBasis: noDwd ? null : 'FIRST_DONE',
    firstTimeMs: noDwd ? null : dwdDone,
    lastTimeMs: noDwd ? null : dwdDone,
    rounds: null
  }

  const ads = {
    layer: 'ADS',
    status: noAds ? (shape === 'missing' ? 'MISSING' : 'NO_DATA') : 'OK',
    rows: noAds ? 0 : 42,
    orderCnt: noAds ? 0 : 1132 + index,
    gmv: noAds ? 0 : 128000.5 + index,
    lastUpdatedMs: noAds ? null : adsDone,
    lastWriteBasis: noAds ? null : 'FIRST_DONE',
    firstTimeMs: noAds ? null : adsDone,
    lastTimeMs: noAds ? null : adsDone,
    rounds: null
  }

  const cells = [landing, ods, dwd, ads]
  const overall = overallOf(cells)
  const failed = shape === 'failed'
  const checkedRun = shape === 'dqerr'
  // 夹具里首次完成 = 最后写入（同一轮）：页面口径由 basis 决定，值不必造两个
  const completion = noAds
    ? noDwd
      ? { doneMs: null, layer: null, basis: null }
      : { doneMs: dwdDone, layer: 'DWD', basis: 'FIRST_DONE' }
    : { doneMs: adsDone, layer: 'ADS', basis: 'FIRST_DONE' }
  return {
    date,
    // 投递日旁注：正常等于业务日；reingest 形状造出与业务日对不齐的投递日，用来验标黄
    sourceDt: shape === 'reingest' ? shiftDate(date, 1) : date,
    future,
    expected: !future,
    overdue,
    overall,
    cells,
    latency: {
      arriveToDwdMs: noLanding || noDwd ? null : dwdDone - arrived,
      arriveToAdsMs: noLanding || noAds ? null : adsDone - arrived
    },
    completion,
    run: {
      count: future || (overall === 'NO_DATA' && shape !== 'nodata') ? 0 : 1,
      failed,
      lastStatus: failed ? 'FAILED' : 'SUCCEEDED',
      lastFinishedMs: future ? null : dwdDone
    },
    // 未来日与无数据日都没有按日检查：不能显示 PASS（同 §4.3 的「未知不是通过」）
    dq: checkedRun
      ? { status: 'ERROR', checks: 7, failed: 1 }
      : future || shape === 'nodata'
        ? { status: 'NOT_CHECKED', checks: 0, failed: 0 }
        : { status: 'PASS', checks: 7, failed: 0 },
    // 键名必须与真实契约一致（DayView.reconcile）：mock 早先写成 reconciliation，
    // 前端又读 reconciliation，正好互相掩盖，真实服务里这块永远是空的。
    // 没有对账口径（该日无 DWD 行）时给 null —— 「没有数字」不是「残差为 0」。
    reconcile: noDwd
      ? null
      : {
          expected: 1140 + index,
          dupEvents: 10,
          movedOut: shape === 'partial' ? 4 : 0,
          cancelled: 8,
          lateMissing: 0,
          staleMissing: shape === 'partial' ? 3 : 0,
          staleRows: 0,
          goldOrderCntDelta: 0,
          goldGmvDelta: 0
        }
  }
}

/**
 * 角色默认视图：与 PipelineView.defaultFor 同一套规则（有 BATCH/OPS 看矩阵，其余看月历）。
 * mock 没有鉴权过滤器，拿得到 Basic 头就自己解析，拿不到按矩阵（与「无角色回退矩阵」一致）。
 */
function defaultPipelineView(auth) {
  const identity = mockIdentity(auth)
  const roles = identity ? identity.roles : []
  if (roles.some((role) => role === 'BATCH' || role === 'OPS')) return 'MATRIX'
  if (roles.some((role) => role === 'QUERY' || role === 'ANALYST' || role === 'AUDITOR')) return 'CALENDAR'
  return 'MATRIX'
}

function pipelineView(params, auth) {
  const requested = String(params.get('view') || '').toUpperCase()
  if (requested === 'MATRIX' || requested === 'CALENDAR') return requested
  return defaultPipelineView(auth)
}

function monthStart(date) {
  return `${date.slice(0, 7)}-01`
}

function monthEnd(date) {
  const [year, month] = date.split('-').map(Number)
  return isoDate(new Date(Date.UTC(year, month, 0)))
}

/** 与 PipelineCalendarService.calendarView 一致：周一对齐，窗口外放 null（没查过 ≠ 无数据） */
function calendarWeeksOf(days) {
  if (!days.length) return { gridStart: null, gridEnd: null, weeks: [] }
  const byDate = new Map(days.map((day) => [day.date, day]))
  const first = Date.parse(`${days[0].date}T00:00:00Z`)
  const last = Date.parse(`${days[days.length - 1].date}T00:00:00Z`)
  const mondayOffset = (new Date(first).getUTCDay() + 6) % 7
  const sundayOffset = 6 - ((new Date(last).getUTCDay() + 6) % 7)
  const gridStart = shiftDate(days[0].date, -mondayOffset)
  const gridEnd = shiftDate(days[days.length - 1].date, sundayOffset)
  const weeks = []
  for (let cursor = gridStart; cursor <= gridEnd; ) {
    const week = []
    for (let i = 0; i < 7; i += 1) {
      const day = byDate.get(cursor)
      week.push(
        day
          ? {
              date: day.date,
              status: day.overall,
              future: day.future,
              overdue: day.overdue,
              arrivedBytes: day.cells[0].bytes,
              arrivedFiles: day.cells[0].files,
              ingestRows: day.cells[1].ingestRows,
              runFailed: Boolean(day.run.failed),
              dqStatus: day.dq.status,
              stale: Boolean(day.cells[0].stale)
            }
          : null
      )
      cursor = shiftDate(cursor, 1)
    }
    weeks.push(week)
  }
  return { gridStart, gridEnd, weeks }
}

function buildPipelineCalendar(params, auth) {
  const view = pipelineView(params, auth)
  const to = validDate(params.get('to')) || displayToday()
  const from = validDate(params.get('from'))
    || (view === 'CALENDAR' ? monthStart(to) : shiftDate(to, -13))
  const end = validDate(params.get('to')) || (view === 'CALENDAR' ? monthEnd(to) : to)
  const roundedTo = end
  const total = Math.round((Date.parse(`${roundedTo}T00:00:00Z`) - Date.parse(`${from}T00:00:00Z`)) / DAY_MS) + 1
  const scanMs = Date.now() - 10 * 60000
  const days = []
  const todayMs = Date.parse(`${displayToday()}T00:00:00Z`)
  for (let i = 0; i < total; i += 1) {
    const date = shiftDate(from, i)
    // index 只由「这一天距今天几天」决定，不能按窗口位置算：
    // 单日接口是 from=to=date（total=1），按位置算 index 永远是 0，
    // 同一个日期在主表是 reingest、点进抽屉却变成 ok，两处状态对不上。
    const ageDays = Math.round((todayMs - Date.parse(`${date}T00:00:00Z`)) / DAY_MS)
    days.push(mockPipelineDay(date, ageDays, scanMs))
  }
  const count = (status) => days.filter((day) => day.overall === status).length
  const todayArrived = days.filter((day) => {
    const arrivedMs = day.cells[0].arrivedMs
    return arrivedMs !== null && displayDateOf(arrivedMs) === displayToday()
  })
  const todayBytes = todayArrived.reduce((sum, day) => sum + (day.cells[0].bytes || 0), 0)
  const todayFiles = todayArrived.reduce((sum, day) => sum + (day.cells[0].files || 0), 0)
  return {
    source: params.get('source') || 'orders',
    from,
    to: roundedTo,
    generatedAt: new Date().toISOString(),
    view,
    warnings: [],
    kpi: {
      today: {
        arrivedBytes: todayBytes,
        arrivedFiles: todayFiles,
        coveredBizDates: todayArrived.length,
        deltaPctVsYesterday: 12.4,
        deltaBasis: 'BYTES'
      },
      range: {
        bizDates: days.length,
        done: count('OK'),
        partial: count('PARTIAL'),
        missing: count('MISSING'),
        noData: count('NO_DATA'),
        unknown: count('UNKNOWN'),
        failedRunDays: days.filter((day) => day.run.failed).length,
        overdue: days.filter((day) => day.overdue).length
      },
      running: 1,
      scan: { lastScannedAt: new Date(scanMs).toISOString(), stale: false }
    },
    days,
    calendar: calendarWeeksOf(days),
    scanReminders: []
  }
}

function buildPipelineDay(rawDate, source) {
  const date = validDate(rawDate) || displayToday()
  const calendar = buildPipelineCalendar(new URLSearchParams({ from: date, to: date, source }))
  const day = calendar.days[0]
  const runId = `mock-run-${date}`
  const started = day.cells[1].lastIngestMs || Date.now() - 3600000
  return {
    date,
    source,
    cells: day.cells,
    latency: day.latency,
    completion: day.completion,
    future: day.future,
    overdue: day.overdue,
    reconcile: day.reconcile,
    scanReminder: null,
    warnings: [],
    runs: [
      {
        runId,
        job: 'transform',
        status: day.run.lastStatus,
        exitCode: day.run.failed ? 1 : 0,
        failureClass: day.run.failed ? 'RETRYABLE' : null,
        durationMs: 15240000,
        startedMs: started,
        finishedMs: day.run.lastFinishedMs,
        message: day.run.failed ? 'SQL 执行失败：读 silver_orders 超时' : 'completed'
      }
    ],
    dq: [
      { check: 'bronze_duplicate_rate', severity: 'WARN', observed: 0.03, threshold: 0.05, passed: true, detail: '3/1200', runId },
      { check: 'silver_unique_order_id', severity: 'ERROR', observed: 0, threshold: 0, passed: true, detail: '0 dup', runId },
      { check: 'gold_net_revenue_consistency', severity: 'ERROR', observed: 0, threshold: 0, passed: !day.run.failed, detail: day.run.failed ? '3 rows diff' : '0 diff', runId }
    ],
    unattributedBronzeRows: day.overall === 'PARTIAL' ? 7 : 0,
    bronzeBatches:
      day.cells[1].lastIngestMs === null
        ? []
        : (() => {
            // 行数与主表的 ODS「×N 批」同源，抽屉不能只有一行而主表说重投过
            const total = day.cells[1].rounds || 1
            return Array.from({ length: total }, (_, i) => {
              const at =
                total === 1
                  ? day.cells[1].lastIngestMs
                  : day.cells[1].firstTimeMs +
                    ((day.cells[1].lastIngestMs - day.cells[1].firstTimeMs) * i) / (total - 1)
              return {
                runId: total === 1 ? runId : `${runId}-b${i + 1}`,
                rows: Math.floor(day.cells[1].ingestRows / total),
                // 一次 ingest 是单条 INSERT + CURRENT_TIMESTAMP()，同 run 所有行的 ingest_time 相同
                firstIngest: new Date(at).toISOString(),
                lastIngest: new Date(at).toISOString()
              }
            })
          })(),
    // 库存扫描是 append-only：每次扫描一行，行身份是扫描而不是到达。
    // 扫描时刻必须晚于到达时刻（先到才可能被扫到）；reingest 形状造出两批不同 arrived_ms，
    // 与 cells[0].firstTimeMs / rounds 同源，否则抽屉里的「几次 / 几批」会和主表对不上。
    landingScans: (() => {
      const arrivedMs = day.cells[0].arrivedMs
      if (arrivedMs === null || arrivedMs === undefined) return []
      const firstArrivedMs = day.cells[0].firstTimeMs ?? arrivedMs
      const scan = (checkedMs, atMs, runId, repeat) => ({
        checkedMs,
        arrivedMs: atMs,
        files: day.cells[0].files,
        bytes: day.cells[0].bytes,
        ready: true,
        reason: null,
        runId,
        repeat
      })
      const rows = []
      if (firstArrivedMs !== arrivedMs) {
        rows.push(scan(firstArrivedMs + 600000, firstArrivedMs, `run-${date}-04-20-3c9b51d7a204`, false))
      }
      rows.push(scan(arrivedMs + 600000, arrivedMs, `run-${date}-05-32-6f1c2a0b9d3e`, false))
      // 同一批文件再扫一次：arrived_ms 没变，是复扫不是又到一批
      rows.push(scan(arrivedMs + 7200000, arrivedMs, `run-${date}-13-12-8a4d7c11e05f`, true))
      return rows
    })(),
    layerWrites: [
      day.cells[2].firstTimeMs
        ? { layer: 'DWD', basis: 'FIRST_DONE', atMs: day.cells[2].firstTimeMs, runId }
        : null,
      day.cells[3].firstTimeMs
        ? { layer: 'ADS', basis: 'FIRST_DONE', atMs: day.cells[3].firstTimeMs, runId }
        : null,
      day.cells[2].lastTimeMs
        ? { layer: 'DWD', basis: 'LAST_WRITE', atMs: day.cells[2].lastTimeMs, runId: null }
        : null,
      day.cells[3].lastTimeMs
        ? { layer: 'ADS', basis: 'LAST_WRITE', atMs: day.cells[3].lastTimeMs, runId: null }
        : null
    ]
      .filter(Boolean)
      .filter(
        (write, index, all) =>
          !all.some(
            (other) =>
              other.layer === write.layer &&
              other.basis === 'FIRST_DONE' &&
              write.basis === 'LAST_WRITE' &&
              other.atMs === write.atMs
          )
      )
      .sort((a, b) => a.atMs - b.atMs),
    nextAction:
      day.overall === 'OK' && !day.overdue
        ? day.reconcile
          ? '该日四层均已处理且对账无残差；无需操作。'
          : '该日四层状态正常，但这一天没有可用的跨层对账（对账查询失败，或该日窗口内没有事件归属）：残差无从判断，别把「没有数字」当成「已经对平」。'
        : `该日存在缺口或残差；先核对根因，再复制执行（只给文本，不在页面触发）：\nbin/dev-batch.sh --job ingest --backfill --logical-date ${date}`
  }
}

/** 开一条 SSE 连接，返回 emit(event, data)；调用方自己负责 res.end() */
function sse(res) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-store',
    Connection: 'keep-alive',
    // 告诉可能存在的中间层别缓冲，否则事件会攒成一团
    'X-Accel-Buffering': 'no'
  })
  return (event, data) => res.write(`event:${event}\ndata:${JSON.stringify(data)}\n\n`)
}

function pick(sql) {
  const s = sql.toLowerCase()
  if (s.includes('gold_daily_revenue') && s.includes('merchant_id')) {
    return queryResult(
      [{ name: 'merchant_id', type: 'varchar' }, { name: 'gmv', type: 'decimal(18,2)' }, { name: 'orders', type: 'bigint' }],
      MERCHANTS.map((m) => [m[0], m[1].toFixed(2), String(m[2])]),
      118
    )
  }
  if (s.includes('gold_daily_revenue')) {
    return queryResult(
      [
        { name: 'dt', type: 'date' },
        { name: 'orders', type: 'bigint' },
        { name: 'gmv', type: 'decimal(18,2)' },
        { name: 'refunded', type: 'decimal(18,2)' },
        { name: 'net_revenue', type: 'decimal(18,2)' }
      ],
      DAILY.map((d) => [d[0], String(d[1]), d[2].toFixed(2), d[3].toFixed(2), d[4].toFixed(2)]),
      187
    )
  }
  return queryResult(
    [
      { name: 'order_id', type: 'varchar' },
      { name: 'merchant_id', type: 'varchar' },
      { name: 'category', type: 'varchar' },
      { name: 'amount', type: 'decimal(12,2)' },
      { name: 'status', type: 'varchar' },
      { name: 'event_time', type: 'timestamp' }
    ],
    ORDERS,
    96
  )
}

/**
 * /api/audit 的假数据：字段形状对齐后端 AuditEvent / AuditController 的响应，
 * 让审计页在没有 lake-service 时也能把列表、调阅、保全三条链路点通。
 */
const AUDIT_EVENTS = [
  {
    at: new Date(Date.now() - 95_000).toISOString(),
    event: 'query.execute',
    actor: 'operator',
    fields: {
      sql_fp: 'a1b2c3d4e5f60718',
      sql_len: '86',
      outcome: 'success',
      rows: '12',
      event_id: '11111111-2222-3333-4444-555555555555'
    }
  },
  {
    at: new Date(Date.now() - 8 * 60_000).toISOString(),
    event: 'semantic.query',
    actor: 'viewer',
    fields: {
      metric: 'gmv',
      outcome: 'success',
      rows: '7',
      event_id: '22222222-2222-3333-4444-555555555555'
    }
  },
  {
    at: new Date(Date.now() - 23 * 60_000).toISOString(),
    event: 'batch.submit',
    actor: 'operator',
    fields: {
      job: 'transform',
      run_id: 'run-20261124-01',
      event_id: '33333333-2222-3333-4444-555555555555'
    }
  },
  {
    at: new Date(Date.now() - 51 * 60_000).toISOString(),
    event: 'auth.denied',
    actor: 'anonymous',
    fields: { path: '/api/audit/sql', reason: 'insufficient-role' }
  }
]

const AUDIT_TEXT = {
  '11111111-2222-3333-4444-555555555555': {
    event_id: '11111111-2222-3333-4444-555555555555',
    actor: 'operator',
    client_ip: '127.0.0.1',
    at_ms: Date.now() - 95_000,
    expires_at: Date.now() + 7 * 24 * 3600_000,
    legal_hold: false,
    key_id: 'v1',
    redacted: true,
    sql: "SELECT dt, merchant_id, gmv\nFROM iceberg.lake.gold_daily_revenue\nWHERE dt = '2026-11-24'\nORDER BY gmv DESC\nLIMIT 12"
  },
  '22222222-2222-3333-4444-555555555555': {
    event_id: '22222222-2222-3333-4444-555555555555',
    actor: 'viewer',
    client_ip: '127.0.0.1',
    at_ms: Date.now() - 8 * 60_000,
    expires_at: Date.now() + 7 * 24 * 3600_000,
    legal_hold: false,
    key_id: 'v1',
    redacted: true,
    sql: "SELECT dt, SUM(gmv) AS gmv\nFROM iceberg.lake.gold_daily_revenue\nWHERE dt BETWEEN '2026-11-18' AND '2026-11-24'\nGROUP BY dt ORDER BY dt"
  }
}

/** 与 application.yml 的静态账号一致；mock 没有鉴权过滤器，这里自己验 Basic 头 */
const DEMO_ACCOUNTS = [
  { username: 'viewer', password: 'viewer', roles: ['QUERY'] },
  { username: 'operator', password: 'operator', roles: ['QUERY', 'BATCH'] },
  { username: 'auditor', password: 'auditor', roles: ['AUDITOR'] },
  { username: 'approver', password: 'approver', roles: ['QUERY', 'EXPORT_APPROVER'] }
]

function mockIdentity(auth) {
  if (typeof auth !== 'string' || !auth.toLowerCase().startsWith('basic ')) return null
  let decoded
  try {
    decoded = Buffer.from(auth.slice(6), 'base64').toString('utf8')
  } catch {
    return null
  }
  const colon = decoded.indexOf(':')
  if (colon < 0) return null
  const user = decoded.slice(0, colon)
  const password = decoded.slice(colon + 1)
  const account = DEMO_ACCOUNTS.find((a) => a.username === user && a.password === password)
  return account ? { user: account.username, roles: account.roles } : null
}

/* ---------- PRD Q7 导出审批 mock 辅助：指纹/鉴权/状态机与真实服务保持同口径 ---------- */

function mockHash(value) {
  return crypto.createHash('sha256').update(String(value)).digest('hex').slice(0, 16)
}

/** 与 SqlGuard.requireReadOnly 同口径的最小规范化：去注释、结尾分号与多余空白 */
function mockNormalizeSql(raw) {
  return String(raw || '')
    .replace(/\/\*[\s\S]*?\*\//g, ' ')
    .replace(/--[^\n]*/g, ' ')
    .trim()
    .replace(/;+\s*$/, '')
    .replace(/\s+/g, ' ')
    .trim()
}

function mockQueryFingerprint(sql) {
  return mockHash(mockNormalizeSql(sql))
}

function mockSemanticFingerprint(body) {
  const metric = body?.metric ?? ''
  const dimensions = [...new Set((body?.dimensions || []).map((v) => (v == null ? '' : String(v))))]
    .sort()
    .join(',')
  const filters = [...new Set((body?.filters || []).map((f) => (f == null ? ''
    : `${f.field ?? ''}=${f.op ?? ''}:${f.value ?? ''}`)))]
    .sort()
    .join(',')
  const limit = body?.limit == null ? '' : String(body.limit)
  const engine = body?.engine == null ? '' : String(body.engine)
  return mockHash(`${metric}\n${dimensions}\n${filters}\n${limit}\n${engine}`)
}

function mockRedactSql(sql) {
  return mockNormalizeSql(sql).replace(/'(?:[^']|'')*'/g, "'***'")
}

function requireMockIdentity(req, res) {
  const identity = mockIdentity(req.headers.authorization)
  if (!identity) {
    send(res, 401, {
      code: 'AUTH_MISSING_CREDENTIALS',
      status: 401,
      message: '需要登录',
      hint: '提供有效的账号凭据后重试',
      details: {},
      traceId: 'mock'
    })
    return null
  }
  return identity
}

function refreshMockApprovalStatus(item) {
  if (item.status === 'APPROVED' && item.expiresMs != null && item.expiresMs <= Date.now()) {
    item.status = 'EXPIRED'
  }
  return item
}

function mockApprovalError(res, status, code, message) {
  return send(res, status, { code, status, message, hint: '', details: {}, traceId: 'mock' })
}

/**
 * 导出审批头校验：对应真实服务 ExportApprovalService.authorize。
 * 先校验审批单存在/归属/类型/状态/时效，再比对请求指纹；缺失与无效分别返回 REQUIRED / INVALID。
 */
function mockFindApprovalForExport(req, res, identity, exportType) {
  const approvalId = String(req.headers['x-export-approval'] || '').trim()
  if (!approvalId) {
    mockApprovalError(res, 403, 'EXPORT_APPROVAL_REQUIRED', '导出需要先获得审批')
    return null
  }
  const approval = mockApprovals.get(approvalId)
  if (!approval) {
    mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '导出审批单无效')
    return null
  }
  refreshMockApprovalStatus(approval)
  if (approval.requester !== identity.user
      || approval.exportType !== exportType
      || approval.decision !== 'APPROVED'
      || (approval.status !== 'APPROVED' && approval.status !== 'EXPIRED')) {
    mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '导出审批单无效')
    return null
  }
  if (approval.status === 'EXPIRED') {
    mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '审批单已过期，请重新申请')
    return null
  }
  return approval
}

function mockCheckApprovalFingerprint(res, approval, requestFp) {
  if (approval.requestFp !== requestFp) {
    mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '审批单与当前导出申请不匹配')
    return false
  }
  return true
}

function mockUtcStamp(ms) {
  const d = new Date(ms)
  const p = (n) => String(n).padStart(2, '0')
  return `${d.getUTCFullYear()}${p(d.getUTCMonth() + 1)}${p(d.getUTCDate())}` +
    `T${p(d.getUTCHours())}${p(d.getUTCMinutes())}${p(d.getUTCSeconds())}Z`
}

/** mock 导出用的水印上下文，字段口径与后端 ExportController.watermark(...) 一致 */
function mockExportWatermark(actor, approval) {
  return {
    actor,
    approver: approval.approver || '',
    approvalId: approval.approvalId,
    exportedAtUtc: mockUtcStamp(Date.now()),
    requestFp: approval.requestFp || '',
    notice: '内部数据 · 仅限授权用途，禁止外传'
  }
}

/* ---------- 经营报表 mock：响应形状对齐 ReportOverviewView / MerchantListView / CategoryListView ---------- */
const REPORT_CATEGORIES = ['3C', 'HOME', 'APPAREL', 'GROCERY', 'BEAUTY', 'FOOD', 'DIGITAL', 'SPORTS', 'BABY', 'BOOKS', 'TOYS', 'OUTDOOR']
const REPORT_DAILY = DAILY
  .map((row) => ({
    dt: row[0],
    orders: row[1],
    gmv: row[2],
    refund: row[3],
    net: row[4]
  }))
  .sort((a, b) => a.dt.localeCompare(b.dt))
const REPORT_LATEST = REPORT_DAILY[REPORT_DAILY.length - 1]?.dt || null

function dayString(start, offset) {
  const date = new Date(`${start}T00:00:00Z`)
  date.setUTCDate(date.getUTCDate() + offset)
  return date.toISOString().slice(0, 10)
}

function roundNumber(value, digits) {
  return Number(value).toFixed(digits)
}

function reportMoney(value) {
  return value === null || value === undefined ? null : roundNumber(value, 2)
}

function reportRatio(numerator, denominator) {
  if (numerator === null || numerator === undefined || !denominator) return null
  return Number(roundNumber(numerator / denominator, 4))
}

function reportDelta(current, previous) {
  if (current === null || previous === null || previous === undefined || Number(previous) === 0) return null
  return Number(roundNumber((current - previous) / Math.abs(previous), 4))
}

function buildReportOverview(body) {
  const hasCustom = Boolean(body.from && body.to)
  const rangeDays = hasCustom ? null : ([7, 30].includes(Number(body.rangeDays)) ? Number(body.rangeDays) : 7)
  const to = hasCustom ? body.to : REPORT_LATEST
  const from = hasCustom ? body.from : dayString(to, -(rangeDays - 1))
  const span = Math.round((Date.parse(`${to}T00:00:00Z`) - Date.parse(`${from}T00:00:00Z`)) / 86400000) + 1
  const previousTo = dayString(from, -1)
  const previousFrom = dayString(from, -span)
  const merchantId = String(body.merchantId || '').trim()
  const category = String(body.category || '').trim()
  const scale = (merchantId ? 0.42 : 1) * (category ? 0.55 : 1)
  const dayMap = new Map(REPORT_DAILY.map((item) => [item.dt, item]))

  const rawRange = (start, end) => {
    const rows = []
    const total = Math.round((Date.parse(`${end}T00:00:00Z`) - Date.parse(`${start}T00:00:00Z`)) / 86400000) + 1
    for (let i = 0; i < total; i++) {
      const dt = dayString(start, i)
      const raw = dayMap.get(dt)
      if (!raw) {
        rows.push({ dt, gmv: null, netRevenue: null, orders: null, buyerVisits: null, refundRate: null })
        continue
      }
      const gmv = raw.gmv * scale
      const refund = raw.refund * scale
      const net = raw.net * scale
      const orders = Math.max(0, Math.round(raw.orders * scale))
      const buyerVisits = Math.max(0, Math.round(raw.orders * 0.62 * scale))
      rows.push({
        dt,
        gmv: reportMoney(gmv),
        netRevenue: reportMoney(net),
        orders,
        buyerVisits,
        refundAmount: refund,
        refundRate: reportRatio(refund, gmv)
      })
    }
    return rows
  }

  const currentRows = rawRange(from, to)
  const previousRows = rawRange(previousFrom, previousTo)
  const sum = (rows, key) => {
    const values = rows.map((row) => row[key]).filter((value) => value !== null && value !== undefined)
    return values.length ? values.reduce((acc, value) => acc + Number(value), 0) : null
  }
  const curGmv = sum(currentRows, 'gmv')
  const curNet = sum(currentRows, 'netRevenue')
  const curOrders = sum(currentRows, 'orders')
  const curBuyers = sum(currentRows, 'buyerVisits')
  const curRefund = currentRows.reduce((acc, row) => acc + (row.refundAmount || 0), 0)
  const prevGmv = sum(previousRows, 'gmv')
  const prevNet = sum(previousRows, 'netRevenue')
  const prevOrders = sum(previousRows, 'orders')
  const prevRefund = previousRows.reduce((acc, row) => acc + (row.refundAmount || 0), 0)
  const days = Math.max(1, span)
  const curRefundRate = reportRatio(curRefund, curGmv)
  const prevRefundRate = reportRatio(prevRefund, prevGmv)
  const deltaPp = curRefundRate === null || prevRefundRate === null
    ? null
    : Number(((curRefundRate - prevRefundRate) * 100).toFixed(2))
  const kpis = {
    gmv: {
      value: reportMoney(curGmv),
      dailyAvg: reportMoney(curGmv === null ? null : curGmv / days),
      previous: reportMoney(prevGmv),
      deltaRatio: reportDelta(curGmv, prevGmv)
    },
    netRevenue: {
      value: reportMoney(curNet),
      dailyAvg: reportMoney(curNet === null ? null : curNet / days),
      previous: reportMoney(prevNet),
      deltaRatio: reportDelta(curNet, prevNet)
    },
    orders: {
      value: curOrders === null ? null : Math.round(curOrders),
      dailyAvg: reportMoney(curOrders === null ? null : curOrders / days),
      previous: prevOrders === null ? null : Math.round(prevOrders),
      deltaRatio: reportDelta(curOrders, prevOrders),
      buyerVisits: curBuyers === null ? null : Math.round(curBuyers),
      buyerVisitsDailyAvg: reportMoney(curBuyers === null ? null : curBuyers / days)
    },
    refundRate: {
      value: curRefundRate,
      previous: prevRefundRate,
      deltaPp
    }
  }
  const merchantPool = merchantId ? [merchantId] : MERCHANTS.slice(0, 5).map((item) => item[0])
  const categoryPool = category ? [category] : REPORT_CATEGORIES.slice(0, 10)
  const merchantTotal = curGmv || 1
  const categoryTotal = curGmv || 1
  const topMerchants = merchantPool.map((id, index) => {
    const gmv = (curGmv || 0) * (0.34 / (index + 1))
    return { merchantId: id, gmv: reportMoney(gmv), share: reportRatio(gmv, merchantTotal) }
  }).slice(0, 5)
  const categories = categoryPool.map((name, index) => {
    const gmv = (curGmv || 0) * (0.16 / (index + 1))
    return { category: name, gmv: reportMoney(gmv), share: reportRatio(gmv, categoryTotal) }
  })
  const hasOther = !category && REPORT_CATEGORIES.length > 10
  const top10Sum = categories.slice(0, 10).reduce((acc, item) => acc + Number(item.gmv || 0), 0)
  const categoryOther = hasOther
    ? {
        gmv: reportMoney(Math.max(0, (curGmv || 0) - top10Sum)),
        share: reportRatio(Math.max(0, (curGmv || 0) - top10Sum), categoryTotal)
      }
    : null
  return {
    from,
    to,
    previousFrom,
    previousTo,
    rangeDays,
    latestDt: REPORT_LATEST,
    dataUpdatedAt: '2026-11-16T02:31:00Z',
    dataLagDays: 0,
    currency: 'CNY',
    kpis,
    trend: currentRows.map((row) => ({
      dt: row.dt,
      gmv: row.gmv,
      netRevenue: row.netRevenue,
      refundRate: row.refundRate
    })),
    topMerchants,
    categories,
    categoryOther,
    daily: currentRows.slice().reverse().map((row) => ({
      dt: row.dt,
      gmv: row.gmv,
      netRevenue: row.netRevenue,
      orders: row.orders,
      buyerVisits: row.buyerVisits,
      refundRate: row.refundRate
    }))
  }
}

function buildReportOptionPage(list, params, defaultLimit) {
  const keyword = String(params.get('keyword') || '').trim().toLowerCase()
  const rawLimit = Number(params.get('limit'))
  const rawOffset = Number(params.get('offset'))
  const limit = Math.min(200, rawLimit > 0 ? rawLimit : defaultLimit)
  const offset = rawOffset > 0 ? rawOffset : 0
  const filtered = keyword ? list.filter((item) => item.toLowerCase().includes(keyword)) : list
  const slice = filtered.slice(offset, offset + limit)
  return { items: slice, hasMore: offset + limit < filtered.length }
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`)
  const p = url.pathname
  const method = req.method

  if (p === '/actuator/health') {
    return send(res, 200, {
      status: 'UP',
      components: { trino: { status: 'UP' }, diskSpace: { status: 'UP' } }
    })
  }

  if (p === '/api/config') return send(res, 200, config)

  if (p === '/api/reports/overview' && method === 'POST') {
    let body = {}
    try {
      body = JSON.parse((await readBody(req)) || '{}')
    } catch {
      body = {}
    }
    return send(res, 200, buildReportOverview(body))
  }

  if (p === '/api/reports/merchants' && method === 'GET') {
    const page = buildReportOptionPage(MERCHANTS.map((item) => item[0]), url.searchParams, 50)
    return send(res, 200, {
      items: page.items.map((merchantId) => ({ merchantId })),
      hasMore: page.hasMore
    })
  }

  if (p === '/api/reports/categories' && method === 'GET') {
    const page = buildReportOptionPage(REPORT_CATEGORIES, url.searchParams, 100)
    return send(res, 200, {
      items: page.items.map((category) => ({ category })),
      hasMore: page.hasMore
    })
  }

  if (p === '/api/pipeline/calendar' && method === 'POST') {
    // 与真实服务一致：参数走 body（CalendarRequest），空值忽略，交给默认口径
    let params = url.searchParams
    try {
      const payload = JSON.parse((await readBody(req)) || '{}')
      params = new URLSearchParams()
      for (const [key, value] of Object.entries(payload)) {
        if (value !== null && value !== undefined && value !== '') params.set(key, String(value))
      }
    } catch { /* 非法 JSON 按空请求处理 */ }
    return send(res, 200, buildPipelineCalendar(params, req.headers.authorization))
  }

  if (p.startsWith('/api/pipeline/days/')) {
    const date = decodeURIComponent(p.slice('/api/pipeline/days/'.length))
    return send(res, 200, buildPipelineDay(date, url.searchParams.get('source') || 'orders'))
  }

  if (p === '/api/tables') {
    return send(res, 200, TABLES)
  }

  // ---- 自助查询门户 P1/P2 mock：历史 / 收藏 / 模板 / 导出 ----
  if (p === '/api/query/history' && method === 'GET') {
    const limit = Number(url.searchParams.get('limit') || 20)
    const offset = Number(url.searchParams.get('cursor') || 0)
    const safeOffset = Number.isFinite(offset) && offset > 0 ? offset : 0
    const favoriteByFp = new Map(mockFavorites.map((f) => [f.sqlFp, f.id]))
    const pageItems = mockHistory.slice(safeOffset, safeOffset + limit)
    const nextOffset = safeOffset + limit
    const items = pageItems.map((item) => ({
      ...item,
      favoriteId: item.sqlFp ? favoriteByFp.get(item.sqlFp) || null : null
    }))
    const nextCursor = nextOffset < mockHistory.length ? String(nextOffset) : null
    // 用 degraded 参数模拟审计库降级：?cursor=2&degraded=1 可联调降级翻页
    const degraded = url.searchParams.get('degraded') === '1'
    return send(res, 200, { items, nextCursor, source: degraded ? 'buffer' : 'db', degraded })
  }
  if (p === '/api/query/favorites' && method === 'GET') {
    return send(res, 200, mockFavorites)
  }
  if (p === '/api/query/favorites' && method === 'POST') {
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 非法 JSON 按空请求处理 */ }
    const sql = String(body.sql || '').trim()
    if (!/^\s*(select|with|show|describe|desc|explain)\b/i.test(sql)) {
      return send(res, 400, { code: 'QUERY_SQL_INVALID', status: 400, message: 'SQL 不合法', hint: '只允许单条只读语句', details: {}, traceId: 'mock' })
    }
    const fp = 'mockfp' + (sql.length.toString(16)) + (mockFavorites.length + 1)
    const existing = mockFavorites.find((f) => f.sql === sql)
    if (existing) return send(res, 200, existing)
    const created = { id: ++mockFavoriteSeq, name: String(body.name || '').trim() || '未命名查询', sqlFp: fp, sql, createdMs: Date.now() }
    mockFavorites.unshift(created)
    return send(res, 200, created)
  }
  if (p.startsWith('/api/query/favorites/') && method === 'DELETE') {
    const rawId = decodeURIComponent(p.slice('/api/query/favorites/'.length))
    const id = Number(rawId)
    const index = mockFavorites.findIndex((f) => f.id === id)
    if (index < 0) return send(res, 404, { code: 'CLIENT_NOT_FOUND', status: 404, message: '没有这个收藏', hint: '', details: { favoriteId: rawId }, traceId: 'mock' })
    mockFavorites.splice(index, 1)
    return send(res, 200, { removed: true, favoriteId: id })
  }
  if (p === '/api/query/templates' && method === 'GET') {
    return send(res, 200, MOCK_TEMPLATES)
  }
  if (p === '/api/query/templates/render' && method === 'POST') {
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 用空对象 */ }
    const template = MOCK_TEMPLATES.find((t) => t.id === body.templateId)
    if (!template) {
      return send(res, 400, { code: 'QUERY_SQL_INVALID', status: 400, message: `没有这个模板: ${body.templateId || ''}`, hint: '', details: {}, traceId: 'mock' })
    }
    return send(res, 200, { templateId: template.id, sql: templateSql(body) })
  }
  if (p === '/api/exports/approvals' && method === 'GET') {
    const identity = requireMockIdentity(req, res)
    if (!identity) return
    const isApprover = identity.roles.includes('EXPORT_APPROVER')
    const limit = Math.min(200, Math.max(1, Number(url.searchParams.get('limit') || 50) || 50))
    const items = [...mockApprovals.values()]
      .map(refreshMockApprovalStatus)
      .filter((item) => isApprover
        ? item.status === 'PENDING' || item.requester === identity.user
        : item.requester === identity.user)
      .sort((left, right) => right.createdMs - left.createdMs)
      .slice(0, limit)
    return send(res, 200, items)
  }
  if (p === '/api/exports/approvals' && method === 'POST') {
    const identity = requireMockIdentity(req, res)
    if (!identity) return
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 用空对象 */ }
    const exportType = String(body.exportType || '').trim().toUpperCase()
    if (exportType !== 'QUERY' && exportType !== 'SEMANTIC') {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '不支持的导出类型')
    }
    const reason = String(body.reason || '').trim()
    if (!reason) {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '申请理由不能为空')
    }
    if (reason.length > 500) {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '申请理由不能超过 500 字符')
    }
    let requestFp
    let requestMeta
    if (exportType === 'QUERY') {
      const normalized = mockNormalizeSql(body.sql)
      if (!normalized || !/^(select|with|show|describe|desc|explain)\b/i.test(normalized)) {
        return send(res, 400, {
          code: 'QUERY_SQL_INVALID', status: 400, message: 'SQL 不合法',
          hint: '只允许单条只读语句', details: {}, traceId: 'mock'
        })
      }
      requestFp = mockQueryFingerprint(body.sql)
      requestMeta = `sql=${mockRedactSql(body.sql)};max_rows=${body.maxRows ?? ''}`.slice(0, 400)
    } else {
      if (!String(body.metric || '').trim()) {
        return send(res, 400, {
          code: 'SEMANTIC_QUERY_INVALID', status: 400, message: '语义导出申请缺少 metric',
          hint: '', details: {}, traceId: 'mock'
        })
      }
      requestFp = mockSemanticFingerprint(body)
      requestMeta = `metric=${body.metric};dimensions=${body.dimensions || []};filters=${body.filters || []};limit=${body.limit ?? ''}`
        .slice(0, 400)
    }
    const approvalId = `mock-${++mockApprovalSeq}`
    const item = {
      approvalId,
      requester: identity.user,
      approver: null,
      exportType,
      requestFp,
      requestMeta,
      reason,
      decision: 'PENDING',
      status: 'PENDING',
      decisionNote: null,
      createdMs: Date.now(),
      decidedMs: null,
      expiresMs: null,
      consumedMs: null
    }
    mockApprovals.set(approvalId, item)
    return send(res, 200, item)
  }
  const decisionMatch = /^\/api\/exports\/approvals\/([^/]+)\/decision$/.exec(p)
  if (decisionMatch && method === 'POST') {
    const identity = requireMockIdentity(req, res)
    if (!identity) return
    if (!identity.roles.includes('EXPORT_APPROVER')) {
      return send(res, 403, {
        code: 'AUTH_INSUFFICIENT_ROLE', status: 403, message: '没有权限',
        hint: '需要 EXPORT_APPROVER 角色', details: {}, traceId: 'mock'
      })
    }
    const item = mockApprovals.get(decodeURIComponent(decisionMatch[1]))
    if (!item) {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_INVALID', '审批单不存在')
    }
    refreshMockApprovalStatus(item)
    if (item.status !== 'PENDING') {
      return mockApprovalError(res, 409, 'EXPORT_APPROVAL_CONFLICT', '审批单已决策或已失效')
    }
    if (item.requester === identity.user) {
      return mockApprovalError(res, 409, 'EXPORT_APPROVAL_CONFLICT', '不能审批自己提交的导出申请')
    }
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 用空对象 */ }
    const approve = body.approve !== false
    const now = Date.now()
    item.decision = approve ? 'APPROVED' : 'REJECTED'
    item.status = item.decision
    item.approver = identity.user
    item.decisionNote = body.note == null ? '' : String(body.note).trim()
    item.decidedMs = now
    item.expiresMs = approve ? now + 1800_000 : null
    return send(res, 200, item)
  }
  if (p === '/api/query/export' && method === 'POST') {
    const identity = requireMockIdentity(req, res)
    if (!identity) return
    if (!String(req.headers['x-export-approval'] || '').trim()) {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_REQUIRED', '导出需要先获得审批')
    }
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 用空对象 */ }
    const approval = mockFindApprovalForExport(req, res, identity, 'QUERY')
    if (!approval) return
    if (!String(body.sql || '').trim()) {
      return send(res, 400, { code: 'QUERY_SQL_INVALID', status: 400, message: 'SQL 不合法', hint: '', details: {}, traceId: 'mock' })
    }
    if (!mockCheckApprovalFingerprint(res, approval, mockQueryFingerprint(body.sql))) return
    approval.status = 'CONSUMED'
    approval.consumedMs = Date.now()
    const result = pick(body.sql)
    const xlsx = buildExportXlsx({
      columns: result.columns,
      rows: result.rows,
      watermark: mockExportWatermark(identity.user, approval),
      sheetName: 'query'
    })
    res.writeHead(200, {
      'Content-Type': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
      'Content-Disposition': 'attachment; filename="query-mock.xlsx"',
      'X-Truncated': 'false',
      'Cache-Control': 'no-store'
    })
    return res.end(xlsx)
  }

  if (p.startsWith('/api/tables/') && p.endsWith('/sample')) {
    const table = decodeURIComponent(p.split('/')[3])
    const limit = Number(url.searchParams.get('limit') || 50)
    const body =
      table === 'gold_daily_revenue'
        ? queryResult(
            [
              { name: 'dt', type: 'date' },
              { name: 'merchant_id', type: 'varchar' },
              { name: 'category', type: 'varchar' },
              { name: 'order_cnt', type: 'bigint' },
              { name: 'buyer_cnt', type: 'bigint' },
              { name: 'gmv', type: 'decimal(18,2)' },
              { name: 'refund_amount', type: 'decimal(18,2)' },
              { name: 'net_revenue', type: 'decimal(18,2)' }
            ],
            DAILY.slice(0, limit).map((d, i) => [
              d[0],
              MERCHANTS[i % MERCHANTS.length][0],
              ['3C', 'HOME', 'APPAREL', 'GROCERY'][i % 4],
              String(d[1]),
              String(Math.round(d[1] * 0.61)),
              d[2].toFixed(2),
              d[3].toFixed(2),
              d[4].toFixed(2)
            ])
          )
        : queryResult(
            [
              { name: 'order_id', type: 'varchar' },
              { name: 'user_id', type: 'varchar' },
              { name: 'merchant_id', type: 'varchar' },
              { name: 'category', type: 'varchar' },
              { name: 'amount', type: 'decimal(12,2)' },
              { name: 'status', type: 'varchar' },
              { name: 'event_time', type: 'timestamp' }
            ],
            ORDERS.slice(0, limit).map((o, i) => [
              o[0],
              `U-${1000 + i}`,
              o[1],
              o[2],
              o[3],
              o[4],
              o[5]
            ])
          )
    return send(res, 200, body)
  }

  // 语义层：口径定义与多引擎 SQL 预览，查询直接复用 pick() 的假数据
  if (p === '/api/semantics' && method === 'GET') {
    return send(res, 200, [
      { name: 'gmv', label: '成交总额', description: '有效订单的 GMV 之和', measure: 'sum(gmv)', source: 'gold_daily_revenue', dimensions: ['dt', 'merchant_id', 'category'] },
      { name: 'orders', label: '有效订单数', description: '计入口径的订单数之和', measure: 'sum(order_cnt)', source: 'gold_daily_revenue', dimensions: ['dt', 'merchant_id', 'category'] },
      { name: 'net_revenue', label: '净收入', description: 'GMV 扣掉退款后的金额之和', measure: 'sum(net_revenue)', source: 'gold_daily_revenue', dimensions: ['dt', 'merchant_id', 'category'] }
    ])
  }
  if (p === '/api/semantics/render' && method === 'POST') {
    let body = {}
    try { body = JSON.parse(await readBody(req) || '{}') } catch { /* 用空对象 */ }
    const q = body.engine === 'spark' ? '`' : '"'
    const sql = `select ${q}dt${q}, sum(gmv) as ${q}gmv${q} from iceberg.lake.gold_daily_revenue group by ${q}dt${q} order by ${q}dt${q} desc limit 500`
    return send(res, 200, { engine: body.engine || 'trino', sql })
  }
  if (p === '/api/semantics/query' && method === 'POST') {
    try { await readBody(req) } catch { /* 忽略 */ }
    return send(res, 200, pick('gold_daily_revenue'))
  }
  if (p === '/api/semantics/export' && method === 'POST') {
    const identity = requireMockIdentity(req, res)
    if (!identity) return
    if (!String(req.headers['x-export-approval'] || '').trim()) {
      return mockApprovalError(res, 403, 'EXPORT_APPROVAL_REQUIRED', '导出需要先获得审批')
    }
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 用空对象 */ }
    const approval = mockFindApprovalForExport(req, res, identity, 'SEMANTIC')
    if (!approval) return
    if (!String(body.metric || '').trim()) {
      return send(res, 400, {
        code: 'SEMANTIC_QUERY_INVALID', status: 400, message: '语义请求不合法',
        hint: '', details: {}, traceId: 'mock'
      })
    }
    if (!mockCheckApprovalFingerprint(res, approval, mockSemanticFingerprint(body))) return
    approval.status = 'CONSUMED'
    approval.consumedMs = Date.now()
    const result = pick('gold_daily_revenue')
    const xlsx = buildExportXlsx({
      columns: result.columns,
      rows: result.rows,
      watermark: mockExportWatermark(identity.user, approval),
      sheetName: 'semantic-query'
    })
    res.writeHead(200, {
      'Content-Type': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
      'Content-Disposition': `attachment; filename="semantic-${String(body.metric).replace(/[^A-Za-z0-9_-]/g, '_')}-mock.xlsx"`,
      'X-Truncated': 'false',
      'Cache-Control': 'no-store'
    })
    return res.end(xlsx)
  }

  if (p === '/api/query/stream' && method === 'POST') {
    let raw = ''
    req.on('data', (c) => (raw += c))
    req.on('end', () => {
      let sql = ''
      try {
        sql = JSON.parse(raw || '{}').sql || ''
      } catch {
        return send(res, 400, { status: 400, error: 'Bad Request', message: '请求体不是合法 JSON', hint: null })
      }
      if (!sql.trim()) {
        return send(res, 400, {
          status: 400,
          error: 'Bad Request',
          message: 'SQL 需为单条只读语句（select/with/show/describe/explain）',
          hint: null
        })
      }

      const body = pick(sql)
      const emit = sse(res)
      let closed = false
      res.on('close', () => (closed = true))

      // 和真后端一样：先发列定义，再把行拆成几批发
      emit('meta', { columns: body.columns })
      const chunks = []
      for (let i = 0; i < body.rows.length; i += 4) chunks.push(body.rows.slice(i, i + 4))

      let i = 0
      const tick = () => {
        if (closed) return
        if (i < chunks.length) {
          emit('rows', { rows: chunks[i++] })
          return setTimeout(tick, 120)
        }
        emit('done', {
          rowCount: body.rowCount,
          truncated: body.truncated,
          elapsedMs: body.elapsedMs,
          stats: body.stats
        })
        res.end()
      }
      setTimeout(tick, 160)
    })
    return
  }

  if (p === '/api/query' && method === 'POST') {
    let raw = ''
    req.on('data', (c) => (raw += c))
    req.on('end', () => {
      let sql = ''
      try {
        sql = JSON.parse(raw || '{}').sql || ''
      } catch {
        return send(res, 400, { status: 400, error: 'Bad Request', message: '请求体不是合法 JSON', hint: null })
      }
      if (!sql.trim()) {
        return send(res, 400, {
          status: 400,
          error: 'Bad Request',
          message: 'SQL 需为单条只读语句（select/with/show/describe/explain）',
          hint: null
        })
      }
      setTimeout(() => send(res, 200, pick(sql)), 260)
    })
    return
  }

  if (p.startsWith('/api/batch/runs/') && p.endsWith('/events')) {
    const id = decodeURIComponent(p.split('/')[4])
    const run = runs.find((r) => r.id === id)
    if (!run) {
      return send(res, 404, { status: 404, error: 'Not Found', message: '没有这个运行记录: ' + id, hint: null })
    }

    const emit = sse(res)
    const lines = TAIL(run.job)
    let sent = 0
    let closed = false
    res.on('close', () => (closed = true))

    emit('status', { run })
    const timer = setInterval(() => {
      if (closed) return clearInterval(timer)
      if (sent < lines.length) {
        emit('log', { lines: [lines[sent++]] })
        return
      }
      // startRun 4s 后把状态改成 SUCCEEDED，这里跟着收尾
      if (run.status === 'RUNNING') return
      emit('end', { run })
      clearInterval(timer)
      res.end()
    }, 350)
    return
  }

  if (p.startsWith('/api/batch/runs/')) {
    const id = decodeURIComponent(p.split('/')[4])
    const run = runs.find((r) => r.id === id)
    if (!run) {
      return send(res, 404, { status: 404, error: 'Not Found', message: '没有这个运行记录: ' + id, hint: null })
    }
    return send(res, 200, { run, tail: TAIL(run.job) })
  }

  if (p === '/api/batch/dependency-graph') {
    const date = url.searchParams.get('date') || utcDay(0)
    const deps = config.batch.dependencies || {}
    const upstreamsOf = (name) => String(deps[name] || '').split(',').map((item) => item.trim()).filter(Boolean)
    const downstreamsOf = (name) => JOBS.filter((job) => upstreamsOf(job.name).includes(name)).map((job) => job.name)
    const succeeded = (name) => runs.some((run) => run.job === name && run.logicalDate === date && run.status === 'SUCCEEDED')
    const chain = []
    const visit = (name, visiting) => {
      if (chain.includes(name) || visiting.has(name)) return
      visiting.add(name)
      upstreamsOf(name).forEach((upstream) => visit(upstream, visiting))
      visiting.delete(name)
      chain.push(name)
    }
    JOBS.forEach((job) => {
      if (upstreamsOf(job.name).length || downstreamsOf(job.name).length) visit(job.name, new Set())
    })
    const edges = []
    const nodes = JOBS.map((job) => {
      const upstreams = upstreamsOf(job.name)
      upstreams.forEach((upstream) => edges.push({ from: upstream, to: job.name }))
      const blockedReasons = upstreams
        .filter((upstream) => !succeeded(upstream))
        .map((upstream) => `前置作业未成功: ${upstream}（date=${date}）`)
      return {
        job: job.name, title: job.title, group: job.group, cliOnly: job.cliOnly,
        featured: job.featured, semantics: job.repeatable ? 'READ_ONLY' : 'WRITE_BUSINESS',
        repeatable: job.repeatable, upstreams, downstreams: downstreamsOf(job.name),
        lockKey: ['init', 'ingest', 'transform', 'quality', 'maintain', 'evolve', 'retention', 'all'].includes(job.name) ? 'orders' : null,
        dependencyReady: blockedReasons.length === 0, blockedReasons,
        succeeded: succeeded(job.name),
        latestRun: runs.find((run) => run.job === job.name && run.logicalDate === date) || null,
        readinessRequired: false, readinessSource: null, qualityGate: job.name === 'show'
      }
    })
    const blockedJobs = nodes.filter((node) => node.blockedReasons.length).map((node) => node.job)
    return send(res, 200, {
      logicalDate: date, chain, nodes, edges,
      gates: [
        { key: 'whitelist', label: '① 白名单', status: 'OK', detail: `可见作业 ${JOBS.length} 个（allowed-jobs）` },
        { key: 'idempotency', label: '② 幂等/运行语义', status: 'OK', detail: '业务写入同日单条；只读/审计类可多次' },
        { key: 'dependency', label: '③ 依赖门', status: blockedJobs.length ? 'BLOCKED' : 'OK', detail: blockedJobs.length ? `阻塞作业：${blockedJobs.join('、')}` : '同逻辑日前置均已成功或无需前置' },
        { key: 'readiness', label: '④ 就绪门', status: 'OFF', detail: 'lake.batch.readiness-jobs 未配置' },
        { key: 'quality_gate', label: '发布质量闸门', status: 'CONFIGURED', detail: '需同逻辑日无 ERROR 级质量失败：show' },
        { key: 'lease', label: '管道租约 orders', status: 'IDLE', detail: '当前空闲' }
      ],
      warnings: []
    })
  }

  if (p === '/api/batch/insights') {
    const rawDays = url.searchParams.get('days')
    if (rawDays !== null && rawDays !== '' && !/^-?\d+$/.test(rawDays)) {
      return send(res, 400, {
        code: 'CLIENT_BAD_REQUEST', status: 400,
        message: '提交参数不合法', hint: 'days 必须为整数', details: {},
        traceId: 'mock-trace'
      })
    }
    const parsedDays = rawDays === null || rawDays === '' ? 7 : Number(rawDays)
    const days = Math.min(90, Math.max(1, parsedDays))
    const to = utcDay(0)
    const from = utcDay(days - 1)
    const terminal = runs.filter((run) =>
      ['SUCCEEDED', 'FAILED', 'TIMEOUT', 'ABORTED'].includes(run.status)
      && run.logicalDate && run.logicalDate >= from && run.logicalDate <= to)
    const aggregate = (list) => {
      const succeeded = list.filter((run) => run.status === 'SUCCEEDED').length
      const failed = list.length - succeeded
      const durations = list.map((run) => run.durationMs).filter((value) => value !== null && value !== undefined)
      const sorted = durations.slice().sort((a, b) => a - b)
      const p95 = sorted.length ? sorted[Math.max(0, Math.ceil(sorted.length * 0.95) - 1)] : null
      return {
        totalRuns: list.length,
        succeededRuns: succeeded,
        failedRuns: failed,
        successRate: list.length ? succeeded / list.length : null,
        averageDurationMs: durations.length ? Math.round(durations.reduce((sum, value) => sum + value, 0) / durations.length) : null,
        p95DurationMs: p95
      }
    }
    const summary = aggregate(terminal)
    const jobs = JOBS.map((job) => {
      const list = terminal.filter((run) => run.job === job.name)
      return { job: job.name, title: job.title, ...aggregate(list) }
    }).filter((item) => item.totalRuns > 0)
    return send(res, 200, {
      windowDays: days, from, to, generatedAt: new Date().toISOString(),
      ...summary,
      retryableFailures: terminal.filter((run) => run.failureClass === 'RETRYABLE').length,
      manualFailures: terminal.filter((run) => run.failureClass === 'MANUAL').length,
      blockingFailures: terminal.filter((run) => run.failureClass === 'BLOCKING').length,
      runningCount: runs.filter((run) => run.status === 'RUNNING').length,
      queuedCount: runs.filter((run) => run.status === 'QUEUED').length,
      jobs, warnings: []
    })
  }

  if (p === '/api/batch/backfill-batches/events') {
    const emit = sse(res)
    res.on('close', () => clearInterval(timer))
    const timer = setInterval(() => {
      emit('batches', { batches: mockBatches, warnings: [] })
      res.write(': ping\n\n')
    }, 2000)
    emit('batches', { batches: mockBatches, warnings: [] })
    return
  }

  if (p === '/api/batch/backfill-batches' && method === 'GET') {
    const limit = Number(url.searchParams.get('limit') || 20) || 20
    return send(res, 200, { batches: mockBatches.slice(0, limit), warnings: [] })
  }

  if (p === '/api/batch/backfill-batches' && method === 'POST') {
    let body = {}
    try { body = JSON.parse((await readBody(req)) || '{}') } catch { /* 空请求 */ }
    const payload = body || {}
    const from = payload.from || utcDay(0)
    const to = payload.to || utcDay(0)
    const deps = config.batch.dependencies || {}
    const chain = []
    const visit = (name, visiting) => {
      if (chain.includes(name) || visiting.has(name)) return
      visiting.add(name)
      String(deps[name] || '').split(',').map((item) => item.trim()).filter(Boolean)
        .forEach((upstream) => visit(upstream, visiting))
      visiting.delete(name)
      chain.push(name)
    }
    visit(payload.job || 'ingest', new Set())
    const totalDays = Math.max(1, Math.round((new Date(`${to}T00:00:00Z`) - new Date(`${from}T00:00:00Z`)) / 86400000) + 1)
    const total = totalDays * chain.length
    const batch = {
      batchId: `bf-mock-${(seq++).toString(16).padStart(6, '0')}`,
      job: payload.job || 'ingest',
      from, to,
      batchKey: payload.batchKey || `bf-${payload.job || 'ingest'}-${from}-${to}`,
      createdBy: 'operator', createdMs: Date.now(), totalDays,
      jobs: chain,
      counts: { total, succeeded: 0, failed: 0, running: 0, queued: 0, pending: total, rejected: 0 },
      days: []
    }
    mockBatches.unshift(batch)
    return send(res, 200, batch)
  }

  if (p === '/api/batch/runs' && method === 'POST') {
    // 与真实服务一致：limit 走 body（RunsRequest），date 暂不参与 mock 的过滤
    let limit = 20
    try {
      const payload = JSON.parse((await readBody(req)) || '{}')
      if (payload.limit !== undefined && payload.limit !== null) limit = Number(payload.limit) || 20
    } catch { /* 非法 JSON 用默认 limit */ }
    return send(res, 200, {
      runs: runs.slice(0, limit),
      history: { status: 'OK', hint: null, table: 'iceberg.ops.batch_runs' }
    })
  }

  if (p.startsWith('/api/batch/') && method === 'POST') {
    const job = decodeURIComponent(p.split('/')[3])
    if (!config.batch.allowedJobs.includes(job)) {
      return send(res, 400, {
        status: 400,
        error: 'Bad Request',
        message: '不允许的作业: ' + job,
        hint: 'allowed = ' + config.batch.allowedJobs.join(', ')
      })
    }
    // 与真实服务一致：提交参数走 body（SubmitRequest），幂等键也在 body 里
    let submitBody = {}
    try { submitBody = JSON.parse((await readBody(req)) || '{}') } catch { /* 空请求 */ }
    const idemKey = submitBody.idempotencyKey || req.headers['idempotency-key']
    if (idemKey) {
      const existingId = idempotency.get(idemKey)
      const existing = existingId && runs.find((r) => r.id === existingId)
      if (existing) return send(res, 202, existing)
    }
    const run = startRun(job)
    if (idemKey) idempotency.set(idemKey, run.id)
    return send(res, 202, run)
  }

  if (p === '/api/auth/session') {
    const identity = mockIdentity(req.headers.authorization)
    return send(res, 200, {
      mode: 'local',
      enabled: true,
      authenticated: !!identity,
      user: identity ? identity.user : null,
      roles: identity ? identity.roles : []
    })
  }

  if (p === '/api/auth/login' && method === 'POST') {
    let body = {}
    try {
      body = JSON.parse((await readBody(req)) || '{}')
    } catch {
      // 非法 JSON 按账号密码错误处理即可
    }
    const account = DEMO_ACCOUNTS.find(
      (a) => a.username === body.username && a.password === body.password
    )
    if (!account) {
      return send(res, 401, {
        status: 401,
        error: 'Unauthorized',
        message: '用户名或密码错误',
        hint: null
      })
    }
    return send(res, 200, { user: account.username, roles: account.roles, mode: 'local' })
  }

  if (p === '/api/audit') {
    const n = Number(url.searchParams.get('limit') || 100)
    const limit = Math.max(1, Math.min(Number.isFinite(n) ? n : 100, 500))
    const actor = url.searchParams.get('actor') || ''
    const event = url.searchParams.get('event') || ''
    const outcome = url.searchParams.get('outcome') || ''
    const eventId = url.searchParams.get('eventId') || ''
    const cursor = url.searchParams.get('cursor') || ''
    const from = url.searchParams.get('from') || ''
    const to = url.searchParams.get('to') || ''
    const fromMs = from ? Date.parse(`${from}T00:00:00Z`) : null
    const toMs = to ? Date.parse(`${to}T00:00:00Z`) + 86400_000 : null
    const cursorMs = cursor ? Number(Buffer.from(cursor, 'base64url').toString().split(':')[0]) : null
    const matched = AUDIT_EVENTS.filter((item) => {
      const fields = item.fields || {}
      const atMs = Date.parse(item.at)
      if (actor && item.actor !== actor) return false
      if (event && item.event !== event) return false
      if (outcome && (fields.outcome || '') !== outcome) return false
      if (eventId && fields.event_id !== eventId) return false
      if (fromMs !== null && atMs < fromMs) return false
      if (toMs !== null && atMs >= toMs) return false
      if (cursorMs !== null && atMs >= cursorMs) return false
      return true
    })
    const page = matched.slice(0, limit)
    const hasMore = matched.length > limit
    const nextCursor = hasMore && page.length
      ? Buffer.from(`${Date.parse(page[page.length - 1].at)}:${(page[page.length - 1].fields || {}).event_id || ''}`)
        .toString('base64url')
      : null
    return send(res, 200, { items: page, nextCursor, source: 'db', degraded: false })
  }

  if (p === '/api/audit/verify') {
    return send(res, 200, {
      ok: true,
      chainsChecked: 1,
      rowsChecked: AUDIT_EVENTS.length,
      chainId: null,
      seq: null,
      expectedHash: null,
      actualHash: null,
      reason: null
    })
  }

  const auditMatch = p.match(/^\/api\/audit\/sql\/([^/]+)(\/hold)?$/)
  if (auditMatch) {
    const eventId = decodeURIComponent(auditMatch[1])
    const record = AUDIT_TEXT[eventId]
    if (!record) {
      return send(res, 404, {
        status: 404,
        error: 'Not Found',
        message: '没有这条查询原文，或保险箱未开启',
        hint: '只有 query.execute / semantic.query 事件在保险箱开启时写原文'
      })
    }
    if (auditMatch[2]) {
      if (method !== 'POST') {
        return send(res, 405, { status: 405, error: 'Method Not Allowed', message: '保全开关用 POST' })
      }
      record.legal_hold = url.searchParams.get('hold') !== 'false'
      return send(res, 200, { event_id: eventId, legal_hold: record.legal_hold })
    }
    // 真实后端每次读取都会再记一条审计，mock 里只把理由打印出来便于联调
    console.log('[mock] audit text access:', eventId, url.searchParams.get('reason'))
    return send(res, 200, { ...record })
  }

  // 静态文件
  const rel = p === '/' ? 'index.html' : p.replace(/^\/+/, '')
  const file = path.join(ROOT, rel)
  if (!file.startsWith(ROOT) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) {
    // 单页应用的前端路由兜底
    if (!p.startsWith('/api')) {
      const fallback = path.join(ROOT, 'ui/index.html')
      if (fs.existsSync(fallback)) return send(res, 200, fs.readFileSync(fallback), 'text/html')
    }
    return send(res, 404, 'Not Found', 'text/plain')
  }
  const ext = path.extname(file)
  const type =
    ext === '.html'
      ? 'text/html'
      : ext === '.js'
        ? 'text/javascript'
        : ext === '.css'
          ? 'text/css'
          : ext === '.svg'
            ? 'image/svg+xml'
            : 'application/octet-stream'
  return send(res, 200, fs.readFileSync(file), type)
})

server.listen(PORT, '127.0.0.1', () => {
  console.log(`[mock] http://127.0.0.1:${PORT}  static=${ROOT}`)
})
