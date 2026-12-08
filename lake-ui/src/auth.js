import { reactive } from 'vue'

const BASE = (import.meta.env.VITE_API_BASE || '').replace(/\/$/, '')
/** 旧版本持久化明文凭据用的键；现在只用于启动时清掉历史残留 */
const STORAGE_KEY = 'lake.auth'

/**
 * 控制台登录态。后端仍是无状态 Basic：登录成功后用户名/口令只留在内存，
 * 每个请求（含 SSE）都显式带 Authorization 头；刷新页面要重新登录。
 *
 * 凭据不写 localStorage / sessionStorage：那里的值对任何页面脚本可读，
 * 一旦有 XSS 就会被持久化窃取。代价是刷新掉登录态，换掉的是凭据落盘风险。
 * 生产应由网关 / IdP 发 HttpOnly Cookie（external 模式），前端根本不碰口令。
 *
 * 不依赖浏览器原生 Basic 弹框有两个原因：
 *   1. 凭据能被「退出」真正清掉（浏览器自己缓存的 Basic 凭据清不掉）；
 *   2. EventSource 不能带头，SSE 改成 fetch 流之后才能走同一套鉴权。
 */
export const auth = reactive({
  /** checking → authenticated / guest */
  status: 'checking',
  user: null,
  roles: [],
  mode: 'local',
  enabled: true,
  /** expired = 凭据失效被登出；logged-out = 主动退出 */
  reason: ''
})

/** 内存中的凭据，不参与渲染，也不持久化 */
let credentials = null

function basic(user, password) {
  const bytes = new TextEncoder().encode(`${user}:${password}`)
  let binary = ''
  bytes.forEach((b) => (binary += String.fromCharCode(b)))
  return 'Basic ' + btoa(binary)
}

/** api.js 用：当前账号的 Basic 头，未登录时返回 null */
export function authHeader() {
  return credentials ? basic(credentials.username, credentials.password) : null
}

function clearCredentials() {
  credentials = null
  try {
    // 清掉旧版本可能留下的明文凭据（STORAGE_KEY 不再写入，只用于清理）
    sessionStorage.removeItem(STORAGE_KEY)
  } catch {
    // 隐私模式下 sessionStorage 可能不可写：内存清掉即可，退出仍然生效
  }
  auth.user = null
  auth.roles = []
}

/** 应用启动：问一次 /api/auth/session；external 模式由网关注入身份，local 模式需要重新登录 */
export async function restore() {
  auth.status = 'checking'
  try {
    const res = await fetch(BASE + '/api/auth/session')
    if (!res.ok) throw new Error(`HTTP ${res.status}`)
    const data = await res.json()
    auth.mode = data.mode || 'local'
    auth.enabled = data.enabled !== false
    if (data.authenticated) {
      auth.user = data.user
      auth.roles = data.roles || []
      auth.status = 'authenticated'
      auth.reason = ''
    } else {
      clearCredentials()
      auth.status = 'guest'
    }
  } catch {
    // 认证端点不可用时不要凭旧凭据假装已登录，回到登录页让页面报错
    clearCredentials()
    auth.status = 'guest'
  }
}

/** 登录：用公开端点校验，绕开鉴权过滤器，失败不会弹浏览器原生登录框 */
export async function login(username, password) {
  const res = await fetch(BASE + '/api/auth/login', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username, password })
  })
  const data = await res.json().catch(() => ({}))
  if (!res.ok) {
    // 登录端点自己解析凭据，不走 api.js；但仍带出 code/traceId 供页面按码分支
    const error = new Error(data.message || data.error || `登录失败（HTTP ${res.status}）`)
    error.code = data.code || ''
    error.status = res.status
    error.traceId = data.traceId || ''
    throw error
  }

  credentials = { username, password }
  auth.mode = data.mode || 'local'
  auth.user = data.user
  auth.roles = data.roles || []
  auth.status = 'authenticated'
  auth.reason = ''
  // 口令只在内存里：不写 sessionStorage / localStorage，XSS 拿不到持久化凭据
}

/** 退出：只清前端凭据（Basic 没有服务端会话），刷新页面也不会自动回来 */
export function logout() {
  clearCredentials()
  auth.status = 'guest'
  auth.reason = 'logged-out'
}

/** 任意受保护接口返回 401：凭据已失效，踢回登录页 */
export function onUnauthorized() {
  if (auth.status === 'authenticated') {
    clearCredentials()
    auth.status = 'guest'
    auth.reason = 'expired'
  }
}
