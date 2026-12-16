#!/usr/bin/env bash
# 安全冒烟（G04_DESIGN §6 第 2 步）：认证头契约 + 可信代理 + 角色允许列表 + 审计分页 + 链校验权限。
#
#   bin/security-smoke.sh                                 # 打本机 8088（自动识别 local / external 模式）
#   BASE_URL=http://host:8088 SMOKE_SHARED_SECRET=<secret> bin/security-smoke.sh
#
# 检查项（按服务当前的 lake.security.mode 自动选）：
#   local    无凭据 401、错误口令 401、伪造身份头不改变身份、审计分页与链校验权限
#   external 无密钥 / 错密钥 / 无身份头全是 401（reason 分别是 missing-shared-secret /
#            bad-shared-secret / missing-identity）、合法密钥 + 身份头 200、
#            未知角色被丢弃、审计 actor 是网关注入的用户、审计 client_ip 归因
#            （SMOKE_TRUSTED_PROXY=1 表示服务把本机当可信代理，期望 forwarded；默认期望 socket）、
#            SMOKE_RATE_LIMIT=1 时额外验「错误密钥连续失败 → 429 AUTH_RATE_LIMITED」（放最后，会锁住本机出口一个窗口）
#   两者都有 limit=500 可用、source=db、超 90 天范围 400 AUDIT_RANGE_TOO_WIDE、链校验 200
#
# 依赖：curl、python3。失败非零退出，可直接进 CI。
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8088}"
USER_NAME="${SMOKE_USER:-viewer}"
USER_PASS="${SMOKE_PASS:-viewer}"
AUDITOR_USER="${SMOKE_AUDITOR_USER:-auditor}"
AUDITOR_PASS="${SMOKE_AUDITOR_PASS:-auditor}"
SHARED_SECRET="${SMOKE_SHARED_SECRET:-}"
WAIT_SECONDS="${WAIT_SECONDS:-60}"
TRUSTED_PROXY="${SMOKE_TRUSTED_PROXY:-0}"
RATE_LIMIT="${SMOKE_RATE_LIMIT:-0}"
RATE_LIMIT_COUNT="${SMOKE_RATE_LIMIT_COUNT:-5}"

command -v curl >/dev/null 2>&1 || { echo "需要 curl" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "需要 python3（解析 JSON）" >&2; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

PASS=0
FAIL=0

step() { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '  \033[1;32mOK\033[0m   %s\n' "$*"; PASS=$((PASS + 1)); }
bad()  { printf '  \033[1;31mFAIL\033[0m %s\n' "$*"; FAIL=$((FAIL + 1)); }

# 裸请求：不自动带任何凭据，结果体写 ${TMP}/body，stdout 只输出 HTTP 状态码
raw() { # method path [curl args...]
  local method="$1" path="$2"
  shift 2
  curl -sS -o "${TMP}/body" -w '%{http_code}' -X "${method}" \
    -H 'Accept: application/json' "$@" "${BASE_URL}${path}" || true
}

check_code() { # 描述 期望 实际
  if [[ "$2" == "$3" ]]; then
    ok "$1（HTTP $3）"
  else
    bad "$1（期望 HTTP $2，实际 $3）"
  fi
}

json_field() { # 表达式（如 code / items.0.actor），从 stdin 读 JSON
  python3 -c '
import json, sys
value = json.load(sys.stdin)
for part in sys.argv[1].split("."):
    if isinstance(value, list):
        value = value[int(part)] if part.isdigit() and int(part) < len(value) else {}
    elif isinstance(value, dict):
        value = value.get(part, {})
    else:
        value = {}
print(value if isinstance(value, (str, int, float, bool)) else "")
' "$1" 2>/dev/null || true
}

# 以某个身份调接口：local 用 Basic；external 用网关身份头（需要 SMOKE_SHARED_SECRET）
call_as() { # 账号 角色列表 path [extra curl args...]
  local user="$1" roles="$2" path="$3"
  shift 3
  if [[ "${MODE}" == "external" ]]; then
    raw GET "${path}" -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H "X-Forwarded-User: ${user}" -H "X-Forwarded-Roles: ${roles}" "$@"
  else
    raw GET "${path}" -u "${user}:$(local_password_for "${user}")" "$@"
  fi
}

local_password_for() { # 演示账号口令与用户名相同（见 docs/SECURITY.md §1）
  case "$1" in
    "${USER_NAME}") echo "${USER_PASS}" ;;
    "${AUDITOR_USER}") echo "${AUDITOR_PASS}" ;;
    *) echo "$1" ;;
  esac
}

step "0. 等待服务（${BASE_URL}）"
code=""
for ((i = 1; i <= WAIT_SECONDS; i++)); do
  code="$(curl -sS -o /dev/null -w '%{http_code}' "${BASE_URL}/actuator/health" 2>/dev/null || true)"
  [[ "${code}" == "200" ]] && break
  sleep 1
done
check_code "健康检查可访问" 200 "${code}"

MODE="$(curl -sS "${BASE_URL}/api/auth/session" 2>/dev/null | json_field mode || true)"
MODE="${MODE:-local}"
printf '  服务安全模式：%s\n' "${MODE}"

if [[ "${MODE}" == "external" ]]; then
  step "1. external 模式：网关头契约（fail-closed 矩阵）"
  if [[ -z "${SHARED_SECRET}" ]]; then
    bad "服务在 external 模式，必须给 SMOKE_SHARED_SECRET 才能验网关契约"
  else
    code="$(raw GET /api/config -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY')"
    check_code "无共享密钥" 401 "${code}"
    if [[ "$(json_field details.reason <"${TMP}/body")" == "missing-shared-secret" ]]; then
      ok "reason=missing-shared-secret"
    else
      bad "缺 reason=missing-shared-secret：$(head -c 300 "${TMP}/body" || true)"
    fi

    code="$(raw GET /api/config -H 'X-Auth-Shared-Secret: not-the-secret' \
      -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY')"
    check_code "错误共享密钥" 401 "${code}"
    if [[ "$(json_field details.reason <"${TMP}/body")" == "bad-shared-secret" ]]; then
      ok "reason=bad-shared-secret"
    else
      bad "缺 reason=bad-shared-secret：$(head -c 300 "${TMP}/body" || true)"
    fi

    code="$(raw GET /api/config -H "X-Auth-Shared-Secret: ${SHARED_SECRET}")"
    check_code "合法密钥但无身份头" 401 "${code}"
    if [[ "$(json_field details.reason <"${TMP}/body")" == "missing-identity" ]]; then
      ok "reason=missing-identity"
    else
      bad "缺 reason=missing-identity：$(head -c 300 "${TMP}/body" || true)"
    fi

    code="$(raw GET /api/config -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY')"
    check_code "合法密钥 + 身份头" 200 "${code}"

    # 未知角色被丢弃：只剩 QUERY 时 /api/config 仍 200，且审计里出现 unknown-role
    code="$(raw GET /api/config -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H 'X-Forwarded-User: bob' -H 'X-Forwarded-Roles: QUERY,SUPERADMIN')"
    check_code "带未知角色仍按合法角色放行" 200 "${code}"

    # 审计 actor 是网关注入的用户：先以 alice 查一次审计（产生 audit.read），再用 auditor 反查
    raw GET '/api/audit?limit=1' -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' >/dev/null
    raw GET '/api/audit?actor=alice&limit=5' -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H "X-Forwarded-User: ${AUDITOR_USER}" -H 'X-Forwarded-Roles: AUDITOR' >/dev/null
    if [[ "$(json_field items.0.actor <"${TMP}/body")" == "alice" ]]; then
      ok "审计 actor 是网关注入的用户（alice）"
    else
      bad "审计 actor 不是网关用户：$(head -c 300 "${TMP}/body" || true)"
    fi

    raw GET '/api/audit?event=auth.denied&limit=20' -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H "X-Forwarded-User: ${AUDITOR_USER}" -H 'X-Forwarded-Roles: AUDITOR' >/dev/null
    if grep -q 'unknown-role' "${TMP}/body"; then
      ok "未知角色记了 auth.denied{reason=unknown-role}"
    else
      bad "审计里没有 unknown-role：$(head -c 300 "${TMP}/body" || true)"
    fi

    code="$(raw GET /api/config -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H 'X-Forwarded-User: alice')"
    check_code "身份头合法但角色为空（需要角色的路径）" 403 "${code}"

    # 真实客户端归因：前置伪造（6.6.6.6, 198.51.100.9）时必须取最右侧非可信跳；
    # 服务没把本机当可信代理（trusted-proxies 默认空）时，客户端自带 X-Forwarded-For 应被忽略
    raw GET '/api/audit?limit=1' -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' \
      -H 'X-Forwarded-For: 6.6.6.6, 198.51.100.9' >/dev/null
    raw GET '/api/audit?event=audit.read&actor=alice&limit=1' -H "X-Auth-Shared-Secret: ${SHARED_SECRET}" \
      -H "X-Forwarded-User: ${AUDITOR_USER}" -H 'X-Forwarded-Roles: AUDITOR' >/dev/null
    resolved_ip="$(json_field items.0.fields.client_ip <"${TMP}/body")"
    resolved_source="$(json_field items.0.fields.client_ip_source <"${TMP}/body")"
    if [[ "${TRUSTED_PROXY}" == "1" ]]; then
      if [[ "${resolved_ip}" == "198.51.100.9" && "${resolved_source}" == "forwarded" ]]; then
        ok "可信代理下 client_ip 取最右侧非可信跳（198.51.100.9 / forwarded）"
      else
        bad "可信代理归因不对：client_ip=${resolved_ip:-空} source=${resolved_source:-空}"
      fi
    else
      if [[ "${resolved_source}" == "socket" && "${resolved_ip}" != "198.51.100.9" ]]; then
        ok "非可信代理下伪造 X-Forwarded-For 被忽略（client_ip=${resolved_ip} / socket）"
      else
        bad "未信任代理却采信了转发头：client_ip=${resolved_ip:-空} source=${resolved_source:-空}"
      fi
    fi
  fi
else
  step "1. local 模式：凭据与伪造头"
  code="$(raw GET /api/config)"
  check_code "无凭据访问 /api/config" 401 "${code}"

  code="$(raw GET /api/config -u "$(printf '%s:%s' "${USER_NAME}" wrong-password)")"
  check_code "错误口令访问 /api/config" 401 "${code}"

  code="$(raw GET /api/config -u "$(printf '%s:%s' "${USER_NAME}" "${USER_PASS}")" \
    -H 'X-Forwarded-User: admin' -H 'X-Forwarded-Roles: OPS')"
  check_code "合法 Basic + 伪造身份头仍放行（身份只来自凭据）" 200 "${code}"

  code="$(raw GET /api/audit/verify -u "$(printf '%s:%s' "${USER_NAME}" "${USER_PASS}")")"
  check_code "非 AUDITOR 调链校验端点" 403 "${code}"
fi

step "2. 审计分页与链校验"
code="$(call_as "${AUDITOR_USER}" AUDITOR '/api/audit?limit=500')"
check_code "limit=500 可用" 200 "${code}"
if [[ "$(json_field source <"${TMP}/body")" == "db" ]]; then
  ok "source=db"
else
  bad "source 不是 db：$(json_field source <"${TMP}/body")"
fi

code="$(call_as "${AUDITOR_USER}" AUDITOR '/api/audit?limit=2')"
first_id="$(json_field items.0.fields.event_id <"${TMP}/body")"
cursor="$(json_field nextCursor <"${TMP}/body")"
if [[ -n "${cursor}" ]]; then
  code="$(call_as "${AUDITOR_USER}" AUDITOR "/api/audit?limit=2&cursor=${cursor}")"
  check_code "按 nextCursor 翻页" 200 "${code}"
  next_id="$(json_field items.0.fields.event_id <"${TMP}/body")"
  if [[ -n "${next_id}" && "${next_id}" != "${first_id}" ]]; then
    ok "翻页无重复（${first_id} → ${next_id}）"
  else
    bad "翻页重复：${first_id} → ${next_id:-空}"
  fi
else
  printf '  \033[1;33mSKIP\033[0m 只有一页，翻页检查跳过\n'
fi

code="$(call_as "${AUDITOR_USER}" AUDITOR '/api/audit?from=2020-01-01&to=2026-12-31')"
check_code "超 90 天范围" 400 "${code}"
if [[ "$(json_field code <"${TMP}/body")" == "AUDIT_RANGE_TOO_WIDE" ]]; then
  ok "code=AUDIT_RANGE_TOO_WIDE"
else
  bad "错误码不是 AUDIT_RANGE_TOO_WIDE：$(head -c 300 "${TMP}/body" || true)"
fi

code="$(call_as "${AUDITOR_USER}" AUDITOR '/api/audit/verify')"
check_code "AUDITOR 调链校验端点" 200 "${code}"
if [[ "$(json_field ok <"${TMP}/body")" == "True" ]]; then
  ok "审计链连续"
else
  bad "审计链校验未通过：$(head -c 300 "${TMP}/body" || true)"
fi

# 放最后：一旦触发限速，本机出口在失败窗口（默认 60s）内会被继续拒绝，不影响前面的检查
if [[ "${MODE}" == "external" && "${RATE_LIMIT}" == "1" && -n "${SHARED_SECRET}" ]]; then
  step "3. 错误共享密钥限速（窗口内触发 429）"
  for ((i = 1; i <= RATE_LIMIT_COUNT; i++)); do
    raw GET /api/config -H 'X-Auth-Shared-Secret: wrong-secret' \
      -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY' >/dev/null || true
  done
  code="$(raw GET /api/config -H 'X-Auth-Shared-Secret: wrong-secret' \
    -H 'X-Forwarded-User: alice' -H 'X-Forwarded-Roles: QUERY')"
  check_code "错误密钥连续失败 ${RATE_LIMIT_COUNT} 次后被限速" 429 "${code}"
  if [[ "$(json_field code <"${TMP}/body")" == "AUTH_RATE_LIMITED" ]]; then
    ok "code=AUTH_RATE_LIMITED"
  else
    bad "错误码不是 AUTH_RATE_LIMITED：$(head -c 300 "${TMP}/body" || true)"
  fi
  printf '  注意：本机出口在失败窗口（lake.security.auth-failure-window-seconds，默认 60s）内会被继续拒绝（429）\n'
fi

echo
if ((FAIL == 0)); then
  printf '\033[1;32m安全冒烟通过：%d 项检查\033[0m\n' "${PASS}"
else
  printf '\033[1;31m安全冒烟失败：%d 通过 / %d 失败\033[0m\n' "${PASS}" "${FAIL}"
  exit 1
fi
