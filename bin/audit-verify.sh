#!/usr/bin/env bash
# 审计哈希链校验（G04.7 / docs/G04_DESIGN.md §3.7.6）：调 lake-service 的 GET /api/audit/verify。
#
#   bin/audit-verify.sh                                   # 最近 7 天（UTC）
#   bin/audit-verify.sh --from 2026-12-01 --to 2026-12-16 # UTC 日标签：校验 [from 00:00Z, to+1 00:00Z)
#   BASE_URL=http://host:8088 AUDIT_USER=auditor AUDIT_PASS=auditor bin/audit-verify.sh
#   # external 模式：带共享密钥与网关注入的身份头（自动探测 /api/auth/session 的 mode）
#   BASE_URL=http://host:8088 AUDIT_SHARED_SECRET=<secret> AUDIT_USER=auditor bin/audit-verify.sh
#
# 退出码（与 G03 的阻断语义一致）：
#   0 = 链连续；4 = 断链（打印断点的 chain/seq/期望与实际哈希）；2 = 用法或依赖错误；1 = 服务不可达 / 响应异常
#
# 注意：链校验只能发现「库内被改」。没有外部锚点时，拥有超级用户的人可以把整条链重算一遍，
# 所以最小版不能对外宣称防篡改（外部锚点 / WORM 是 G04.7 的后半，见 docs/G04_DESIGN.md §3.7.4）。
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8088}"
AUDIT_USER="${AUDIT_USER:-auditor}"
AUDIT_PASS="${AUDIT_PASS:-auditor}"
AUDIT_SHARED_SECRET="${AUDIT_SHARED_SECRET:-${SMOKE_SHARED_SECRET:-}}"
AUDIT_ROLES="${AUDIT_ROLES:-AUDITOR}"
AUDIT_MODE="${AUDIT_MODE:-auto}"
FROM=""
TO=""
WAIT_SECONDS="${WAIT_SECONDS:-0}"

usage() {
  cat <<'EOF'
用法: bin/audit-verify.sh [--from YYYY-MM-DD] [--to YYYY-MM-DD]

  --from  起始 UTC 日（含）；缺省 = to - 6 天
  --to    结束 UTC 日（含）；缺省 = 今天（UTC）
环境变量: BASE_URL（默认 http://localhost:8088）、AUDIT_USER / AUDIT_PASS（local 模式需 AUDITOR 角色）、
          AUDIT_SHARED_SECRET（external 模式必填，也可用 SMOKE_SHARED_SECRET）、AUDIT_ROLES（默认 AUDITOR）、
          AUDIT_MODE（auto | local | external，默认 auto）
退出码: 0 连续；4 断链；2 用法错误；1 服务不可达或响应异常
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from) FROM="${2:-}"; shift 2 ;;
    --from=*) FROM="${1#--from=}"; shift ;;
    --to) TO="${2:-}"; shift 2 ;;
    --to=*) TO="${1#--to=}"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "未知参数: $1" >&2; usage >&2; exit 2 ;;
  esac
done

command -v curl >/dev/null 2>&1 || { echo "需要 curl" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "需要 python3（解析 JSON）" >&2; exit 2; }

QUERY=""
if [[ -n "${FROM}" ]]; then QUERY="from=${FROM}"; fi
if [[ -n "${TO}" ]]; then QUERY="${QUERY:+${QUERY}&}to=${TO}"; fi
URL="${BASE_URL}/api/audit/verify${QUERY:+?${QUERY}}"

if [[ "${WAIT_SECONDS}" -gt 0 ]]; then
  for ((i = 1; i <= WAIT_SECONDS; i++)); do
    curl -sS -o /dev/null "${BASE_URL}/actuator/health" 2>/dev/null && break
    sleep 1
  done
fi

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# 自动识别服务模式：external 只认共享密钥 + 网关注入身份头，Basic 必然 401
if [[ "${AUDIT_MODE}" == "auto" ]]; then
  session_body="$(curl -sS "${BASE_URL}/api/auth/session" 2>/dev/null || true)"
  AUDIT_MODE="$(printf '%s' "${session_body}" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("mode") or "local")
except Exception:
    print("local")
' 2>/dev/null || echo local)"
fi

AUTH_ARGS=(-u "${AUDIT_USER}:${AUDIT_PASS}")
if [[ "${AUDIT_MODE}" == "external" ]]; then
  if [[ -z "${AUDIT_SHARED_SECRET}" ]]; then
    echo "服务是 external 模式，需要 AUDIT_SHARED_SECRET（或 SMOKE_SHARED_SECRET）与 AUDIT_USER" >&2
    exit 2
  fi
  AUTH_ARGS=(-H "X-Auth-Shared-Secret: ${AUDIT_SHARED_SECRET}"
             -H "X-Forwarded-User: ${AUDIT_USER}"
             -H "X-Forwarded-Roles: ${AUDIT_ROLES}")
fi

code="$(curl -sS -o "${TMP}/body" -w '%{http_code}' "${AUTH_ARGS[@]}" \
  -H 'Accept: application/json' "${URL}" || true)"

if [[ "${code}" == "000" || -z "${code}" ]]; then
  echo "服务不可达: ${URL}" >&2
  exit 1
fi
if [[ "${code}" != "200" ]]; then
  echo "校验请求失败（HTTP ${code}）: $(head -c 400 "${TMP}/body" 2>/dev/null || true)" >&2
  exit 1
fi

python3 - "${TMP}/body" <<'PY'
import json, sys

with open(sys.argv[1], encoding="utf-8") as handle:
    view = json.load(handle)

chains = view.get("chainsChecked", 0)
rows = view.get("rowsChecked", 0)
if view.get("ok"):
    print(f"审计链连续：{chains} 条链 / {rows} 行事件")
    sys.exit(0)

print("审计链断链："
      f" chain={view.get('chainId')}"
      f" seq={view.get('seq')}"
      f" reason={view.get('reason')}"
      f" expected={view.get('expectedHash')}"
      f" actual={view.get('actualHash')}", file=sys.stderr)
sys.exit(4)
PY
