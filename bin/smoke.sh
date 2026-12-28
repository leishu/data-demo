#!/usr/bin/env bash
# lake-service 端到端冒烟：健康检查 / 鉴权 / 安全响应头 / 查询 / SSE / 语义层 / 资产目录 / 质量结果 / 血缘 / 保留审计 / 批作业 / 审计 / 只读守卫 / 指标抓取
#
#   bin/smoke.sh                         # 默认 http://localhost:8088，operator/operator
#   BASE_URL=http://host:8088 bin/smoke.sh
#   SMOKE_BATCH=0 bin/smoke.sh           # 服务关闭了批作业（容器模式）
#
# 依赖：curl、python3（只用来解析 JSON）。失败时非零退出，适合直接放进 CI。
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8088}"
SMOKE_USER="${SMOKE_USER:-operator}"
SMOKE_PASS="${SMOKE_PASS:-operator}"
SMOKE_BATCH="${SMOKE_BATCH:-1}"
WAIT_SECONDS="${WAIT_SECONDS:-90}"

command -v curl >/dev/null 2>&1 || { echo "需要 curl" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "需要 python3（解析 JSON）" >&2; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

PASS=0
FAIL=0

step() { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '  \033[1;32mOK\033[0m   %s\n' "$*"; PASS=$((PASS + 1)); }
bad()  { printf '  \033[1;31mFAIL\033[0m %s\n' "$*"; FAIL=$((FAIL + 1)); }

# 带 Basic 认证的请求；结果体写 ${TMP}/body，stdout 只输出 HTTP 状态码
req() {
  local method="$1" path="$2" body="${3:-}"
  shift 3
  local -a args=(
    -sS -o "${TMP}/body" -w '%{http_code}'
    -X "${method}"
    -u "${SMOKE_USER}:${SMOKE_PASS}"
    -H 'Accept: application/json'
    "$@"
  )
  if [[ -n "${body}" ]]; then
    args+=(-H 'Content-Type: application/json' -d "${body}")
  fi
  curl "${args[@]}" "${BASE_URL}${path}" || true
}

check_code() { # 描述 期望 实际
  if [[ "$2" == "$3" ]]; then
    ok "$1（HTTP $3）"
  else
    bad "$1（期望 HTTP $2，实际 $3）"
  fi
}

check_header() { # 描述 头名 期望片段（空=只要求存在） 头文件
  local name="$2" expect="${3:-}" headers="$4" value=""
  value="$(grep -i "^${name}:" "${headers}" 2>/dev/null | tail -1 | sed "s/^[^:]*:[[:space:]]*//" | tr -d '\r' || true)"
  if [[ -z "${value}" ]]; then
    bad "$1（缺 ${name}）"
  elif [[ -n "${expect}" && "${value}" != *"${expect}"* ]]; then
    bad "$1（${name}=${value} 不含 ${expect}）"
  else
    ok "$1（${name}=${value}）"
  fi
}

json_field() { # 表达式（如 id / run.status），从 stdin 读 JSON
  python3 -c '
import json, sys
value = json.load(sys.stdin)
for part in sys.argv[1].split("."):
    value = value.get(part, {}) if isinstance(value, dict) else {}
print(value if isinstance(value, (str, int, float)) else "")
' "$1" 2>/dev/null || true
}

step "0. 等待服务（${BASE_URL}）"
code=""
for ((i = 1; i <= WAIT_SECONDS; i++)); do
  code="$(curl -sS -D "${TMP}/health.headers" -o "${TMP}/health" -w '%{http_code}' "${BASE_URL}/actuator/health" 2>/dev/null || true)"
  [[ "${code}" == "200" ]] && break
  sleep 1
done
check_code "健康检查可访问" 200 "${code}"
if grep -q '"status":"UP"' "${TMP}/health" 2>/dev/null; then
  ok "健康状态 UP"
else
  bad "健康状态不是 UP：$(head -c 300 "${TMP}/health" 2>/dev/null || true)"
fi

step "1. 鉴权"
code="$(curl -sS -D "${TMP}/unauth.headers" -o "${TMP}/unauth" -w '%{http_code}' "${BASE_URL}/api/config" 2>/dev/null || true)"
check_code "未认证访问 /api/config 被拒" 401 "${code}"
if [[ "$(json_field code <"${TMP}/unauth")" == "AUTH_MISSING_CREDENTIALS" ]]; then
  ok "401 响应带机器可判的 code=AUTH_MISSING_CREDENTIALS"
else
  bad "401 错误体缺 code：$(head -c 300 "${TMP}/unauth" || true)"
fi
check_header "401 响应带 X-Request-Id" X-Request-Id "" "${TMP}/unauth.headers"

step "1.1 错误码契约（401/403/429/400 各一个代表码）"
code="$(curl -sS -D "${TMP}/errors.headers" -o "${TMP}/body" -w '%{http_code}' \
    -u "${SMOKE_USER}:${SMOKE_PASS}" -H 'Accept: application/json' \
    "${BASE_URL}/api/errors" 2>/dev/null || true)"
check_code "GET /api/errors" 200 "${code}"
check_header "200 响应带 X-Request-Id" X-Request-Id "" "${TMP}/errors.headers"
for expected in AUTH_MISSING_CREDENTIALS AUTH_INSUFFICIENT_ROLE AUTH_RATE_LIMITED QUERY_SQL_INVALID; do
  if grep -q "\"code\":\"${expected}\"" "${TMP}/body"; then
    ok "码表含 ${expected}"
  else
    bad "码表缺 ${expected}"
  fi
done
code="$(curl -sS -o "${TMP}/forbidden" -w '%{http_code}' -u 'viewer:viewer' \
    -X POST "${BASE_URL}/api/batch/show" 2>/dev/null || true)"
check_code "viewer 提交批作业被拒" 403 "${code}"
if [[ "$(json_field code <"${TMP}/forbidden")" == "AUTH_INSUFFICIENT_ROLE" ]]; then
  ok "403 响应 code=AUTH_INSUFFICIENT_ROLE"
else
  bad "403 错误体缺 code：$(head -c 300 "${TMP}/forbidden" || true)"
fi

step "1.2 安全响应头（CSP / nosniff / Referrer-Policy）"
check_header "200 响应带 CSP" Content-Security-Policy "default-src 'self'" "${TMP}/health.headers"
check_header "200 响应带 X-Content-Type-Options" X-Content-Type-Options nosniff "${TMP}/health.headers"
check_header "200 响应带 Referrer-Policy" Referrer-Policy no-referrer "${TMP}/health.headers"
check_header "200 响应带 X-Frame-Options" X-Frame-Options DENY "${TMP}/health.headers"
check_header "401 响应同样带 CSP（鉴权失败不漏头）" Content-Security-Policy "frame-ancestors 'none'" "${TMP}/unauth.headers"

step "2. 配置与表清单"
code="$(req GET /api/config "")"
check_code "GET /api/config" 200 "${code}"
if grep -q '"trinoUrl"' "${TMP}/body" && grep -q '"catalog"' "${TMP}/body"; then
  ok "配置回显包含 trinoUrl / catalog"
else
  bad "配置回显字段不完整"
fi

code="$(req GET /api/tables "")"
check_code "GET /api/tables" 200 "${code}"
if grep -q 'silver_orders' "${TMP}/body" && grep -q 'gold_daily_revenue' "${TMP}/body"; then
  ok "表清单包含 silver_orders / gold_daily_revenue"
else
  bad "表清单缺少业务表"
fi

code="$(req GET /api/governance/assets "")"
check_code "GET /api/governance/assets" 200 "${code}"
if grep -q '"owner"' "${TMP}/body" && grep -q '"sensitivityLabel"' "${TMP}/body" \
    && grep -q '"freshness"' "${TMP}/body" && grep -q 'silver_orders' "${TMP}/body"; then
  ok "治理资产含 owner / 敏感级别 / 新鲜度"
else
  bad "治理资产字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req GET "/api/governance/dq?limit=5&offset=0" "")"
check_code "GET /api/governance/dq" 200 "${code}"
if grep -q '"items"' "${TMP}/body" && grep -q '"total"' "${TMP}/body" \
    && grep -q '"offset"' "${TMP}/body"; then
  ok "质量检查接口带分页信封"
else
  bad "质量检查分页字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req GET "/api/governance/dq/latest" "")"
check_code "GET /api/governance/dq/latest" 200 "${code}"
if grep -q '"check"' "${TMP}/body" && grep -q '"passed"' "${TMP}/body"; then
  ok "质量检查最新状态每项一条"
else
  bad "质量检查最新状态字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req GET "/api/governance/lineage?table=gold_daily_revenue&limit=5&offset=0" "")"
check_code "GET /api/governance/lineage" 200 "${code}"
if grep -q '"upstream"' "${TMP}/body" && grep -q '"columns"' "${TMP}/body" \
    && grep -q '"runs"' "${TMP}/body" && grep -q '"total"' "${TMP}/body"; then
  ok "血缘接口含上游与列级声明，最近写入带分页信封"
else
  bad "血缘接口字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req GET "/api/governance/retention?limit=5&offset=0" "")"
check_code "GET /api/governance/retention" 200 "${code}"
if grep -q '"items"' "${TMP}/body" && grep -q '"total"' "${TMP}/body"; then
  ok "保留审计接口带分页信封"
else
  bad "保留审计分页字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

step "3. 同步查询"
code="$(req POST /api/query '{"sql":"select count(*) as c from silver_orders","maxRows":10}')"
check_code "POST /api/query" 200 "${code}"
if grep -Eq '"rowCount":[1-9][0-9]*' "${TMP}/body"; then
  ok "查询返回了结果行"
else
  bad "查询结果 rowCount 为 0：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

step "3.1 自助查询门户 P1/P2（模板 / 收藏 / 历史 / 导出）"
code="$(req GET /api/query/templates "")"
check_code "GET /api/query/templates" 200 "${code}"
if grep -q '"daily_revenue"' "${TMP}/body"; then
  ok "模板目录包含 daily_revenue"
else
  bad "模板目录缺少 daily_revenue：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req POST /api/query/templates/render '{"templateId":"daily_revenue","params":{"from":"2026-12-01","to":"2026-12-07"}}')"
check_code "POST /api/query/templates/render" 200 "${code}"
if grep -q "DATE '2026-12-01'" "${TMP}/body"; then
  ok "模板渲染为安全 DATE 字面量"
else
  bad "模板渲染结果异常：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req POST /api/query/templates/render '{"templateId":"top_merchants","params":{"from":"2026-12-01","to":"2026-12-07","limit":"10"}}')"
check_code "其余模板 top_merchants 渲染" 200 "${code}"
code="$(req POST /api/query/templates/render '{"templateId":"channel_mix","params":{"from":"2026-12-01","to":"2026-12-07","merchant_id":"M001"}}')"
check_code "其余模板 channel_mix 渲染" 200 "${code}"
code="$(req POST /api/query/templates/render '{"templateId":"top_merchants","params":{"from":"2026-12-01","to":"2026-12-07","limit":"0"}}')"
check_code "模板非法参数被拒" 400 "${code}"
if [[ "$(json_field code <"${TMP}/body")" == "QUERY_SQL_INVALID" ]]; then
  ok "非法模板参数 code=QUERY_SQL_INVALID"
else
  bad "非法模板参数错误体缺 code：$(head -c 300 "${TMP}/body" || true)"
fi

code="$(req POST /api/query/favorites '{"sql":"select 1 as one","name":"smoke"}')"
check_code "POST /api/query/favorites" 200 "${code}"
fav_id="$(json_field id <"${TMP}/body")"
if [[ -n "${fav_id}" ]]; then
  ok "收藏创建成功 id=${fav_id}"
else
  bad "收藏响应没有 id"
fi
code="$(req POST /api/query/favorites '{"sql":"select 1 as one;","name":"重复收藏"}')"
check_code "重复收藏幂等" 200 "${code}"
if [[ "$(json_field id <"${TMP}/body")" == "${fav_id}" ]]; then
  ok "重复收藏返回同一 id"
else
  bad "重复收藏返回了不同 id：$(head -c 300 "${TMP}/body" || true)"
fi
code="$(req GET /api/query/favorites "")"
check_code "GET /api/query/favorites" 200 "${code}"
if [[ -n "${fav_id}" ]] && grep -q "${fav_id}" "${TMP}/body"; then
  ok "收藏列表包含刚创建的收藏"
else
  bad "收藏列表缺少刚创建的收藏"
fi

code="$(req GET "/api/query/history?limit=5" "")"
check_code "GET /api/query/history" 200 "${code}"
if grep -q '"items"' "${TMP}/body"; then
  ok "历史接口返回 items 分页"
else
  bad "历史接口字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

step "数据导出审批与水印（PRD Q7）"
code="$(req POST "/api/query/export" '{"sql":"select 1 as one","maxRows":10}')"
check_code "无审批单导出被拒" 403 "${code}"
if grep -q 'EXPORT_APPROVAL_REQUIRED' "${TMP}/body"; then
  ok "拒绝码为 EXPORT_APPROVAL_REQUIRED"
else
  bad "拒绝码不是 EXPORT_APPROVAL_REQUIRED"
fi

code="$(req POST "/api/exports/approvals" \
    '{"exportType":"QUERY","sql":"select 1 as one","maxRows":10,"reason":"smoke 冒烟"}')"
check_code "POST /api/exports/approvals" 200 "${code}"
approval_id="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("approvalId",""))' < "${TMP}/body")"
approval_fp="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("requestFp",""))' < "${TMP}/body")"
if [[ -n "${approval_id}" && -n "${approval_fp}" ]]; then
  ok "导出审批单已创建 ${approval_id:0:8}（请求指纹 ${approval_fp}）"
else
  bad "审批单响应缺少 approvalId/requestFp"
fi

if [[ -n "${approval_id}" ]]; then
  code="$(curl -sS -o "${TMP}/body" -w '%{http_code}' -u 'approver:approver' \
      -H 'Content-Type: application/json' -d '{"approve":true,"note":"smoke 同意"}' \
      "${BASE_URL}/api/exports/approvals/${approval_id}/decision" 2>/dev/null || true)"
  check_code "EXPORT_APPROVER 批准导出" 200 "${code}"

  code="$(curl -sS -D "${TMP}/export.headers" -o "${TMP}/export.xlsx" -w '%{http_code}' \
      -u "${SMOKE_USER}:${SMOKE_PASS}" -H 'Content-Type: application/json' \
      -H "X-Export-Approval: ${approval_id}" \
      -d '{"sql":"select 1 as one","maxRows":10}' \
      "${BASE_URL}/api/query/export" 2>/dev/null || true)"
  check_code "带审批单导出 xlsx" 200 "${code}"
  check_header "导出响应 Content-Type 为 xlsx" Content-Type "spreadsheetml" "${TMP}/export.headers"
  if [[ -s "${TMP}/export.xlsx" ]] && python3 - "${TMP}/export.xlsx" "${approval_id}" "${approval_fp}" "${SMOKE_USER}" <<'XLSX_CHECK'
import re
import sys
import zipfile

path, approval_id, access_fp, actor = sys.argv[1:5]
with zipfile.ZipFile(path) as archive:
    names = set(archive.namelist())
    if 'xl/workbook.xml' not in names:
        raise SystemExit('missing xl/workbook.xml')
    workbook = archive.read('xl/workbook.xml').decode('utf-8')
    hidden = [tag for tag in re.findall(r'<sheet\b[^>]*>', workbook) if '__watermark' in tag]
    if not hidden or 'state="hidden"' not in hidden[0]:
        raise SystemExit('missing hidden __watermark sheet')
    sheet1 = archive.read('xl/worksheets/sheet1.xml').decode('utf-8')
    if '<headerFooter' not in sheet1:
        raise SystemExit('missing visible header/footer watermark')
    for needle in (approval_id, access_fp, actor, 'approver'):
        if needle not in sheet1:
            raise SystemExit(f'visible header/footer missing {needle}')
    core = archive.read('docProps/core.xml').decode('utf-8') if 'docProps/core.xml' in names else ''
    if approval_id not in core or access_fp not in core:
        raise SystemExit('core document properties missing approval id/request_fp')
    shared = archive.read('xl/sharedStrings.xml').decode('utf-8') if 'xl/sharedStrings.xml' in names else ''
    worksheets = ''.join(
        archive.read(name).decode('utf-8')
        for name in sorted(names)
        if name.startswith('xl/worksheets/sheet')
    )
    combined = shared + worksheets
    for needle in (approval_id, access_fp, 'request_fp', actor, 'approver'):
        if needle not in combined:
            raise SystemExit(f'hidden __watermark sheet missing {needle}')
XLSX_CHECK
  then
    ok "导出返回带三层溯源水印的 xlsx（页眉页脚 / 文档属性 / 隐藏 __watermark 表）"
  else
    bad "xlsx 水印校验失败或导出文件为空"
  fi

  code="$(req POST "/api/query/export" '{"sql":"select 1 as one","maxRows":10}' \
      -H "X-Export-Approval: ${approval_id}")"
  check_code "审批单一次性消费后再次导出被拒" 403 "${code}"
fi

if [[ -n "${fav_id}" ]]; then
  code="$(curl -sS -o "${TMP}/cross-delete" -w '%{http_code}' -X DELETE -u 'viewer:viewer' \
      "${BASE_URL}/api/query/favorites/${fav_id}" 2>/dev/null || true)"
  check_code "跨用户删除收藏被拒" 404 "${code}"
  code="$(req DELETE "/api/query/favorites/${fav_id}" "")"
  check_code "DELETE /api/query/favorites/{id}" 200 "${code}"
fi

step "4. 流式查询（SSE）"
if curl -sS -N --max-time 20 -u "${SMOKE_USER}:${SMOKE_PASS}" \
    -H 'Content-Type: application/json' \
    -d '{"sql":"select 1 as one","maxRows":10}' \
    "${BASE_URL}/api/query/stream" >"${TMP}/sse" 2>"${TMP}/sse.err"; then
  if grep -Eq '^event: ?done' "${TMP}/sse"; then
    ok "SSE 收到 done 事件"
  else
    bad "SSE 没有 done 事件：$(head -c 300 "${TMP}/sse" 2>/dev/null || true)"
  fi
else
  bad "SSE 请求失败：$(head -c 300 "${TMP}/sse.err" 2>/dev/null || true)"
fi

step "5. 语义层"
code="$(req POST /api/semantics/render '{"metric":"gmv","dimensions":["dt"],"limit":5}')"
check_code "POST /api/semantics/render" 200 "${code}"
if grep -q '"sql"' "${TMP}/body"; then
  ok "语义层生成了 SQL"
else
  bad "语义层没有返回 SQL"
fi

code="$(req POST /api/semantics/query '{"metric":"gmv","dimensions":["dt"],"limit":5}')"
check_code "POST /api/semantics/query" 200 "${code}"
if grep -Eq '"rowCount":[1-9][0-9]*' "${TMP}/body"; then
  ok "语义查询返回了结果行"
else
  bad "语义查询 rowCount 为 0"
fi

if [[ "${SMOKE_BATCH}" == "1" ]]; then
  step "6. 批作业（show）"
  code="$(req POST /api/batch/show "{\"idempotencyKey\":\"smoke-$(date +%s)-$$\"}")"
  check_code "POST /api/batch/show" 202 "${code}"
  run_id="$(json_field id <"${TMP}/body")"
  if [[ -n "${run_id}" ]]; then
    ok "已排队 runId=${run_id}"
    status=""
    for ((i = 1; i <= 90; i++)); do
      code="$(req GET "/api/batch/runs/${run_id}?tail=5" "")"
      status="$(json_field run.status <"${TMP}/body")"
      [[ "${status}" == "SUCCEEDED" || "${status}" == "FAILED" || "${status}" == "TIMEOUT" ]] && break
      sleep 2
    done
    if [[ "${status}" == "SUCCEEDED" ]]; then
      ok "show 作业执行成功"
    else
      bad "show 作业终态=${status:-未知}（runId=${run_id}）"
    fi
  else
    bad "提交响应里没有 runId"
  fi
else
  step "6. 批作业（跳过：SMOKE_BATCH=0）"
fi

step "6.1 到达与处理监控 / 告警历史 / 回填批次（P1）"
code="$(req POST /api/pipeline/calendar '{}')"
check_code "POST /api/pipeline/calendar 默认窗口" 200 "${code}"
if grep -q '"view":"MATRIX"' "${TMP}/body" && grep -q '"days"' "${TMP}/body" \
    && grep -q '"kpi"' "${TMP}/body"; then
  ok "operator 默认视图 MATRIX 且返回 days/kpi"
else
  bad "日历响应字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(curl -sS -o "${TMP}/viewer-calendar" -w '%{http_code}' -u 'viewer:viewer' \
    -H 'Content-Type: application/json' -d '{}' \
    "${BASE_URL}/api/pipeline/calendar" 2>/dev/null || true)"
check_code "viewer 可访问监控日历" 200 "${code}"
if grep -q '"view":"CALENDAR"' "${TMP}/viewer-calendar"; then
  ok "仅 QUERY 的 viewer 默认视图 CALENDAR"
else
  bad "viewer 默认视图不是 CALENDAR：$(head -c 300 "${TMP}/viewer-calendar" || true)"
fi

code="$(req POST /api/pipeline/calendar '{"from":"2026-01-01","to":"2026-12-31"}')"
check_code "日历跨度超过 92 天被拒" 400 "${code}"
if [[ "$(json_field code <"${TMP}/body")" == "CLIENT_BAD_REQUEST" ]]; then
  ok "跨度超限 code=CLIENT_BAD_REQUEST"
else
  bad "跨度超限错误体缺 code：$(head -c 300 "${TMP}/body" || true)"
fi

code="$(req POST /api/pipeline/calendar '{"view":"BOGUS"}')"
check_code "非法 view 被拒" 400 "${code}"
code="$(req GET "/api/pipeline/days/2026-12-01" "")"
check_code "GET /api/pipeline/days/{date}" 200 "${code}"
if grep -q '"cells"' "${TMP}/body" && grep -q '"nextAction"' "${TMP}/body" \
    && grep -q '"runs"' "${TMP}/body"; then
  ok "单日详情含 cells/runs/nextAction"
else
  bad "单日详情字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi

code="$(req POST /api/pipeline/alerts '{}')"
check_code "POST /api/pipeline/alerts 告警历史" 200 "${code}"
if grep -q '"counts"' "${TMP}/body" && grep -q '"alerts"' "${TMP}/body"; then
  ok "告警历史返回 counts/alerts"
else
  bad "告警历史字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi
code="$(req POST /api/pipeline/alerts/evaluate "")"
check_code "POST /api/pipeline/alerts/evaluate" 200 "${code}"
code="$(curl -sS -o "${TMP}/forbidden-alert" -w '%{http_code}' -u 'viewer:viewer' \
    -X POST "${BASE_URL}/api/pipeline/alerts/evaluate" 2>/dev/null || true)"
check_code "viewer 评估告警被拒" 403 "${code}"
code="$(req POST /api/pipeline/alerts/no-such-alert/ack "")"
check_code "确认不存在的告警返回 404" 404 "${code}"
if [[ "$(json_field code <"${TMP}/body")" == "BATCH_RUN_NOT_FOUND" ]]; then
  ok "告警确认不存在 code=BATCH_RUN_NOT_FOUND"
else
  bad "告警确认不存在错误体缺 code：$(head -c 300 "${TMP}/body" || true)"
fi

code="$(req GET /api/batch/backfill-batches "")"
check_code "GET /api/batch/backfill-batches" 200 "${code}"
if grep -q '"batches"' "${TMP}/body"; then
  ok "回填批次列表返回 batches"
else
  bad "回填批次列表字段不完整：$(head -c 300 "${TMP}/body" 2>/dev/null || true)"
fi
if [[ "${SMOKE_BATCH}" == "1" ]]; then
  code="$(curl -sS -o "${TMP}/forbidden-backfill" -w '%{http_code}' -u 'viewer:viewer' \
      -H 'Content-Type: application/json' \
      -d '{"job":"ingest","from":"2026-12-01","to":"2026-12-01"}' \
      "${BASE_URL}/api/batch/backfill-batches" 2>/dev/null || true)"
  check_code "viewer 创建回填批次被拒" 403 "${code}"
  bf_key="smoke-bf-$(date +%s)-$$"
  code="$(req POST /api/batch/backfill-batches \
      "{\"job\":\"show\",\"from\":\"2026-12-01\",\"to\":\"2026-12-01\",\"batchKey\":\"${bf_key}\"}")"
  check_code "operator 创建回填批次" 200 "${code}"
  batch_id="$(json_field batchId <"${TMP}/body")"
  if [[ -n "${batch_id}" ]]; then
    ok "回填批次已创建 batchId=${batch_id}"
    code="$(req GET /api/batch/backfill-batches "")"
    if grep -q "${batch_id}" "${TMP}/body"; then
      ok "回填批次列表包含新批次"
    else
      bad "回填批次列表缺少 ${batch_id}"
    fi
  else
    bad "创建回填批次响应没有 batchId：$(head -c 300 "${TMP}/body" || true)"
  fi
fi

step "7. 审计与只读守卫"
code="$(req GET "/api/audit?limit=20" "")"
check_code "GET /api/audit" 200 "${code}"
if grep -q 'query.execute' "${TMP}/body"; then
  ok "审计缓冲里能看到 query.execute"
else
  bad "审计缓冲里没有 query.execute"
fi

code="$(req POST /api/query '{"sql":"delete from silver_orders","maxRows":1}')"
check_code "写语句被只读守卫拒绝" 400 "${code}"
if [[ "$(json_field code <"${TMP}/body")" == "QUERY_SQL_INVALID" ]]; then
  ok "400 响应 code=QUERY_SQL_INVALID"
else
  bad "400 错误体缺 code：$(head -c 300 "${TMP}/body" || true)"
fi

step "8. Prometheus 指标抓取"
code="$(curl -sS -o "${TMP}/prom" -w '%{http_code}' -u "${SMOKE_USER}:${SMOKE_PASS}" \
    "${BASE_URL}/actuator/prometheus" 2>/dev/null || true)"
check_code "GET /actuator/prometheus" 200 "${code}"
if grep -q '^lake_query_executed_total' "${TMP}/prom" 2>/dev/null; then
  ok "Prometheus 文本里包含业务指标 lake_query_executed_total"
else
  bad "Prometheus 文本里没有业务指标：$(head -c 300 "${TMP}/prom" 2>/dev/null || true)"
fi

echo
if ((FAIL == 0)); then
  printf '\033[1;32m冒烟通过：%d 项检查\033[0m\n' "${PASS}"
else
  printf '\033[1;31m冒烟失败：%d 通过 / %d 失败\033[0m\n' "${PASS}" "${FAIL}"
  exit 1
fi
