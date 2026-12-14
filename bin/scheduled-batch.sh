#!/usr/bin/env bash
# 外部调度器（Airflow / DolphinScheduler / crontab）触发 lake-service 批作业。
#
# 约定：一次逻辑运行 = (job, 逻辑日期, 运行类型)，用确定性 Idempotency-Key 去重；
# 但「业务写入」与「只读/审计」不一样：前者的重复提交应该命中同一条运行，
# 后者每次调度都该是一次新运行（否则第二次会被当成重放、什么也不做）。
# 脚本按服务端 /api/config 下发的 batch.jobs[].repeatable 自动决定发不发键，不用调度侧再维护一张表。
# 默认等到终态再退出，退出码可直接被调度器当任务状态：
#   0 成功 / 1 作业失败(MANUAL) / 2 参数或配置错误 / 3 可重试(RETRYABLE) / 4 阻断(BLOCKING)
#
#   bin/scheduled-batch.sh --job ingest --date 2026-11-22 --wait --timeout 3600
#   bin/scheduled-batch.sh --job ingest --date 2026-11-22 --kind backfill --wait
#   bin/scheduled-batch.sh --job maintain --date '{{ ds }}' --wait   # Airflow 传入逻辑日期
#   bin/scheduled-batch.sh --job show --dry-run                      # 只打印将发出的请求，不联网
#   bin/scheduled-batch.sh --job quality --wait                       # 每小时跑一次也每次真跑
#   bin/scheduled-batch.sh --job readiness-scan --wait --timeout 900  # 每 6 小时刷落地库存（观测链路）
#
# 环境变量：LAKE_BASE_URL / LAKE_SCHED_USER / LAKE_SCHED_PASSWORD / LAKE_SCHED_POLL
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_URL="${LAKE_BASE_URL:-http://localhost:8088}"
SCHED_USER="${LAKE_SCHED_USER:-operator}"
SCHED_PASS="${LAKE_SCHED_PASSWORD:-operator}"
POLL_SECONDS="${LAKE_SCHED_POLL:-5}"

JOB=""
LOGICAL_DATE="$(date -u +%F)"
DATE_GIVEN=0
RUN_KIND="daily"
WAIT=1
TIMEOUT=1800
DRY_RUN=0

usage() {
  cat <<'EOF'
用法: bin/scheduled-batch.sh --job <job> [选项]

  --job <job>          作业名（白名单：init / ingest / transform / maintain / quality / readiness / readiness-scan / show ...）
  --date <YYYY-MM-DD>  逻辑日期，用于生成幂等键；默认今天（UTC）
  --kind <daily|backfill>  运行类型，默认 daily；backfill 必须带 --date
  --wait               等到终态再退出（默认）
  --no-wait            提交后立即返回 0，不等待
  --timeout <秒>       等终态的最长秒数（默认 1800）
  --poll <秒>          查询间隔（默认 5，也可用 LAKE_SCHED_POLL）
  --dry-run            只打印请求摘要，不联网

环境变量：LAKE_BASE_URL / LAKE_SCHED_USER / LAKE_SCHED_PASSWORD

退出码：0 成功；1 作业失败(MANUAL)或请求被拒绝；2 参数错误；
        3 可重试(RETRYABLE，含队列满/服务暂不可用)；4 阻断(BLOCKING，含前置未满足/数据未就绪)
EOF
  exit 2
}

die() { echo "错误: $*" >&2; exit 2; }

# 这个作业能不能在同一逻辑日重复执行？答案只从服务端要，脚本不维护第二份作业清单。
# 查不到（离线、权限不足、服务端还是老版本）就返回非 0，调用方退回「带幂等键」的老行为。
job_is_repeatable() {
  local job="${1:-}"
  command -v curl >/dev/null 2>&1 || return 1
  command -v python3 >/dev/null 2>&1 || return 1
  local body
  body="$(curl -sS --max-time 5 -u "${SCHED_USER}:${SCHED_PASS}" -H 'Accept: application/json' \
      "${BASE_URL%/}/api/config" 2>/dev/null || true)"
  [[ -n "${body}" ]] || return 1
  printf '%s' "${body}" | python3 -c '
import json, sys
job = sys.argv[1]
try:
    jobs = json.load(sys.stdin).get("batch", {}).get("jobs", [])
except Exception:
    sys.exit(1)
for item in jobs:
    if item.get("name") == job:
        print("yes" if item.get("repeatable") else "no")
        sys.exit(0)
sys.exit(1)
' "${job}"
}

while (( $# )); do
  case "$1" in
    --job)      JOB="${2:-}"; shift 2 ;;
    --date)     LOGICAL_DATE="${2:-}"; DATE_GIVEN=1; shift 2 ;;
    --kind)     RUN_KIND="${2:-}"; shift 2 ;;
    --wait)     WAIT=1; shift ;;
    --no-wait)  WAIT=0; shift ;;
    --timeout)  TIMEOUT="${2:-}"; shift 2 ;;
    --poll)     POLL_SECONDS="${2:-}"; shift 2 ;;
    --dry-run)  DRY_RUN=1; shift ;;
    -h|--help)  usage ;;
    *) die "未知参数: $1" ;;
  esac
done

[[ -n "${JOB}" ]] || die "缺少 --job"
[[ "${JOB}" =~ ^[a-zA-Z0-9_-]+$ ]] || die "非法作业名: ${JOB}"
[[ "${RUN_KIND}" != "backfill" || "${DATE_GIVEN}" == "1" ]] || die "backfill 必须显式带 --date"
[[ "${LOGICAL_DATE}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "非法逻辑日期（要 YYYY-MM-DD）: ${LOGICAL_DATE}"
[[ "${RUN_KIND}" == "daily" || "${RUN_KIND}" == "backfill" ]] || die "非法运行类型: ${RUN_KIND}"
[[ "${TIMEOUT}" =~ ^[1-9][0-9]*$ ]] || die "非法超时: ${TIMEOUT}"
[[ "${POLL_SECONDS}" =~ ^[1-9][0-9]*$ ]] || die "非法轮询间隔: ${POLL_SECONDS}"

# 推导幂等键：daily → lake-<job>-<date>；backfill → lake-backfill-<job>-<date>
if [[ "${RUN_KIND}" == "backfill" ]]; then
  IDEM_KEY="lake-backfill-${JOB}-${LOGICAL_DATE}"
else
  IDEM_KEY="lake-${JOB}-${LOGICAL_DATE}"
fi
# 可重复执行的作业（show / quality / readiness / init …）只在这个键被显式传出去时才会重放，
# 所以按服务端下发的语义决定要不要带这个键（进 body 的 idempotencyKey）；查不到就退回老行为（带键，宁保守）。
if [[ "${DRY_RUN}" != "1" ]] && [[ "$(job_is_repeatable "${JOB}" || true)" == "yes" ]]; then
  IDEM_KEY=""
fi
URL="${BASE_URL%/}/api/batch/${JOB}"

if [[ "${DRY_RUN}" == "1" ]]; then
  cat <<EOF
job=${JOB}
logical_date=${LOGICAL_DATE}
run_kind=${RUN_KIND}
idempotency_key=${IDEM_KEY}
key_policy=可重复执行的作业实际不发键（见 /api/config 的 repeatable；--dry-run 不联网，按派生值展示）
url=${URL}
wait=${WAIT} timeout=${TIMEOUT}s poll=${POLL_SECONDS}s
EOF
  exit 0
fi

command -v curl >/dev/null 2>&1 || die "需要 curl"
command -v python3 >/dev/null 2>&1 || die "需要 python3（解析 JSON）"

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# 提交：业务参数走 JSON body（submit 请求类）。
# 独占语义带 idempotencyKey（同一 (job, date, kind) 重试不会重复跑）；
# 可重复执行的作业不带键，每次调度都是一条新运行记录。
# 值用 python3 序列化成 JSON，避免配置里的特殊字符破坏 body。
submit_body="$(IDEM_KEY="${IDEM_KEY}" LOGICAL_DATE="${LOGICAL_DATE}" RUN_KIND="${RUN_KIND}" \
    python3 -c 'import json,os; d={"logicalDate":os.environ["LOGICAL_DATE"],"runKind":os.environ["RUN_KIND"]}; k=os.environ["IDEM_KEY"]; k and d.update(idempotencyKey=k); print(json.dumps(d))')"

code="$(curl -sS -o "${TMP}/submit.json" -w '%{http_code}' \
    -u "${SCHED_USER}:${SCHED_PASS}" -X POST \
    -H 'Accept: application/json' -H 'Content-Type: application/json' \
    -d "${submit_body}" \
    "${URL}" 2>"${TMP}/submit.err" || true)"
if [[ "${code}" != "202" ]]; then
  echo "提交失败（HTTP ${code}，key=${IDEM_KEY:-无}）: $(cat "${TMP}/submit.json" "${TMP}/submit.err" 2>/dev/null | head -c 500)" >&2
  # 队列满/状态库/网关抖动是可恢复的，交给调度器按 RETRYABLE 重试；
  # 400 是作业名/幂等键/日期不合法，2 比 1 更能让人看出是参数问题；
  # 409 是前置作业未完成或数据未就绪，属于 BLOCKING，盲目重试不会变好。
  case "${code}" in
    ""|000|429|503|5[0-9][0-9]) exit 3 ;;
    400) exit 2 ;;
    409) exit 4 ;;
    *) exit 1 ;;
  esac
fi

run_id="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("id", ""))' <"${TMP}/submit.json" 2>/dev/null || true)"
if [[ -z "${run_id}" ]]; then
  echo "提交成功但响应里没有 runId: $(head -c 500 "${TMP}/submit.json")" >&2
  exit 1
fi
echo "已提交 job=${JOB} date=${LOGICAL_DATE} kind=${RUN_KIND} runId=${run_id} key=${IDEM_KEY:-无（每次新运行）}"

if [[ "${WAIT}" == "0" ]]; then
  exit 0
fi

deadline=$(( $(date +%s) + TIMEOUT ))
while :; do
  code="$(curl -sS -o "${TMP}/run.json" -w '%{http_code}' \
      -u "${SCHED_USER}:${SCHED_PASS}" -H 'Accept: application/json' \
      "${BASE_URL%/}/api/batch/runs/${run_id}?tail=20" 2>"${TMP}/run.err" || true)"
  if [[ "${code}" != "200" ]]; then
    echo "查询运行状态失败（HTTP ${code}）: $(head -c 500 "${TMP}/run.json" "${TMP}/run.err" 2>/dev/null)" >&2
    # 404/鉴权/参数错误重试也不会变好；其余（网关 5xx、服务重启、连接中断）继续等到超时，
    # 避免 lake-service 短暂抖动把还在跑的作业判成 MANUAL。
    case "${code}" in
      400|401|403|404|409) exit 1 ;;
    esac
    if (( $(date +%s) >= deadline )); then
      echo "等待运行状态超时（${TIMEOUT}s）runId=${run_id}" >&2
      exit 3
    fi
    sleep "${POLL_SECONDS}"
    continue
  fi
  status="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("run", {}).get("status", ""))' <"${TMP}/run.json" 2>/dev/null || true)"
  case "${status}" in
    SUCCEEDED)
      echo "作业成功 runId=${run_id}"
      exit 0
      ;;
    FAILED|TIMEOUT|ABORTED)
      failure_class="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("run", {}).get("failureClass", ""))' <"${TMP}/run.json" 2>/dev/null || true)"
      echo "作业${status} runId=${run_id} failureClass=${failure_class}" >&2
      python3 -c 'import json,sys; d=json.load(sys.stdin); print("message:", d.get("run",{}).get("message","")); print("--- 日志尾部 ---"); print("\n".join(d.get("tail", [])))' <"${TMP}/run.json" >&2 || true
      # 按失败分级映射退出码：RETRYABLE→3，BLOCKING→4，其余→1
      case "${failure_class}" in
        RETRYABLE) exit 3 ;;
        BLOCKING)  exit 4 ;;
        *)         exit 1 ;;
      esac
      ;;
  esac
  if (( $(date +%s) >= deadline )); then
    echo "等待终态超时（${TIMEOUT}s）runId=${run_id} status=${status}" >&2
    exit 1
  fi
  sleep "${POLL_SECONDS}"
done
