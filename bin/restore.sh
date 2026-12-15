#!/usr/bin/env bash
# 从同批次冷备份恢复（G03_DESIGN §3.2.6 / §5.1 块 3）
#
#   bin/restore.sh --backup <backup_id> --backup-root <dir> --target <isolated-dir> --dry-run
#   bin/restore.sh --backup <backup_id> --backup-root <dir> --target <isolated-dir> --confirm \
#       [--start-service]
#
# 只支持「同批次冷备份」：manifest 的 metadata.metadata_id == metadata.batch == backup_id，
# 且 metadata.dump 指向本目录的 postgres/metastore.dump；跨批次组合直接拒绝（最小实现禁止）。
#
# 步骤：校验 manifest 与 sha256 -> 对象回拷到 <target>/warehouse -> pg_restore 到目标库
#       -> 执行状态重置 SQL（RUNNING→ABORTED+recoverable='Y'，QUEUED→ABORTED+NULL，临时态清零）
#       -> 写恢复报告；可选 --start-service 以 lake.batch.enabled=false 只读启动并做服务侧体检。
# 不跑 Spark 作业（restore-verify 由调用方 / dev-batch 单独触发，见 docs/BACKUP_RESTORE.md）。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

log()  { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[!]\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31m[x]\033[0m %s\n' "$*" >&2; exit 2; }

usage() {
  cat <<'EOF'
用法: bin/restore.sh [选项]

  --backup <id>          备份 ID（与 --backup-root 搭配定位 <root>/<id>/manifest.json）
  --manifest <path>      直接指定 manifest.json 路径（与 --backup 二选一）
  --backup-root <dir>    备份根目录（默认 LAKE_BACKUP_ROOT / platform.backup.target-uri）
  --target <dir>         恢复环境根目录；warehouse 回拷到 <target>/warehouse（最小实现仅本地目录）
  --confirm              显式确认执行（恢复是破坏性操作；没有它不做任何改动）
  --dry-run              只打印计划，不执行
  --conf <file>          配置文件（默认 conf/platform.restore.properties，依次回退 platform.properties(.example)）
  --pg-host/--pg-port/--pg-db/--pg-user
                         目标 Postgres（默认 platform.restore.pg.* -> platform.backup.pg.* -> localhost:5432/metastore）
  --start-service        恢复后以只读模式（LAKE_BATCH_ENABLED=false）启动 lake-service 并体检
  --port <n>             --start-service 时使用的服务端口（默认 8088）

密码用 PGPASSWORD 或 platform.restore.pg.password（回退 platform.backup.pg.password）。
EOF
  exit 2
}

conf_value() {
  local key="$1"
  [[ -f "${CONF}" ]] || return 0
  awk -v key="${key}" '
    /^[[:space:]]*#/ || /^[[:space:]]*$/ { next }
    {
      line = $0
      sub(/^[[:space:]]+/, "", line)
      pos = index(line, "=")
      if (pos == 0) next
      k = substr(line, 1, pos - 1)
      sub(/[[:space:]]+$/, "", k)
      if (k == key) {
        v = substr(line, pos + 1)
        sub(/^[[:space:]]+/, "", v)
        sub(/[[:space:]]+$/, "", v)
        value = v
      }
    }
    END { if (value != "") printf "%s", value }
  ' "${CONF}"
}

first_nonempty() {
  local candidate
  for candidate in "$@"; do
    if [[ -n "${candidate}" ]]; then
      printf '%s' "${candidate}"
      return 0
    fi
  done
  return 0
}

# ---------------------------------------------------------------- 参数
CONF=""
BACKUP_ID=""
MANIFEST_OPT=""
BACKUP_ROOT_OPT=""
TARGET_OPT=""
CONFIRM=0
DRY_RUN=0
START_SERVICE=0
PORT="8088"
PG_HOST_OPT=""
PG_PORT_OPT=""
PG_DB_OPT=""
PG_USER_OPT=""

while (( $# )); do
  case "$1" in
    --backup|--backup-id) BACKUP_ID="${2:-}"; shift 2 ;;
    --manifest)           MANIFEST_OPT="${2:-}"; shift 2 ;;
    --backup-root)        BACKUP_ROOT_OPT="${2:-}"; shift 2 ;;
    --target)             TARGET_OPT="${2:-}"; shift 2 ;;
    --confirm)            CONFIRM=1; shift ;;
    --dry-run)            DRY_RUN=1; shift ;;
    --conf)               CONF="${2:-}"; shift 2 ;;
    --pg-host)            PG_HOST_OPT="${2:-}"; shift 2 ;;
    --pg-port)            PG_PORT_OPT="${2:-}"; shift 2 ;;
    --pg-db)              PG_DB_OPT="${2:-}"; shift 2 ;;
    --pg-user)            PG_USER_OPT="${2:-}"; shift 2 ;;
    --start-service)      START_SERVICE=1; shift ;;
    --port)               PORT="${2:-}"; shift 2 ;;
    -h|--help)            usage ;;
    *) die "未知参数: $1（--help 看用法）" ;;
  esac
done

if [[ -z "${CONF}" ]]; then
  if [[ -f "${REPO_ROOT}/conf/platform.restore.properties" ]]; then
    CONF="${REPO_ROOT}/conf/platform.restore.properties"
  elif [[ -f "${REPO_ROOT}/conf/platform.properties" ]]; then
    CONF="${REPO_ROOT}/conf/platform.properties"
  else
    CONF="${REPO_ROOT}/conf/platform.properties.example"
  fi
fi
[[ -f "${CONF}" ]] || die "配置文件不存在: ${CONF}"

if [[ "${DRY_RUN}" != "1" && "${CONFIRM}" != "1" ]]; then
  warn "恢复是破坏性操作：默认不执行；确认请加 --confirm，预演请加 --dry-run"
  exit 2
fi

TARGET_ROOT="$(first_nonempty "${TARGET_OPT}" "${LAKE_RESTORE_TARGET:-}" "$(conf_value platform.restore.target)")"
[[ -n "${TARGET_ROOT}" ]] || die "缺少恢复目标目录：用 --target 或 platform.restore.target 指定（warehouse 会回拷到 <target>/warehouse）"
if [[ "${TARGET_ROOT}" == s3://* || "${TARGET_ROOT}" == s3a://* ]]; then
  die "最小实现 restore.sh 仅支持本地目录目标（跨区/对象存储恢复需先同步到本地演练环境）"
fi
TARGET_ROOT="${TARGET_ROOT#file://}"
[[ "${TARGET_ROOT}" == /* ]] || TARGET_ROOT="${REPO_ROOT}/${TARGET_ROOT}"
TARGET_ROOT="${TARGET_ROOT%/}"

# 定位 manifest 与备份目录
if [[ -n "${MANIFEST_OPT}" ]]; then
  MANIFEST_PATH="${MANIFEST_OPT#file://}"
  [[ "${MANIFEST_PATH}" == /* ]] || MANIFEST_PATH="${REPO_ROOT}/${MANIFEST_PATH}"
  BACKUP_DIR="$(cd "$(dirname "${MANIFEST_PATH}")" && pwd)"
  MANIFEST_PATH="${BACKUP_DIR}/$(basename "${MANIFEST_PATH}")"
else
  [[ -n "${BACKUP_ID}" ]] || die "需要 --backup <id> 或 --manifest <path>"
  BACKUP_ROOT="$(first_nonempty "${BACKUP_ROOT_OPT}" "${LAKE_BACKUP_ROOT:-}" \
    "$(conf_value platform.backup.target-uri)")"
  if [[ -z "${BACKUP_ROOT}" ]]; then
    MANIFEST_URI="$(conf_value platform.backup.manifest-uri)"
    if [[ "${MANIFEST_URI}" == */latest.json ]]; then
      BACKUP_ROOT="${MANIFEST_URI%/latest.json}"
    fi
  fi
  [[ -n "${BACKUP_ROOT}" ]] || die "缺少备份根目录：用 --backup-root 或 platform.backup.target-uri 指定"
  if [[ "${BACKUP_ROOT}" == s3://* || "${BACKUP_ROOT}" == s3a://* ]]; then
    die "最小实现 restore.sh 仅支持本地备份目录；对象存储备份请先 aws s3 sync 到本地再恢复"
  fi
  BACKUP_ROOT="${BACKUP_ROOT#file://}"
  [[ "${BACKUP_ROOT}" == /* ]] || BACKUP_ROOT="${REPO_ROOT}/${BACKUP_ROOT}"
  BACKUP_ROOT="${BACKUP_ROOT%/}"
  BACKUP_DIR="${BACKUP_ROOT}/${BACKUP_ID}"
  MANIFEST_PATH="${BACKUP_DIR}/manifest.json"
fi
[[ -f "${MANIFEST_PATH}" ]] || die "manifest 不存在: ${MANIFEST_PATH}"
[[ -d "${BACKUP_DIR}/warehouse" ]] || die "备份缺少 warehouse 目录: ${BACKUP_DIR}/warehouse"
DUMP_PATH="${BACKUP_DIR}/postgres/metastore.dump"
[[ -f "${DUMP_PATH}" ]] || die "备份缺少 Postgres dump: ${DUMP_PATH}"

PG_HOST="$(first_nonempty "${PG_HOST_OPT}" "${LAKE_RESTORE_PG_HOST:-}" "$(conf_value platform.restore.pg.host)" "$(conf_value platform.backup.pg.host)" "localhost")"
PG_PORT="$(first_nonempty "${PG_PORT_OPT}" "${LAKE_RESTORE_PG_PORT:-}" "$(conf_value platform.restore.pg.port)" "$(conf_value platform.backup.pg.port)" "5432")"
PG_DB="$(first_nonempty "${PG_DB_OPT}" "${LAKE_RESTORE_PG_DB:-}" "$(conf_value platform.restore.pg.db)" "$(conf_value platform.backup.pg.db)" "metastore")"
PG_USER="$(first_nonempty "${PG_USER_OPT}" "${LAKE_RESTORE_PG_USER:-}" "$(conf_value platform.restore.pg.user)" "$(conf_value platform.backup.pg.user)" "hive")"
PG_PASSWORD="$(first_nonempty "${PGPASSWORD:-}" "$(conf_value platform.restore.pg.password)" "$(conf_value platform.backup.pg.password)" "hive")"
export PGPASSWORD="${PG_PASSWORD}"
[[ "${PG_DB}" =~ ^[A-Za-z0-9_]+$ ]] || die "非法目标库名: ${PG_DB}"

# ---------------------------------------------------------------- manifest 与批次校验
log "校验 manifest（仅支持同批次冷备份）"
ACTUAL_SHA="$(sha256sum "${DUMP_PATH}" | awk '{print $1}')"
MANIFEST_SUMMARY="$(python3 - "${MANIFEST_PATH}" "${ACTUAL_SHA}" "${BACKUP_DIR}" <<'PY'
import json, os, sys
manifest_path, actual_sha, backup_dir = sys.argv[1:]
with open(manifest_path, encoding="utf-8") as handle:
    manifest = json.load(handle)
backup_id = manifest.get("backup_id", "")
metadata = manifest.get("metadata") or {}
postgres = manifest.get("postgres") or {}
if not backup_id:
    raise SystemExit("manifest 缺少 backup_id")
if not metadata.get("metadata_id"):
    raise SystemExit("manifest 缺少 metadata.metadata_id")
if metadata.get("metadata_id") != backup_id or metadata.get("batch") != backup_id:
    raise SystemExit(
        f"跨批次组合未授权：只支持同批次冷备份（metadata_id={metadata.get('metadata_id')} "
        f"batch={metadata.get('batch')} backup_id={backup_id}）")
if metadata.get("dump") != "postgres/metastore.dump" or postgres.get("dump") != "postgres/metastore.dump":
    raise SystemExit("metadata.dump 必须指向本目录的 postgres/metastore.dump")
expected_sha = manifest.get("postgres", {}).get("sha256", "")
if not expected_sha or metadata.get("sha256") != expected_sha:
    raise SystemExit("manifest 的 postgres.sha256 与 metadata.sha256 缺失或不一致")
if actual_sha != expected_sha:
    raise SystemExit(f"dump sha256 不匹配：expected={expected_sha} actual={actual_sha}")
if not manifest.get("tables"):
    raise SystemExit("manifest 缺少 tables（不完整，不允许用于恢复）")
if not manifest.get("metrics"):
    raise SystemExit("manifest 缺少 metrics（不完整，不允许用于恢复验收）")
print(f"{backup_id}\t{metadata.get('metadata_id')}\t{expected_sha}")
PY
)" || die "manifest 校验失败"
IFS=$'\t' read -r MANIFEST_BACKUP_ID MANIFEST_METADATA_ID MANIFEST_SHA <<< "${MANIFEST_SUMMARY}"
if [[ -n "${BACKUP_ID}" && "${MANIFEST_BACKUP_ID}" != "${BACKUP_ID}" ]]; then
  die "备份 ID 不一致：--backup=${BACKUP_ID}，但 manifest 的 backup_id=${MANIFEST_BACKUP_ID}（选错目录或参数）"
fi

log "备份校验通过：backup_id=${MANIFEST_BACKUP_ID} metadata_id=${MANIFEST_METADATA_ID} dump_sha=${MANIFEST_SHA}"

if [[ "${DRY_RUN}" == "1" ]]; then
  cat <<EOF
  dry-run 恢复计划（不执行、不写文件）：
  1) 对象回拷：cp -a ${BACKUP_DIR}/warehouse/. ${TARGET_ROOT}/warehouse/
  2) 恢复 Postgres：pg_restore --no-owner --no-privileges --clean --if-exists --exit-on-error \\
       -h ${PG_HOST} -p ${PG_PORT} -U ${PG_USER} -d ${PG_DB} ${DUMP_PATH}
  3) 重置临时状态：sed 's/\${now_ms}/<now_ms>/g' lake-service/src/main/resources/sql/state/60_restore_reset.sql | psql -d ${PG_DB}
     （RUNNING -> ABORTED + recoverable='Y'；QUEUED -> ABORTED + recoverable=NULL；临时态清零）
  4) 写恢复报告 ${TARGET_ROOT}/restore-report.txt
  5) $(if [[ "${START_SERVICE}" == "1" ]]; then echo "只读启动：LAKE_CONF_FILE=${CONF} LAKE_BATCH_ENABLED=false bin/lake-service.sh start（端口 ${PORT}）并检查 /actuator/health 与 /api/batch/runs"; else echo "只读启动（手工执行）：LAKE_CONF_FILE=${CONF} LAKE_BATCH_ENABLED=false bin/lake-service.sh start"; fi)
EOF
  exit 0
fi

command -v pg_restore >/dev/null 2>&1 || die "缺少命令: pg_restore"
command -v psql >/dev/null 2>&1 || die "缺少命令: psql"
command -v python3 >/dev/null 2>&1 || die "缺少命令: python3"

if [[ -d "${TARGET_ROOT}/warehouse" ]] && [[ -n "$(ls -A "${TARGET_ROOT}/warehouse" 2>/dev/null || true)" ]]; then
  die "目标 warehouse 非空，拒绝覆盖（请用空环境目录）: ${TARGET_ROOT}/warehouse"
fi
mkdir -p "${TARGET_ROOT}/warehouse"

log "回拷 warehouse -> ${TARGET_ROOT}/warehouse"
cp -a "${BACKUP_DIR}/warehouse/." "${TARGET_ROOT}/warehouse/"

log "恢复 Postgres -> ${PG_HOST}:${PG_PORT}/${PG_DB}"
psql_conn() {
  psql -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" "$@"
}
if ! psql_conn -d "${PG_DB}" -Atqc "SELECT 1" >/dev/null 2>&1; then
  log "目标库 ${PG_DB} 不存在，尝试创建（需要 Postgres 连接权限）"
  if ! psql_conn -d postgres -Atqc "CREATE DATABASE \"${PG_DB}\"" >/dev/null 2>&1; then
    die "无法连接或创建目标库 ${PG_DB}：请先建好空库/角色，再重试（G03 §3.2.6 步骤 3）"
  fi
fi
pg_restore --no-owner --no-privileges --clean --if-exists --exit-on-error \
  -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" -d "${PG_DB}" "${DUMP_PATH}"

log "重置临时状态（状态重置 SQL）"
RESET_SQL="${REPO_ROOT}/lake-service/src/main/resources/sql/state/60_restore_reset.sql"
[[ -f "${RESET_SQL}" ]] || die "找不到状态重置 SQL 模板: ${RESET_SQL}"
NOW_MS="$(date -u +%s%3N)"
sed "s/\${now_ms}/${NOW_MS}/g" "${RESET_SQL}" \
  | psql_conn -d "${PG_DB}" -v ON_ERROR_STOP=1 --single-transaction -f - >/dev/null
LEFT_UNFINISHED="$(psql_conn -d "${PG_DB}" -Atqc \
  "SELECT count(*) FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING')")"
RECOVERABLE_ROWS="$(psql_conn -d "${PG_DB}" -Atqc \
  "SELECT count(*) FROM lake_batch.batch_runs WHERE recoverable='Y'")"
[[ "${LEFT_UNFINISHED}" == "0" ]] || die \
  "状态重置后仍有 ${LEFT_UNFINISHED} 个 QUEUED/RUNNING 运行，拒绝继续（检查 60_restore_reset.sql）"
log "状态重置完成：未完成运行=${LEFT_UNFINISHED}，待对账 recoverable='Y'=${RECOVERABLE_ROWS}"

RESTORED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
cat > "${TARGET_ROOT}/restore-report.txt" <<EOF
backup_id: ${MANIFEST_BACKUP_ID}
metadata_id: ${MANIFEST_METADATA_ID}
batch_mode: same-batch
backup_dir: ${BACKUP_DIR}
dump: postgres/metastore.dump
dump_sha256: ${MANIFEST_SHA}
restored_at: ${RESTORED_AT}
target_warehouse: ${TARGET_ROOT}/warehouse
target_postgres: ${PG_HOST}:${PG_PORT}/${PG_DB}
reset_sql_now_ms: ${NOW_MS}
left_unfinished_runs: ${LEFT_UNFINISHED}
recoverable_runs: ${RECOVERABLE_ROWS}
EOF

cat <<EOF

恢复数据已就位：
  warehouse   ${TARGET_ROOT}/warehouse
  postgres    ${PG_HOST}:${PG_PORT}/${PG_DB}
  报告        ${TARGET_ROOT}/restore-report.txt

下一步（按 G03_DESIGN §3.2.6 顺序，先只读校验再切流量）：
  1) 准备恢复环境配置：cp conf/platform.restore.properties.example conf/platform.restore.properties
     （platform.warehouse=${TARGET_ROOT}/warehouse，lake.batch.enabled=false）
  2) 只读启动服务：LAKE_CONF_FILE=${CONF} LAKE_BATCH_ENABLED=false PORT=${PORT} bin/lake-service.sh start
     体检：curl -u operator:operator http://localhost:${PORT}/actuator/health
           curl -u operator:operator -X POST -H 'Content-Type: application/json' \\
                -d '{"limit":5}' http://localhost:${PORT}/api/batch/runs
  3) 只读校验：bin/dev-batch.sh --job restore-verify --manifest ${MANIFEST_PATH} \\
       --conf conf/platform.restore.properties
  4) 再跑 show / verify-sql；校验通过并切流量前不要跑 init / all / maintain / retention --execute
EOF

if [[ "${START_SERVICE}" == "1" ]]; then
  command -v curl >/dev/null 2>&1 || die "缺少命令: curl"
  log "以只读模式启动 lake-service（LAKE_BATCH_ENABLED=false，端口 ${PORT}）"
  LAKE_CONF_FILE="${CONF}" LAKE_BATCH_ENABLED=false PORT="${PORT}" "${REPO_ROOT}/bin/lake-service.sh" start
  health_ok=0
  for _ in $(seq 1 60); do
    if curl -fsS "http://localhost:${PORT}/actuator/health" >/dev/null 2>&1; then
      health_ok=1
      break
    fi
    sleep 2
  done
  [[ "${health_ok}" == "1" ]] || die "服务在预期时间内未就绪：看 logs/lake-service.out"
  log "服务健康检查通过；查询 /api/batch/runs"
  runs_response="$(curl -fsS -u operator:operator -X POST -H 'Content-Type: application/json' \
    -d '{"limit":5}' "http://localhost:${PORT}/api/batch/runs")"
  printf '%s\n' "${runs_response}" | head -c 800
  printf '\n'
  log "服务侧体检通过（只读模式：提交批作业会被 403 拒绝）"
fi
