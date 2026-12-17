#!/usr/bin/env bash
# 冷备份 / 高频元数据点（G03_DESIGN §3.2.4 / §3.2.5 / §5.1 块 2）
#
#   bin/backup.sh --scope full --dry-run
#   bin/backup.sh --scope full --target file:///tmp/lake-backup
#   bin/backup.sh --scope metadata --metadata-id local-$(date -u +%Y%m%dT%H%M%SZ) --target /tmp/lake-backup
#
# 运行时只依赖 bash + Postgres 客户端（pg_dump/psql/pg_restore）+ S3 客户端（aws）+ sha256sum + python3。
# 不依赖 JDK / Maven / Spark / dev-batch.sh；manifest 由同目录的 backup-manifest.py 通过 Trino HTTP 生成。
#
# 冷备份（--scope full）顺序：
#   预检 -> 备份锁 -> 暂停生效门（无 QUEUED/RUNNING）-> 复制 warehouse（sync 不带 --delete）
#   -> pg_dump（同批次元数据点）-> 配置校验和 -> manifest（tables/metrics/postgres/metadata）
#   -> 轻量校验 -> 原子发布 backup_id/ 与 latest.json
# 高频元数据点（--scope metadata）不暂停、不碰 warehouse，只 dump Postgres，发布到 metadata-<id>/。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

log()  { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[!]\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31m[x]\033[0m %s\n' "$*" >&2; exit 2; }

usage() {
  cat <<'EOF'
用法: bin/backup.sh [选项]

  --scope full|metadata    full=冷备份（默认，含 warehouse + 同批次 pg_dump）；metadata=高频元数据点
  --dry-run                只打印步骤与命令，不连服务、不写文件
  --conf <file>            配置文件（默认 conf/platform.properties，依次回退 platform.restore.properties/.example）
  --target <uri>           备份根目录；支持本地路径 / file:// / s3:// / s3a://
                           （冷备份落 <target>/<backup_id>/，元数据点落 <target>/metadata-<metadata_id>/）
  --backup-id <id>         指定冷备份 ID（UTC 格式 YYYYMMDDTHHMMSSZ；默认取当前 UTC 时间）
  --metadata-id <id>       指定元数据点 ID（仅 --scope metadata；与 --backup-id 混用直接报错）
  --source-warehouse <uri> 覆盖源 warehouse（默认 platform.warehouse）
  --env <name>             manifest 里的 env 字段（默认 platform.backup.env=local）
  --pg-host/--pg-port/--pg-db/--pg-user
                           Postgres 连接（密码用 PGPASSWORD 或 platform.backup.pg.password）

环境变量：LAKE_BACKUP_TARGET / LAKE_BACKUP_SOURCE_WAREHOUSE / LAKE_BACKUP_ENV /
          LAKE_BACKUP_PG_HOST / LAKE_BACKUP_PG_PORT / LAKE_BACKUP_PG_DB / LAKE_BACKUP_PG_USER /
          LAKE_BACKUP_TRINO_URL / AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / PGPASSWORD
EOF
  exit 2
}

# 从 properties 文件读取单键（不 source，避免执行任意内容）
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
SCOPE="full"
DRY_RUN=0
CONF=""
TARGET_OPT=""
SOURCE_WAREHOUSE_OPT=""
BACKUP_ID_OPT=""
METADATA_ID_OPT=""
ENV_OPT=""
PG_HOST_OPT=""
PG_PORT_OPT=""
PG_DB_OPT=""
PG_USER_OPT=""

while (( $# )); do
  case "$1" in
    --scope)            SCOPE="${2:-}"; shift 2 ;;
    --dry-run)          DRY_RUN=1; shift ;;
    --conf)             CONF="${2:-}"; shift 2 ;;
    --target)           TARGET_OPT="${2:-}"; shift 2 ;;
    --source-warehouse) SOURCE_WAREHOUSE_OPT="${2:-}"; shift 2 ;;
    --backup-id)        BACKUP_ID_OPT="${2:-}"; shift 2 ;;
    --metadata-id)      METADATA_ID_OPT="${2:-}"; shift 2 ;;
    --env)              ENV_OPT="${2:-}"; shift 2 ;;
    --pg-host)          PG_HOST_OPT="${2:-}"; shift 2 ;;
    --pg-port)          PG_PORT_OPT="${2:-}"; shift 2 ;;
    --pg-db)            PG_DB_OPT="${2:-}"; shift 2 ;;
    --pg-user)          PG_USER_OPT="${2:-}"; shift 2 ;;
    -h|--help)          usage ;;
    *) die "未知参数: $1（--help 看用法）" ;;
  esac
done

case "${SCOPE}" in
  full|metadata) ;;
  *) die "不支持的 --scope: ${SCOPE}（最小实现只支持 full|metadata）" ;;
esac
if [[ "${SCOPE}" == "metadata" && -n "${BACKUP_ID_OPT}" ]]; then
  die "--scope metadata 不能用 --backup-id（冷备份专用）；请用 --metadata-id"
fi
if [[ "${SCOPE}" == "full" && -n "${METADATA_ID_OPT}" ]]; then
  die "--scope full 不能用 --metadata-id（元数据点专用）；请用 --backup-id"
fi

if [[ -z "${CONF}" ]]; then
  if [[ -f "${REPO_ROOT}/conf/platform.properties" ]]; then
    CONF="${REPO_ROOT}/conf/platform.properties"
  elif [[ -f "${REPO_ROOT}/conf/platform.restore.properties" ]]; then
    CONF="${REPO_ROOT}/conf/platform.restore.properties"
  else
    CONF="${REPO_ROOT}/conf/platform.properties.example"
  fi
fi
[[ -f "${CONF}" ]] || die "配置文件不存在: ${CONF}"

# ---------------------------------------------------------------- 配置解析
TARGET_ROOT="$(first_nonempty "${TARGET_OPT}" "${LAKE_BACKUP_TARGET:-}" "$(conf_value platform.backup.target-uri)")"
if [[ -z "${TARGET_ROOT}" ]]; then
  MANIFEST_URI="$(conf_value platform.backup.manifest-uri)"
  if [[ "${MANIFEST_URI}" == */latest.json ]]; then
    TARGET_ROOT="${MANIFEST_URI%/latest.json}"
  fi
fi
if [[ -z "${TARGET_ROOT}" ]]; then
  if [[ "${DRY_RUN}" == "1" ]]; then
    warn "未配置备份目标（--target / LAKE_BACKUP_TARGET / platform.backup.target-uri），dry-run 用示例值 file:///tmp/lake-backup 展示；正式执行会被拒绝"
    TARGET_ROOT="file:///tmp/lake-backup"
  else
    die "缺少备份目标：用 --target / LAKE_BACKUP_TARGET / platform.backup.target-uri 指定"
  fi
fi
TARGET_ROOT="${TARGET_ROOT%/}"

ENV_NAME="$(first_nonempty "${ENV_OPT}" "${LAKE_BACKUP_ENV:-}" "$(conf_value platform.backup.env)" "local")"
CATALOG_NAME="$(first_nonempty "$(conf_value platform.catalog.name)" "iceberg")"
DATABASE_NAME="$(first_nonempty "$(conf_value platform.database)" "lake")"
CATALOG_TYPE="$(first_nonempty "$(conf_value platform.catalog.type)" "hadoop")"
HIVE_URI="$(conf_value platform.hive.uri)"
WAREHOUSE_URI="$(first_nonempty "${SOURCE_WAREHOUSE_OPT}" "${LAKE_BACKUP_SOURCE_WAREHOUSE:-}" "$(conf_value platform.warehouse)" "warehouse")"
TRINO_HOST="$(first_nonempty "$(conf_value platform.trino.host)" "localhost")"
TRINO_PORT="$(first_nonempty "$(conf_value platform.trino.port)" "8080")"
TRINO_URL="$(first_nonempty "${LAKE_BACKUP_TRINO_URL:-}" "http://${TRINO_HOST}:${TRINO_PORT}")"
TRINO_USER="$(first_nonempty "$(conf_value platform.trino.user)" "demo")"
BACKUP_TABLES="$(first_nonempty "$(conf_value platform.backup.tables)" \
  "${DATABASE_NAME}.bronze_orders,${DATABASE_NAME}.silver_orders,${DATABASE_NAME}.gold_daily_revenue,ops.batch_runs,ops.dq_results,ops.lineage_runs,ops.retention_audit,ops.data_readiness,ops.layer_progress,ops.layer_writes")"

PG_HOST="$(first_nonempty "${PG_HOST_OPT}" "${LAKE_BACKUP_PG_HOST:-}" "$(conf_value platform.backup.pg.host)" "localhost")"
PG_PORT="$(first_nonempty "${PG_PORT_OPT}" "${LAKE_BACKUP_PG_PORT:-}" "$(conf_value platform.backup.pg.port)" "5432")"
PG_DB="$(first_nonempty "${PG_DB_OPT}" "${LAKE_BACKUP_PG_DB:-}" "$(conf_value platform.backup.pg.db)" "metastore")"
PG_USER="$(first_nonempty "${PG_USER_OPT}" "${LAKE_BACKUP_PG_USER:-}" "$(conf_value platform.backup.pg.user)" "hive")"
PG_PASSWORD="$(first_nonempty "${PGPASSWORD:-}" "$(conf_value platform.backup.pg.password)" "hive")"
export PGPASSWORD="${PG_PASSWORD}"

S3_ENDPOINT="$(conf_value platform.s3.endpoint)"
S3_REGION="$(first_nonempty "$(conf_value platform.s3.region)" "us-east-1")"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-$(conf_value platform.s3.access-key)}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-$(conf_value platform.s3.secret-key)}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-${S3_REGION}}"

# 目标 / 源 warehouse 的 URI 归一化
TARGET_IS_REMOTE=0
TARGET_LOCAL=""
TARGET_ROOT_S3=""
if [[ "${TARGET_ROOT}" == s3://* || "${TARGET_ROOT}" == s3a://* ]]; then
  TARGET_IS_REMOTE=1
  TARGET_ROOT_S3="s3://${TARGET_ROOT#*://}"
else
  TARGET_LOCAL="${TARGET_ROOT#file://}"
  [[ "${TARGET_LOCAL}" == /* ]] || TARGET_LOCAL="${REPO_ROOT}/${TARGET_LOCAL}"
  TARGET_LOCAL="${TARGET_LOCAL%/}"
fi

SOURCE_IS_REMOTE=0
SOURCE_LOCAL=""
SOURCE_S3=""
if [[ "${WAREHOUSE_URI}" == s3://* || "${WAREHOUSE_URI}" == s3a://* ]]; then
  SOURCE_IS_REMOTE=1
  SOURCE_S3="s3://${WAREHOUSE_URI#*://}"
else
  SOURCE_LOCAL="${WAREHOUSE_URI#file://}"
  [[ "${SOURCE_LOCAL}" == /* ]] || SOURCE_LOCAL="${REPO_ROOT}/${SOURCE_LOCAL}"
  SOURCE_LOCAL="${SOURCE_LOCAL%/}"
fi

# ---------------------------------------------------------------- ID 与时钟（只取一次时钟，派生 backup_id / started_ms）
STARTED_EPOCH_S="$(date -u +%s)"
if [[ "${SCOPE}" == "full" ]]; then
  if [[ -n "${BACKUP_ID_OPT}" ]]; then
    [[ "${BACKUP_ID_OPT}" =~ ^[0-9]{8}T[0-9]{6}Z$ ]] \
      || die "--backup-id 必须是 UTC 格式 YYYYMMDDTHHMMSSZ: ${BACKUP_ID_OPT}"
    BACKUP_ID="${BACKUP_ID_OPT}"
    ID_EPOCH_S="$(date -u -d "${BACKUP_ID:0:4}-${BACKUP_ID:4:2}-${BACKUP_ID:6:2}T${BACKUP_ID:9:2}:${BACKUP_ID:11:2}:${BACKUP_ID:13:2}Z" +%s)"
    STARTED_MS="$((ID_EPOCH_S * 1000))"
  else
    BACKUP_ID="$(date -u -d "@${STARTED_EPOCH_S}" +%Y%m%dT%H%M%SZ)"
    STARTED_MS="$((STARTED_EPOCH_S * 1000))"
  fi
  FINAL_DIR_REL="${BACKUP_ID}"
else
  METADATA_ID="${METADATA_ID_OPT:-$(date -u -d "@${STARTED_EPOCH_S}" +%Y%m%dT%H%M%SZ)}"
  [[ "${METADATA_ID}" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,80}$ ]] || die "非法 --metadata-id: ${METADATA_ID}"
  STARTED_MS="$((STARTED_EPOCH_S * 1000))"
  FINAL_DIR_REL="metadata-${METADATA_ID}"
fi

if [[ "${TARGET_IS_REMOTE}" == "1" ]]; then
  WORK_BASE="${LAKE_BACKUP_WORK_DIR:-${REPO_ROOT}/logs/backup-staging}"
  WORK_DIR="${WORK_BASE}/${FINAL_DIR_REL}"
else
  WORK_DIR="${TARGET_LOCAL}/.staging/${FINAL_DIR_REL}"
fi
if [[ "${TARGET_IS_REMOTE}" == "1" ]]; then
  LOCK_DIR="${REPO_ROOT}/logs/backup-locks/${ENV_NAME}.lock"
else
  LOCK_DIR="${TARGET_LOCAL}/.backup-lock"
fi

aws_s3() {
  local -a cmd=(aws)
  if [[ -n "${S3_ENDPOINT}" ]]; then
    cmd+=(--endpoint-url "${S3_ENDPOINT}")
  fi
  cmd+=("$@")
  "${cmd[@]}"
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "缺少命令: $1（备份链路只依赖 pg_* / aws / python3 / sha256sum）"
}

psql_run() {
  psql -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" -d "${PG_DB}" -v ON_ERROR_STOP=1 "$@"
}

# ---------------------------------------------------------------- dry-run 展示
if [[ "${DRY_RUN}" == "1" ]]; then
  log "dry-run: scope=${SCOPE} target=${TARGET_ROOT} env=${ENV_NAME}"
  if [[ "${SCOPE}" == "full" ]]; then
    cat <<EOF
  backup_id      ${BACKUP_ID}
  started_ms     ${STARTED_MS}
  源 warehouse   ${WAREHOUSE_URI}
  最终产物       ${TARGET_ROOT}/${BACKUP_ID}/
  staging        ${WORK_DIR}
  manifest       ${TARGET_ROOT}/${BACKUP_ID}/manifest.json
  备份锁         ${LOCK_DIR}

  将执行（不连服务、不写文件）：
  1) 暂停生效门：psql -h ${PG_HOST} -p ${PG_PORT} -U ${PG_USER} -d ${PG_DB} \\
       -Atqc "SELECT count(*) FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING')"
       （必须为 0，否则中止；备份窗口内调度器应已暂停写入）
  2) 复制 warehouse -> \$work/warehouse：
     $(if [[ "${SOURCE_IS_REMOTE}" == "1" ]]; then echo "aws s3 sync ${SOURCE_S3} \$work/warehouse   # 不带 --delete"; else echo "cp -a ${SOURCE_LOCAL}/. \$work/warehouse/"; fi)
  3) pg_dump -Fc --no-owner --no-privileges -h ${PG_HOST} -p ${PG_PORT} -U ${PG_USER} -d ${PG_DB} \\
       -f \$work/postgres/metastore.dump
     sha256sum \$work/postgres/metastore.dump
  4) 生成 manifest（python3 bin/backup-manifest.py；Trino ${TRINO_URL}，tables=${BACKUP_TABLES}）
  5) 原子发布：$(if [[ "${TARGET_IS_REMOTE}" == "1" ]]; then echo "aws s3 sync staging -> ${TARGET_ROOT}/${BACKUP_ID}/（不带 --delete），manifest/latest 最后写"; else echo "mv \$work ${TARGET_LOCAL}/${BACKUP_ID}/；原子写 latest.json"; fi)
EOF
  else
    cat <<EOF
  metadata_id    ${METADATA_ID}
  最终产物       ${TARGET_ROOT}/${FINAL_DIR_REL}/
  latest 指针    ${TARGET_ROOT}/latest-metadata.json

  将执行（不连服务、不写文件）：
  1) pg_dump -Fc --no-owner --no-privileges -h ${PG_HOST} -p ${PG_PORT} -U ${PG_USER} -d ${PG_DB} \\
       -f \$work/metastore.dump
  2) sha256sum -> SHA256SUMS；pg_restore --list 自检
  3) 原子发布到 ${TARGET_ROOT}/${FINAL_DIR_REL}/，更新 latest-metadata.json
EOF
  fi
  exit 0
fi

# ---------------------------------------------------------------- 实际执行
require_cmd pg_dump
require_cmd psql
require_cmd sha256sum
require_cmd python3
if [[ "${SOURCE_IS_REMOTE}" == "1" || "${TARGET_IS_REMOTE}" == "1" ]]; then
  require_cmd aws
fi
if [[ "${SOURCE_IS_REMOTE}" == "0" ]]; then
  [[ -d "${SOURCE_LOCAL}" ]] || die "源 warehouse 目录不存在: ${SOURCE_LOCAL}"
fi

mkdir -p "$(dirname "${LOCK_DIR}")"
if ! mkdir "${LOCK_DIR}" 2>/dev/null; then
  die "已有备份在运行（锁: ${LOCK_DIR}）；确认无其它备份进程后手工清理"
fi
printf 'host=%s pid=%s started=%s scope=%s\n' "$(hostname)" "$$" "${STARTED_MS}" "${SCOPE}" > "${LOCK_DIR}/owner"

PUBLISHED=0
cleanup() {
  if [[ -d "${LOCK_DIR:-}" && -f "${LOCK_DIR}/owner" ]]; then
    rm -rf "${LOCK_DIR}"
  fi
  if [[ "${PUBLISHED}" != "1" && -n "${WORK_DIR:-}" && -d "${WORK_DIR}" ]]; then
    rm -rf "${WORK_DIR}"
  fi
}
trap cleanup EXIT

if [[ "${TARGET_IS_REMOTE}" == "0" ]]; then
  if [[ -e "${TARGET_LOCAL}/${FINAL_DIR_REL}" ]]; then
    die "目标已存在，拒绝覆盖: ${TARGET_LOCAL}/${FINAL_DIR_REL}"
  fi
  mkdir -p "$(dirname "${WORK_DIR}")"
else
  mkdir -p "$(dirname "${WORK_DIR}")"
fi
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"

# ---------- 高频元数据点（只 dump Postgres，不暂停、不碰 warehouse）
if [[ "${SCOPE}" == "metadata" ]]; then
  log "metadata-${METADATA_ID}: pg_dump（同批次元数据点）"
  PG_STARTED_MS="$(date -u +%s%3N)"
  pg_dump -Fc --no-owner --no-privileges \
    -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" -d "${PG_DB}" \
    -f "${WORK_DIR}/metastore.dump"
  PG_FINISHED_MS="$(date -u +%s%3N)"
  DUMP_SHA="$(sha256sum "${WORK_DIR}/metastore.dump" | awk '{print $1}')"
  printf '%s  metastore.dump\n' "${DUMP_SHA}" > "${WORK_DIR}/SHA256SUMS"
  if command -v pg_restore >/dev/null 2>&1; then
    pg_restore --list "${WORK_DIR}/metastore.dump" >/dev/null || die "pg_restore --list 自检失败: 备份不可用"
  else
    warn "缺少 pg_restore，跳过 dump 可用性自检"
  fi
  HMS_SCHEMA_VERSION="$(psql_run -Atqc 'SELECT "SCHEMA_VERSION" FROM "VERSION"' 2>/dev/null || echo unknown)"
  python3 - "${WORK_DIR}/latest-metadata.json" "${METADATA_ID}" "${FINAL_DIR_REL}/metastore.dump" \
    "${DUMP_SHA}" "${HMS_SCHEMA_VERSION}" "${PG_STARTED_MS}" "${PG_FINISHED_MS}" <<'PY'
import json, sys
out, metadata_id, dump, sha, hms_version, started_ms, finished_ms = sys.argv[1:]
with open(out, "w", encoding="utf-8") as handle:
    json.dump({
        "metadata_id": metadata_id,
        "dump": dump,
        "sha256": sha,
        "hms_schema_version": hms_version,
        "started_ms": int(started_ms),
        "finished_ms": int(finished_ms),
    }, handle, ensure_ascii=False, indent=2)
    handle.write("\n")
PY
  if [[ "${TARGET_IS_REMOTE}" == "1" ]]; then
    aws_s3 s3 sync "${WORK_DIR}" "${TARGET_ROOT_S3}/${FINAL_DIR_REL}" --exclude "latest-metadata.json"
    aws_s3 s3 cp "${WORK_DIR}/latest-metadata.json" "${TARGET_ROOT_S3}/latest-metadata.json"
    rm -rf "${WORK_DIR}"
  else
    mv "${WORK_DIR}" "${TARGET_LOCAL}/${FINAL_DIR_REL}"
    mv "${TARGET_LOCAL}/${FINAL_DIR_REL}/latest-metadata.json" "${TARGET_LOCAL}/.latest-metadata.json.tmp"
    mv "${TARGET_LOCAL}/.latest-metadata.json.tmp" "${TARGET_LOCAL}/latest-metadata.json"
  fi
  PUBLISHED=1
  log "完成 metadata-${METADATA_ID}：${TARGET_ROOT}/${FINAL_DIR_REL}/（dump sha256=${DUMP_SHA}）"
  exit 0
fi

# ---------- 冷备份
log "暂停生效门：检查状态库无 QUEUED/RUNNING 运行"
if ! RUNNING_COUNT="$(psql_run -Atqc "SELECT count(*) FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING')" 2>/dev/null)"; then
  die "无法查询状态库（暂停门未通过，拒绝边跑边备）: ${PG_HOST}:${PG_PORT}/${PG_DB}"
fi
if [[ "${RUNNING_COUNT}" != "0" ]]; then
  echo "当前未完成运行：" >&2
  psql_run -c "SELECT run_id, job, status FROM lake_batch.batch_runs WHERE status IN ('QUEUED','RUNNING')" >&2 || true
  die "状态库仍有 ${RUNNING_COUNT} 个 QUEUED/RUNNING 运行：等终态或 abort 后重新备份（G03 §3.2.4 G1）"
fi
log "暂停门通过（QUEUED/RUNNING = 0）"

# 源侧清单：用于发布前核对复制完整性（G03_DESIGN §3.2.4 第 8 步）
SOURCE_INVENTORY_FILES=""
SOURCE_INVENTORY_BYTES=""
if [[ "${SOURCE_IS_REMOTE}" == "1" ]]; then
  # 用 ls --recursive 自行统计并跳过以 / 结尾的目录标记对象（MinIO/控制台会生成
  # warehouse/lake.db/ 这类 0 字节目录占位；aws s3 sync 不会把它们复制成文件，直接比
  # ls --summarize 的 Total Objects 会把目录占位算进去导致完整性校验误报）
  SOURCE_LIST="$(aws_s3 s3 ls --recursive "${SOURCE_S3}" 2>/dev/null || true)"
  read -r SOURCE_INVENTORY_FILES SOURCE_INVENTORY_BYTES < <(
    printf '%s\n' "${SOURCE_LIST}" | awk '
      NF >= 4 {
        size = $3
        key = $4
        for (i = 5; i <= NF; i++) key = key " " $i
        if (key ~ /\/$/) next
        files++; bytes += size
      }
      END { printf "%d %d\n", files, bytes }'
  )
else
  read -r SOURCE_INVENTORY_FILES SOURCE_INVENTORY_BYTES < <(
    find "${SOURCE_LOCAL}" -type f -printf '%s\n' \
      | awk '{files++; bytes+=$1} END {printf "%d %d\n", files, bytes}'
  )
fi
if [[ -z "${SOURCE_INVENTORY_FILES}" || -z "${SOURCE_INVENTORY_BYTES}" ]]; then
  warn "无法读取源 warehouse 清单，跳过「复制完整性」核对（备份仍会记录复制后的 object_inventory）"
fi

log "复制 warehouse：${WAREHOUSE_URI} -> ${WORK_DIR}/warehouse"
mkdir -p "${WORK_DIR}/warehouse"
if [[ "${SOURCE_IS_REMOTE}" == "1" ]]; then
  # 不带 --delete：备份桶只增不删
  aws_s3 s3 sync "${SOURCE_S3}" "${WORK_DIR}/warehouse"
else
  cp -a "${SOURCE_LOCAL}/." "${WORK_DIR}/warehouse/"
fi

log "pg_dump（本批次元数据点）"
mkdir -p "${WORK_DIR}/postgres"
PG_STARTED_MS="$(date -u +%s%3N)"
pg_dump -Fc --no-owner --no-privileges \
  -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" -d "${PG_DB}" \
  -f "${WORK_DIR}/postgres/metastore.dump"
PG_FINISHED_MS="$(date -u +%s%3N)"
DUMP_SHA="$(sha256sum "${WORK_DIR}/postgres/metastore.dump" | awk '{print $1}')"
if command -v pg_restore >/dev/null 2>&1; then
  pg_restore --list "${WORK_DIR}/postgres/metastore.dump" >/dev/null || die "pg_restore --list 自检失败: dump 不可用"
else
  warn "缺少 pg_restore，跳过 dump 可用性自检"
fi
PG_SERVER_VERSION="$(psql_run -Atqc 'SHOW server_version' 2>/dev/null || echo unknown)"
HMS_SCHEMA_VERSION="$(psql_run -Atqc 'SELECT "SCHEMA_VERSION" FROM "VERSION"' 2>/dev/null || echo unknown)"

log "收集非密配置校验和（不复制明文密钥）"
mkdir -p "${WORK_DIR}/config"
for rel in conf/platform.properties conf/platform.properties.example lake-service/src/main/resources/application.yml; do
  if [[ -f "${REPO_ROOT}/${rel}" ]]; then
    sha256sum "${REPO_ROOT}/${rel}" >> "${WORK_DIR}/config/checksums.txt"
  fi
done
REPO_COMMIT="$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo unknown)"
printf 'repo_commit %s\n' "${REPO_COMMIT}" >> "${WORK_DIR}/config/checksums.txt"
CONFIG_SHA="$(sha256sum "${WORK_DIR}/config/checksums.txt" | awk '{print $1}')"

log "生成 manifest（Trino HTTP，零 JVM）"
FINISHED_MS="$(date -u +%s%3N)"
python3 "${SCRIPT_DIR}/backup-manifest.py" \
  --trino-url "${TRINO_URL}" \
  --trino-user "${TRINO_USER}" \
  --catalog "${CATALOG_NAME}" \
  --database "${DATABASE_NAME}" \
  --catalog-type "${CATALOG_TYPE}" \
  --hive-uri "${HIVE_URI}" \
  --warehouse-uri "${WAREHOUSE_URI}" \
  --tables "${BACKUP_TABLES}" \
  --metric-table "${DATABASE_NAME}.gold_daily_revenue" \
  --backup-id "${BACKUP_ID}" \
  --env "${ENV_NAME}" \
  --started-ms "${STARTED_MS}" \
  --finished-ms "${FINISHED_MS}" \
  --pg-dump "postgres/metastore.dump" \
  --pg-sha256 "${DUMP_SHA}" \
  --pg-version "${PG_SERVER_VERSION}" \
  --pg-started-ms "${PG_STARTED_MS}" \
  --pg-finished-ms "${PG_FINISHED_MS}" \
  --hms-schema-version "${HMS_SCHEMA_VERSION}" \
  --repo-commit "${REPO_COMMIT}" \
  --lake-service-version "${LAKE_SERVICE_VERSION:-unknown}" \
  --inventory-dir "${WORK_DIR}/warehouse" \
  --config-sha256 "${CONFIG_SHA}" \
  --out "${WORK_DIR}/manifest.json"

log "轻量校验 manifest 可解析且批次绑定正确"
python3 - "${WORK_DIR}/manifest.json" "${BACKUP_ID}" "${SOURCE_INVENTORY_FILES}" "${SOURCE_INVENTORY_BYTES}" <<'PY'
import json, sys
manifest_path, backup_id, source_files, source_bytes = sys.argv[1:]
with open(manifest_path, encoding="utf-8") as handle:
    manifest = json.load(handle)
assert manifest["backup_id"] == backup_id, "backup_id 不一致"
assert manifest["metadata"]["metadata_id"] == backup_id, "metadata.metadata_id 必须等于 backup_id"
assert manifest["metadata"]["batch"] == backup_id, "metadata.batch 必须等于 backup_id"
assert manifest["metadata"]["sha256"] == manifest["postgres"]["sha256"], "postgres/metadata 的 dump sha256 不一致"
assert manifest["tables"], "manifest 缺 tables"
assert manifest["metrics"], "manifest 缺 metrics"
if source_files and source_bytes:
    inventory = manifest["object_inventory"]
    assert inventory["files"] == int(source_files), (
        f"对象文件数不一致：源 {source_files}，备份 {inventory['files']}")
    assert inventory["bytes"] == int(source_bytes), (
        f"对象字节数不一致：源 {source_bytes}，备份 {inventory['bytes']}")
print(f"[backup] manifest 校验通过：tables={len(manifest['tables'])} metrics={len(manifest['metrics'])} "
      f"files={manifest['object_inventory']['files']} bytes={manifest['object_inventory']['bytes']}")
PY

log "原子发布：${TARGET_ROOT}/${BACKUP_ID}/"
if [[ "${TARGET_IS_REMOTE}" == "1" ]]; then
  aws_s3 s3 sync "${WORK_DIR}" "${TARGET_ROOT_S3}/${BACKUP_ID}" --exclude "manifest.json" --exclude "latest.json"
  aws_s3 s3 cp "${WORK_DIR}/manifest.json" "${TARGET_ROOT_S3}/${BACKUP_ID}/manifest.json"
  aws_s3 s3 cp "${WORK_DIR}/manifest.json" "${TARGET_ROOT_S3}/latest.json"
  rm -rf "${WORK_DIR}"
else
  mv "${WORK_DIR}" "${TARGET_LOCAL}/${BACKUP_ID}"
  cp "${TARGET_LOCAL}/${BACKUP_ID}/manifest.json" "${TARGET_LOCAL}/.latest.json.tmp"
  mv "${TARGET_LOCAL}/.latest.json.tmp" "${TARGET_LOCAL}/latest.json"
fi
PUBLISHED=1

log "备份完成：backup_id=${BACKUP_ID} target=${TARGET_ROOT}/${BACKUP_ID}/"
echo "  manifest: ${TARGET_ROOT}/${BACKUP_ID}/manifest.json"
echo "  latest:   ${TARGET_ROOT}/latest.json"
echo "  恢复:     bin/restore.sh --backup ${BACKUP_ID} --backup-root ${TARGET_ROOT} --target <isolated-dir> --confirm"
