#!/usr/bin/env bash
# 审计只追加验收（G04.7 / docs/G04_DESIGN.md §3.7.2、§6 第 5 步）：
# 用「应用账号」验证 lake_audit.events 只能 INSERT / SELECT，改历史一律被数据库拒绝。
#
# 本地 demo 的 state.user=hive 是超级用户，**不能**用来验收这条；必须先建独立角色：
#   bin/infra.sh audit-roles            # 跑 infra/postgres/audit_roles.sql（建角色 + 授权/回收）
#   bin/audit-append-only-check.sh      # 本脚本：逐项验证（全部通过退出 0）
#
# 环境变量（本地默认值可直接连 docker compose 起的 Postgres）：
#   PGHOST=localhost PGPORT=5432 PGDATABASE=metastore
#   AUDIT_APP_USER=lake_audit_app  AUDIT_APP_PASSWORD=${LAKE_AUDIT_APP_PASSWORD:-change-me-in-secret-store}
#   AUDIT_USE_DOCKER=1               # 宿主机没装 psql 时用 docker compose exec 进容器查（本地 trust 套接字）
#
# 退出码：0 全部符合预期；4 = 只追加被破坏（应用账号能改历史）；2 用法/依赖错误；1 连不上库
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-5432}"
PGDATABASE="${PGDATABASE:-metastore}"
AUDIT_APP_USER="${AUDIT_APP_USER:-lake_audit_app}"
AUDIT_APP_PASSWORD="${AUDIT_APP_PASSWORD:-${LAKE_AUDIT_APP_PASSWORD:-change-me-in-secret-store}}"
AUDIT_USE_DOCKER="${AUDIT_USE_DOCKER:-0}"

command -v docker >/dev/null 2>&1 || AUDIT_USE_DOCKER=0
if [[ "${AUDIT_USE_DOCKER}" != "1" ]] && ! command -v psql >/dev/null 2>&1; then
  echo "宿主机没有 psql：装 postgresql-client，或设 AUDIT_USE_DOCKER=1 走 docker compose exec" >&2
  exit 2
fi

PASS=0
FAIL=0
ok()  { printf '  \033[1;32mOK\033[0m   %s\n' "$*"; PASS=$((PASS + 1)); }
bad() { printf '  \033[1;31mFAIL\033[0m %s\n' "$*"; FAIL=$((FAIL + 1)); }

# 以应用账号执行一条 SQL：stdout 只要结果行，失败时返回非零并把 stderr 留在 ${PSQL_ERR}
PSQL_ERR=""
as_app() {
  local sql="$1"
  if [[ "${AUDIT_USE_DOCKER}" == "1" ]]; then
    docker compose -f "${REPO_ROOT}/infra/docker-compose.yml" exec -T postgres \
      psql -X -At -U "${AUDIT_APP_USER}" -d "${PGDATABASE}" -c "${sql}" 2>"${PSQL_ERR}"
  else
    PGPASSWORD="${AUDIT_APP_PASSWORD}" psql -X -At -h "${PGHOST}" -p "${PGPORT}" \
      -U "${AUDIT_APP_USER}" -d "${PGDATABASE}" -c "${sql}" 2>"${PSQL_ERR}"
  fi
}

TMP_ERR="$(mktemp)"
trap 'rm -f "${TMP_ERR}"' EXIT
PSQL_ERR="${TMP_ERR}"

echo "==> 连通性与账号"
if [[ "$(as_app "select current_user" 2>/dev/null || true)" != "${AUDIT_APP_USER}" ]]; then
  echo "连不上应用账号 ${AUDIT_APP_USER}（${AUDIT_APP_USER}@${PGHOST}:${PGPORT}/${PGDATABASE}）" >&2
  head -3 "${TMP_ERR}" >&2 || true
  echo "先跑 bin/infra.sh audit-roles（建角色与授权），并确认密码/端口" >&2
  exit 1
fi
ok "以应用账号 ${AUDIT_APP_USER} 连上 ${PGDATABASE}"

echo "==> 授权的静态检查（has_*_privilege）"
check_priv() { # 描述 期望(t/f) 表达式
  local label="$1" expect="$2" expr="$3" actual
  actual="$(as_app "${expr}" || true)"
  if [[ "${actual}" == "${expect}" ]]; then
    ok "${label}（${expr} = ${actual}）"
  else
    bad "${label}（${expr} = ${actual:-查询失败}，期望 ${expect}）"
  fi
}
check_priv "events 允许 INSERT" t "select has_table_privilege(current_user, 'lake_audit.events', 'INSERT')"
check_priv "events 允许 SELECT" t "select has_table_privilege(current_user, 'lake_audit.events', 'SELECT')"
check_priv "events 禁止 UPDATE" f "select has_table_privilege(current_user, 'lake_audit.events', 'UPDATE')"
check_priv "events 禁止 DELETE" f "select has_table_privilege(current_user, 'lake_audit.events', 'DELETE')"
check_priv "events 禁止 TRUNCATE" f "select has_table_privilege(current_user, 'lake_audit.events', 'TRUNCATE')"
check_priv "schema lake_audit 禁止 CREATE" f "select has_schema_privilege(current_user, 'lake_audit', 'CREATE')"

echo "==> 表 owner 不是应用账号（owner 天然拥有改历史的权限）"
owner="$(as_app "select pg_get_userbyid(relowner) from pg_class where oid = 'lake_audit.events'::regclass" || true)"
if [[ -n "${owner}" && "${owner}" != "${AUDIT_APP_USER}" ]]; then
  ok "lake_audit.events owner = ${owner}"
else
  bad "lake_audit.events owner = ${owner:-未知}（不能是 ${AUDIT_APP_USER}）"
fi

echo "==> 真实改历史尝试（WHERE 命中 0 行，无副作用；必须被拒绝）"
denied() { # 描述 sql
  local label="$1" sql="$2"
  if as_app "${sql}" >/dev/null 2>&1; then
    bad "${label} 被放行（只追加已被破坏）"
  elif grep -Eqi "permission denied|must be owner" "${TMP_ERR}"; then
    # 表级权限报 permission denied；DDL 报 must be owner（非 owner 不能 ALTER）
    ok "${label} 被数据库拒绝（$(head -1 "${TMP_ERR}" | sed 's/^ERROR:[[:space:]]*//')）"
  else
    bad "${label} 失败原因不是权限拒绝：$(head -1 "${TMP_ERR}")"
  fi
}
denied "UPDATE lake_audit.events" \
  "update lake_audit.events set actor = actor where event_id = '__append_only_probe__'"
denied "DELETE FROM lake_audit.events" \
  "delete from lake_audit.events where event_id = '__append_only_probe__'"
denied "ALTER TABLE lake_audit.events" \
  "alter table lake_audit.events add column __append_only_probe__ int"
denied "TRUNCATE lake_audit.events" \
  "truncate table lake_audit.events"

echo "==> 原文保险箱保持现状（hold 接口要 UPDATE）"
if [[ "$(as_app "select to_regclass('lake_audit.query_text') is not null" 2>/dev/null || true)" == "t" ]]; then
  if as_app "update lake_audit.query_text set legal_hold = legal_hold where false" >/dev/null 2>&1; then
    ok "lake_audit.query_text 仍允许 UPDATE（hold 接口兼容）"
  else
    bad "lake_audit.query_text 不允许 UPDATE：$(head -1 "${TMP_ERR}")"
  fi
else
  echo "  SKIP lake_audit.query_text 未建（lake.audit.sql-capture-enabled=false 时默认不建），跳过"
fi

echo
if ((FAIL == 0)); then
  printf '\033[1;32m审计只追加验收通过：%d 项检查\033[0m\n' "${PASS}"
  echo "提示：服务切到该账号需设 lake.audit.db.*（见 infra/postgres/audit_roles.sql）且 lake.audit.auto-ddl=false"
  exit 0
else
  printf '\033[1;31m审计只追加验收失败：%d 通过 / %d 失败\033[0m\n' "${PASS}" "${FAIL}"
  exit 4
fi
