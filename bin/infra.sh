#!/usr/bin/env bash
# 本地湖仓基础设施：起停 / 巡检 / 调试
#
#   bin/infra.sh up            # 起 Postgres + MinIO + HMS（默认，跑批够用）
#   bin/infra.sh up trino      # 额外起 Trino（即席查询才需要，常驻 ~0.8G）
#   bin/infra.sh up tools      # 额外起 Adminer（:8081），可和 trino 组合
#   bin/infra.sh up monitoring # 额外起 Prometheus(:9090) + Grafana(:3000)，SLO 面板自动装载
#   bin/infra.sh stop [svc]    # 停指定服务（如 stop trino），不带参数停全部
#                                 # svc 取值：postgres / minio / hive-metastore / trino / adminer / prometheus / grafana
#   bin/infra.sh down          # 停容器，保留数据卷
#   bin/infra.sh clean --yes   # 停容器并删数据卷（元数据、对象存储全清；不带 --yes 不执行）
#   bin/infra.sh ps            # 容器与健康状态
#   bin/infra.sh logs [svc]    # 跟日志，默认全部
#   bin/infra.sh doctor        # 端口 / HTTP / Trino 端到端检查
#   bin/infra.sh psql          # 进 Postgres（HMS 元数据库）
#   bin/infra.sh audit-roles   # 建审计只追加角色（lake_audit_app / lake_audit_maintenance）并授权/回收
#   bin/infra.sh restart [svc]
#
# 依赖安装见 infra/README.md
set -euo pipefail
SCRIPT="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
cd "$(dirname "$SCRIPT")/../infra"

COMPOSE=(docker compose)
PROFILE_TOOLS=(--profile tools)
PROFILE_MONITORING=(--profile monitoring)
# 所有 compose 子命令都带上两个 profile：down/ps/logs 才不会漏掉按 profile 启动的容器
PROFILES=("${PROFILE_TOOLS[@]}" "${PROFILE_MONITORING[@]}")

log()  { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[!]\033[0m %s\n' "$*"; }
err()  { printf '\033[1;31m[x]\033[0m %s\n' "$*" >&2; }
ok()   { printf '  \033[1;32mOK\033[0m   %s\n' "$*"; }
bad()  { printf '  \033[1;31mFAIL\033[0m %s\n' "$*"; }

usage() {
  cat <<'EOF'
用法: bin/infra.sh <命令> [参数]

  up [trino|tools|monitoring|all]
                        起 Postgres + MinIO + HMS；可组合 trino(或 all)、tools(Adminer)、monitoring(Prometheus+Grafana)
  core              同 up（保留兼容：默认就不起 Trino）
  stop [服务...]    停容器（默认全部，与 up 对称），容器和数据卷都保留
  down              停容器，保留数据卷
  clean --yes       停容器并删除数据卷（不可恢复；不带 --yes 不执行）
  ps                容器与健康状态
  logs [服务...]    跟日志（默认全部）
  doctor            端口 / HTTP / 端到端检查（Trino 未起时自动跳过它那几项）
  psql [参数]       进 Postgres（HMS 元数据库）
  audit-roles       建审计只追加角色（lake_audit_app / lake_audit_maintenance）并授权/回收
                    密码可用 LAKE_AUDIT_APP_PASSWORD / LAKE_AUDIT_MAINTENANCE_PASSWORD 注入；
                    验完用 bin/audit-append-only-check.sh
  restart [服务...] 重启容器
EOF
  exit 2
}

need_docker() {
  command -v docker >/dev/null 2>&1 || {
    err "没有 docker。先跑：bash bin/install-docker.sh"
    exit 1
  }
  docker info >/dev/null 2>&1 || {
    err "docker 守护进程不可用。可能是没启动，或者当前用户不在 docker 组。"
    err "试试：newgrp docker   （或重新登录）"
    exit 1
  }
}

# 可选参数：要检查的 compose 服务名（不传 = compose ps 看到的全部服务）
wait_healthy() {
  local tries=150 i state
  local -a svcs=("$@")
  log "等待容器 healthy（最多 $((tries * 2)) 秒）"
  for ((i = 1; i <= tries; i++)); do
    state="$(docker compose ps --format '{{.Name}}|{{.State}}|{{.Health}}' "${svcs[@]}" 2>/dev/null || true)"
    # 所有容器都 running，且带健康检查的容器都是 healthy（没有健康检查的 Health 为空）
    if [[ -n "${state}" ]] && ! awk -F'|' '
        ($2 != "running") || ($3 != "" && $3 != "healthy") { bad = 1 }
        END { exit(bad ? 0 : 1) }
      ' <<<"${state}"; then
      return 0
    fi
    sleep 2
  done
  warn "还有容器没到 healthy，用 bin/infra.sh ps / logs 看原因"
  return 1
}

print_endpoints() {
  # 参数：1 = 已起 Trino；不传/0 = 三件套模式
  if [[ "${1:-0}" == "1" ]]; then
    cat <<'EOF'

  Trino           http://localhost:8080          (SQL 即席查询)
  MinIO API       http://localhost:9000          (admin / password)
  MinIO 控制台    http://localhost:9001
  Hive Metastore  thrift://localhost:9083
  Postgres        localhost:5432                 (hive / hive, db=metastore)
  Adminer         http://localhost:8081          (仅在带 tools 时启动)

  下一步：
    cp conf/platform.properties.example conf/platform.properties
    MVN_PROFILE=s3 bin/dev-batch.sh --job all
    bin/trino-query.sh --sql "show tables from iceberg.lake"
    bin/lake-service.sh build && bin/lake-service.sh start

EOF
    if [[ "${2:-0}" == "1" ]]; then
      cat <<'EOF'
  Prometheus     http://localhost:9090          (抓取 lake-service:8088/actuator/prometheus)
  Grafana        http://localhost:3000          (admin/admin，Lakehouse SLO 面板已自动装载)

EOF
    fi
    return
  fi
  cat <<'EOF'

  MinIO API       http://localhost:9000          (admin / password)
  MinIO 控制台    http://localhost:9001
  Hive Metastore  thrift://localhost:9083
  Postgres        localhost:5432                 (hive / hive, db=metastore)
  Adminer         http://localhost:8081          (仅在带 tools 时启动)

  下一步：
    cp conf/platform.properties.example conf/platform.properties
    MVN_PROFILE=s3 bin/dev-batch.sh --job all
    bin/lake-service.sh build && bin/lake-service.sh start

  要查 SQL 时再补起 Trino（常驻 ~0.8G，不用时 bin/infra.sh stop trino）：
    bin/infra.sh up trino

EOF
  if [[ "${2:-0}" == "1" ]]; then
    cat <<'EOF'
  Prometheus     http://localhost:9090          (抓取 lake-service:8088/actuator/prometheus)
  Grafana        http://localhost:3000          (admin/admin，Lakehouse SLO 面板已自动装载)

EOF
  fi
}

# Prometheus 抓取 lake-service 的 Basic 认证口令文件：不进 Git，每次起 monitoring 时按环境变量刷新。
# 容器默认以非 root 用户运行，文件需对容器可读（0644），只用于本地 demo。
ensure_prometheus_password() {
  local password_file="prometheus/operator_password"
  local password="${LAKE_PROMETHEUS_PASSWORD:-operator}"
  printf '%s\n' "${password}" > "${password_file}"
  chmod 644 "${password_file}"
}

# 默认只起 Postgres + MinIO + HMS：日常跑批够用。Trino 只在做 SQL 查询时需要，
# 常驻要 0.8G，所以改成按需拉起。
#   bin/infra.sh up              三件套
#   bin/infra.sh up trino        三件套 + Trino（all 等价）
#   bin/infra.sh up tools        三件套 + Adminer
#   bin/infra.sh up tools trino  三件套 + Adminer + Trino
#   bin/infra.sh up trino monitoring   三件套 + Trino + Prometheus/Grafana
cmd_up() {
  need_docker
  local with_tools=0 with_trino=0 with_monitoring=0 arg label
  local -a svcs=(postgres minio hive-metastore)
  for arg in "$@"; do
    case "${arg}" in
      tools|--tools) with_tools=1 ;;
      trino|query|all) with_trino=1 ;;
      monitoring|--monitoring) with_monitoring=1 ;;
      *) warn "忽略未知参数：${arg}" ;;
    esac
  done
  label="Postgres + MinIO + HMS"
  if [[ "${with_tools}" == "1" ]]; then label+=" + Adminer"; fi
  if [[ "${with_trino}" == "1" ]]; then
    svcs+=(trino)
    label+=" + Trino"
  fi
  if [[ "${with_monitoring}" == "1" ]]; then
    ensure_prometheus_password
    svcs+=(prometheus grafana)
    label+=" + Prometheus/Grafana"
  fi
  log "启动 ${label}"
  "${COMPOSE[@]}" "${PROFILES[@]}" up -d --build "${svcs[@]}"
  wait_healthy "${svcs[@]}" || true
  "${COMPOSE[@]}" "${PROFILES[@]}" ps
  print_endpoints "${with_trino}" "${with_monitoring}"
}

# 保留旧命令名：up 默认行为已经就是 core
cmd_core() {
  cmd_up
}

# 只停不停删：和 up 对称，日常关 Trino 省 ~0.8G 用它（容器还在，docker start 秒起）
cmd_stop() {
  need_docker
  "${COMPOSE[@]}" "${PROFILES[@]}" stop "$@"
  # 用 -a：停掉的服务仍在列表里，能直接看出是“停了”而不是“没了”
  "${COMPOSE[@]}" "${PROFILES[@]}" ps -a
}

cmd_doctor() {
  need_docker
  local failed=0 trino_up=0

  echo
  log "1. Docker"
  if docker info >/dev/null 2>&1; then
    ok "daemon $(docker version --format '{{.Server.Version}}')"
  else
    bad "daemon 不可用"; return 1
  fi

  echo
  log "2. 容器状态"
  "${COMPOSE[@]}" ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'

  echo
  log "3. 端口 / HTTP"
  check_http() {
    local name="$1" url="$2"
    if curl -fsS --max-time 5 "${url}" >/dev/null 2>&1; then
      ok "${name}  ${url}"
    else
      bad "${name}  ${url}"
      failed=1
    fi
  }
  check_http "MinIO 健康"  "http://localhost:9000/minio/health/live"
  # 监控是可选 profile，没起时只 WARN
  if docker ps --format '{{.Names}}' | grep -qx lake-prometheus; then
    check_http "Prometheus" "http://localhost:9090/-/healthy"
  else
    warn "Prometheus 未启动（bin/infra.sh up monitoring 可补起）"
  fi
  if docker ps --format '{{.Names}}' | grep -qx lake-grafana; then
    check_http "Grafana" "http://localhost:3000/api/health"
  else
    warn "Grafana 未启动（bin/infra.sh up monitoring 可补起）"
  fi
  # 默认模式故意不起 Trino，这里不能算失败
  if docker ps --format '{{.Names}}' | grep -qx lake-trino; then
    trino_up=1
    check_http "Trino 信息" "http://localhost:8080/v1/info"
  else
    warn "Trino 未启动（默认模式），跳过 Trino 相关检查"
  fi

  if timeout 3 bash -c 'exec 3<>/dev/tcp/127.0.0.1/9083' 2>/dev/null; then
    ok "HMS    127.0.0.1:9083"
  else
    bad "HMS    127.0.0.1:9083"; failed=1
  fi
  if "${COMPOSE[@]}" exec -T postgres pg_isready -U hive -d metastore >/dev/null 2>&1; then
    ok "Postgres metastore"
  else
    bad "Postgres metastore"; failed=1
  fi

  echo
  log "4. Trino 端到端"
  if [[ "${trino_up}" != "1" ]]; then
    warn "Trino 未启动，跳过端到端查询（bin/infra.sh up trino 可补起）"
  elif "${COMPOSE[@]}" exec -T trino trino \
      --server localhost:8080 --execute 'select 1' >/dev/null 2>&1; then
    ok "Trino 能执行查询"

    local tables
    if tables="$("${COMPOSE[@]}" exec -T trino trino \
        --server localhost:8080 --catalog iceberg --schema lake \
        --execute 'show tables' 2>/dev/null)"; then
      if [[ -z "${tables//[[:space:]]/}" ]]; then
        warn "iceberg.lake 还是空的：先跑 MVN_PROFILE=s3 bin/dev-batch.sh --job all"
      else
        ok "iceberg.lake 表：$(tr '\n' ' ' <<<"${tables}")"
        if "${COMPOSE[@]}" exec -T trino trino \
            --server localhost:8080 --execute \
            'select count(*) from iceberg.lake.silver_orders' >/dev/null 2>&1; then
          ok "Iceberg 表可读（silver_orders 查询通过）"
        else
          warn "Trino 能连 Iceberg，但 silver_orders 读不出来，看 logs trino"
        fi
      fi
    else
      warn "iceberg.lake schema 还不存在（正常，跑完 init 之后才会有）"
    fi
  else
    bad "Trino 执行查询失败"; failed=1
  fi

  echo
  if [[ "${failed}" == "0" ]]; then
    log "检查通过"
  else
    err "有检查项失败，先看：bin/infra.sh logs <服务名>"
    return 1
  fi
}

# 审计只追加角色（G04.7）：表由服务启动时建（或迁移账号建），这里只负责角色 + 授权/回收。
cmd_audit_roles() {
  need_docker
  local app_password="${LAKE_AUDIT_APP_PASSWORD:-change-me-in-secret-store}"
  local maint_password="${LAKE_AUDIT_MAINTENANCE_PASSWORD:-change-me-in-secret-store}"
  if ! "${COMPOSE[@]}" exec -T postgres psql -X -U hive -d metastore \
      -At -c "select to_regclass('lake_audit.events') is not null" 2>/dev/null | grep -qx t; then
    err "lake_audit.events 还不存在：先启动一次 lake-service（它会在启动时建表），或先跑 51_audit_events.sql"
    exit 1
  fi
  log "应用 lake_audit 角色与授权（infra/postgres/audit_roles.sql）"
  "${COMPOSE[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U hive -d metastore \
    < postgres/audit_roles.sql >/dev/null
  # 密码从环境变量注入（不写进仓库）；psql 变量 :'pw' 负责转义引号
  printf "ALTER ROLE lake_audit_app PASSWORD :'app_pw';\nALTER ROLE lake_audit_maintenance PASSWORD :'maint_pw';\n" \
    | "${COMPOSE[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U hive -d metastore \
        -v app_pw="${app_password}" -v maint_pw="${maint_password}" >/dev/null
  ok "角色 lake_audit_app（仅 INSERT/SELECT events）/ lake_audit_maintenance（清理用 SELECT/INSERT/DELETE）已就绪"
  if [[ "${app_password}" == "change-me-in-secret-store" ]]; then
    warn "用的是占位密码：生产请用 LAKE_AUDIT_APP_PASSWORD / LAKE_AUDIT_MAINTENANCE_PASSWORD 注入真实密钥"
  fi
  cat <<EOF

  下一步（任选）：
    验收只追加：bin/audit-append-only-check.sh
    保留期清理（维护账号，默认 dry-run）：
      LAKE_AUDIT__DB_URL=jdbc:postgresql://localhost:5432/metastore \
      LAKE_AUDIT__DB_USER=lake_audit_maintenance \
      LAKE_AUDIT__DB_PASSWORD=${LAKE_AUDIT_MAINTENANCE_PASSWORD:-change-me-in-secret-store} \
      bin/dev-batch.sh --job audit-retention
    服务改用该账号（需先停服务）：
      LAKE_AUDIT_DB_URL=jdbc:postgresql://localhost:5432/metastore \\
      LAKE_AUDIT_DB_USER=lake_audit_app \\
      LAKE_AUDIT_DB_PASSWORD=\${LAKE_AUDIT_APP_PASSWORD:-change-me-in-secret-store} \\
      LAKE_AUDIT_AUTO_DDL=false bin/lake-service.sh start

EOF
}

cmd="${1:-up}"
shift || true

case "${cmd}" in
  up)       cmd_up "$@" ;;
  core)     cmd_core ;;
  stop)     cmd_stop "$@" ;;
  down)     need_docker; "${COMPOSE[@]}" "${PROFILES[@]}" down ;;
  clean)
    confirmed=0
    for arg in "$@"; do
      case "${arg}" in
        --yes) confirmed=1 ;;
        *) warn "忽略未知参数：${arg}" ;;
      esac
    done
    if [[ "${confirmed}" != "1" ]]; then
      err "clean 会删除 pgdata / miniodata / trinodata / promdata / grafanadata 数据卷（不可恢复）。"
      err "确认已有可用备份并要删除时请加 --yes（见 docs/BACKUP_RESTORE.md）。"
      exit 2
    fi
    if [[ "${LAKE_ENV:-}" == "prod" ]]; then
      err "生产环境禁用 infra.sh clean（LAKE_ENV=prod）"
      exit 2
    fi
    need_docker
    warn "将删除 pgdata / miniodata / trinodata / promdata / grafanadata 数据卷（已确认 --yes）"
    "${COMPOSE[@]}" "${PROFILES[@]}" down -v
    ;;
  ps|status) need_docker; "${COMPOSE[@]}" "${PROFILES[@]}" ps ;;
  logs)     need_docker; "${COMPOSE[@]}" "${PROFILES[@]}" logs -f --tail=200 "$@" ;;
  restart)  need_docker; "${COMPOSE[@]}" "${PROFILES[@]}" restart "$@" ;;
  psql)     need_docker; "${COMPOSE[@]}" exec postgres psql -U hive -d metastore "$@" ;;
  audit-roles) cmd_audit_roles ;;
  doctor)   cmd_doctor ;;
  -h|--help|help) usage ;;
  *) usage ;;
esac
