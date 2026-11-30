#!/usr/bin/env bash
# 可选压测工具（不进 CI 默认流程）：配额行锁直连 Postgres / 查询入口 HTTP 压测。
#
#   bin/load-test.sh quota [threads=32] [ops=300] [max-concurrent=64] [pool-size=16]
#   bin/load-test.sh http  [threads=32] [count=3] [url=http://127.0.0.1:8088/api/query]
#
# 环境变量：
#   LAKE_LOAD_TEST_DB_URL / DB_USER / DB_PASSWORD   配额压测的状态库连接（默认 infra 的 metastore/hive/hive）
#   LAKE_LOAD_TEST_SKIP_TRUNCATE=1                  配额压测不清空 query_events / query_leases
#   LAKE_LOAD_TEST_USER / PASSWORD                  HTTP 压测的 Basic 账号（默认 viewer/viewer）
#   LAKE_LOAD_TEST_SQL                              HTTP 压测的 SQL（默认 select 1）
#
# 注意：quota 模式默认会 TRUNCATE lake_batch.query_events / query_leases。
# 不要在仍有用户查询的共享状态库上跑；只清配额表，不碰 batch_runs / 日志 / 审计。
# 需要 JDK 21 + Maven；HTTP 模式只需 Python 3 标准库，且服务要先起来。
set -euo pipefail
SCRIPT="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
ROOT="$(cd "$(dirname "$SCRIPT")/.." && pwd)"
ASSETS="$ROOT/bin/load-test"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

log() { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
err() { printf '\033[1;31m[x]\033[0m %s\n' "$*" >&2; }

usage() {
  cat <<'EOF'
用法: bin/load-test.sh <quota|http|help> [参数]

  quota [threads=32] [ops=300] [max-concurrent=64] [pool-size=16]
        直连状态库反复 acquire/release，测分片计数器的吞吐与延迟分位。
        改第 4 个参数对比池 4/16/32；默认会清空配额表（见脚本头注释）。

  http [threads=32] [count=3] [url=http://127.0.0.1:8088/api/query]
        用 Basic 账号并发打查询接口，统计 200/429/5xx 与延迟分位；服务需先启动。

  help 显示本帮助
EOF
}

find_jdk21() {
  local candidate
  if [[ -n "${JAVA21_HOME:-}" && -x "${JAVA21_HOME}/bin/java" ]]; then
    echo "$JAVA21_HOME"; return 0
  fi
  if [[ -n "${JAVA_HOME:-}" && -x "${JAVA_HOME}/bin/java" ]] \
      && "${JAVA_HOME}/bin/java" -version 2>&1 | grep -q '"21'; then
    echo "$JAVA_HOME"; return 0
  fi
  for candidate in "${HOME}"/soft/jdk-21* "${HOME}"/soft/jdk21* /usr/lib/jvm/java-21-openjdk-*; do
    if [[ -x "${candidate}/bin/java" ]] && "${candidate}/bin/java" -version 2>&1 | grep -q '"21'; then
      echo "$candidate"; return 0
    fi
  done
  return 1
}

quota() {
  local threads="${1:-32}" ops="${2:-300}" max_concurrent="${3:-64}" pool_size="${4:-16}"
  local java_home classpath
  java_home="$(find_jdk21)" || { err "需要 JDK 21：设 JAVA21_HOME 指到 jdk-21 目录"; exit 1; }
  export JAVA_HOME="$java_home"
  export PATH="${java_home}/bin:${PATH}"

  log "编译 lake-service 与压测工具（临时目录 $WORK）"
  mvn -q -pl lake-service -am -DskipTests compile
  mvn -q -pl lake-service dependency:build-classpath -Dmdep.outputFile="$WORK/classpath.txt"
  classpath="$ROOT/lake-service/target/classes:$(cat "$WORK/classpath.txt")"
  mkdir -p "$WORK/classes"
  javac -proc:none -cp "$classpath" -d "$WORK/classes" "$ASSETS/QuotaLoadBench.java"

  log "配额压测: threads=$threads ops=$ops maxConcurrent=$max_concurrent pool=$pool_size"
  java -cp "$WORK/classes:$classpath" \
    com.demo.lake.server.query.service.QuotaLoadBench \
    "$threads" "$ops" "$max_concurrent" "$pool_size"
}

http_load() {
  local threads="${1:-32}" count="${2:-3}"
  local url="${3:-${LAKE_LOAD_TEST_URL:-http://127.0.0.1:8088/api/query}}"
  command -v python3 >/dev/null 2>&1 || { err "需要 python3（只用标准库，无需 pip 安装）"; exit 1; }
  log "HTTP 压测: url=$url threads=$threads count=$count"
  python3 "$ASSETS/http_load.py" --url "$url" --threads "$threads" --count "$count"
}

case "${1:-help}" in
  quota) shift; quota "$@" ;;
  http) shift; http_load "$@" ;;
  help|-h|--help) usage ;;
  *)
    err "未知命令: $1"
    usage
    exit 2
    ;;
esac
