#!/usr/bin/env bash
# 安装备份 / 恢复链路依赖的本机命令行工具：pg_dump / psql / pg_restore / aws。
#
# 用于宿主机没有 root、无法 apt 安装 PostgreSQL 客户端与 AWS CLI 的场景：
#   1) 从 PGDG 下载 postgresql-client-<major> 与 libpq5 的 deb，用 dpkg-deb 解包到用户目录；
#   2) 下载 AWS CLI v2 zip，用 python3 解压到用户目录；
#   3) 在 <TOOLS_DIR>/bin 生成包装脚本（注入 LD_LIBRARY_PATH），并软链到 ~/.local/bin。
#
# 可重复执行：已安装则跳过；--force 重新解包/重写包装脚本（下载目录里已有的包会复用）。
# 参考 docs/BACKUP_RESTORE.md 与 bin/backup.sh / bin/restore.sh。
set -euo pipefail

TOOLS_DIR="${LAKE_TOOLS_DIR:-$HOME/workspace/.lake-tools}"
BIN_DIR="${LAKE_TOOLS_BIN_DIR:-$HOME/.local/bin}"
PG_MAJOR="${LAKE_PG_MAJOR:-16}"
FORCE=0

DOWNLOADS="${TOOLS_DIR}/downloads"
TOOLS_BIN="${TOOLS_DIR}/bin"
PG_PREFIX="${TOOLS_DIR}/pg${PG_MAJOR}"
AWS_PREFIX="${TOOLS_DIR}/awscli"
AWS_DIST="${AWS_PREFIX}/aws/dist/aws"

info() { printf '[install-backup-tools] %s\n' "$*"; }
die() { printf '[install-backup-tools] ERROR: %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

usage() {
  cat <<'EOF'
用法: bin/install-backup-tools.sh [--force] [--help]

把 PostgreSQL 客户端（pg_dump / psql / pg_restore，默认 16）和 AWS CLI v2 安装到当前用户目录，
并软链到 ~/.local/bin（不需要 root / apt / sudo）。

环境变量：
  LAKE_TOOLS_DIR      工具解包目录（默认 ~/workspace/.lake-tools）
  LAKE_TOOLS_BIN_DIR  软链目录（默认 ~/.local/bin）
  LAKE_PG_MAJOR       PostgreSQL 主版本（默认 16）
  LAKE_PGDG_DIST      PGDG 仓库代号（默认取 /etc/os-release 的 VERSION_CODENAME，如 jammy-pgdg）
  PG_CLIENT_DEB_URL   直接指定 postgresql-client-<major> 的 deb 地址（跳过索引解析）
  LIBPQ5_DEB_URL      直接指定 libpq5 的 deb 地址
  AWSCLI_ZIP_URL      直接指定 AWS CLI v2 zip 地址

参数：
  --force   忽略「已安装」判断，重新解包（已下载到 downloads/ 的包复用缓存）
  --help    显示本帮助
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force) FORCE=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "未知参数: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

have python3 || die "缺少 python3（解压/解析包索引需要）"
have curl || have wget || die "缺少 curl / wget（下载安装包需要）"

ARCH="$(uname -m)"
case "${ARCH}" in
  x86_64|amd64) DEB_ARCH=amd64; AWS_ARCH=x86_64 ;;
  aarch64|arm64) DEB_ARCH=arm64; AWS_ARCH=aarch64 ;;
  *) die "不支持的 CPU 架构: ${ARCH}" ;;
esac

OS_CODENAME="$(
  # shellcheck disable=SC1091
  . /etc/os-release 2>/dev/null && printf '%s' "${VERSION_CODENAME:-}"
)"
OS_CODENAME="${OS_CODENAME:-jammy}"
PGDG_DIST="${LAKE_PGDG_DIST:-${OS_CODENAME}-pgdg}"

# 下载到 dest；成功返回 0，失败返回 1（不会留下半截文件）。
fetch() {
  local url="$1" dest="$2" part="${2}.part"
  mkdir -p "$(dirname "${dest}")"
  rm -f "${part}"
  if have curl; then
    if curl -fL --retry 3 --retry-delay 2 --connect-timeout 20 --max-time 1800 -o "${part}" "${url}"; then
      mv -f "${part}" "${dest}"
      return 0
    fi
    rm -f "${part}"
  fi
  if have wget; then
    if wget -q --tries=3 --timeout=60 -O "${part}" "${url}"; then
      mv -f "${part}" "${dest}"
      return 0
    fi
    rm -f "${part}"
  fi
  return 1
}

download() {
  local url="$1" dest="$2"
  if [[ -s "${dest}" ]]; then
    info "复用缓存: $(basename "${dest}")"
    return 0
  fi
  info "下载: ${url}"
  if fetch "${url}" "${dest}"; then
    return 0
  fi
  die "下载失败: ${url}"
}

# 从 Packages.gz 中解析指定包的 Filename 字段（相对仓库根，如 pool/main/p/.../*.deb）。
resolve_pgdg_file() {
  local package="$1" index_gz="$2"
  python3 - "${package}" "${index_gz}" <<'PY'
import gzip, sys

package, path = sys.argv[1], sys.argv[2]
wanted = ""
with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
    for block in fh.read().split("\n\n"):
        fields = {}
        for line in block.splitlines():
            if line.startswith(" ") or ": " not in line:
                continue
            key, value = line.split(": ", 1)
            fields[key] = value
        if fields.get("Package") == package:
            wanted = fields.get("Filename", "")
            break
if not wanted:
    sys.exit(1)
print(wanted)
PY
}

resolve_pg_debs() {
  local base="https://apt.postgresql.org/pub/repos/apt/"
  local index_url="${base}dists/${PGDG_DIST}/main/binary-${DEB_ARCH}/Packages.gz"
  local index_gz="${DOWNLOADS}/Packages-${PGDG_DIST}-${DEB_ARCH}.gz"
  local client_file="" libpq_file=""

  if [[ -n "${PG_CLIENT_DEB_URL:-}" && -n "${LIBPQ5_DEB_URL:-}" ]]; then
    PG_CLIENT_DEB="${DOWNLOADS}/$(basename "${PG_CLIENT_DEB_URL%%\?*}")"
    LIBPQ5_DEB="${DOWNLOADS}/$(basename "${LIBPQ5_DEB_URL%%\?*}")"
    download "${PG_CLIENT_DEB_URL}" "${PG_CLIENT_DEB}"
    download "${LIBPQ5_DEB_URL}" "${LIBPQ5_DEB}"
    return 0
  fi

  if [[ -s "${index_gz}" ]] || fetch "${index_url}" "${index_gz}"; then
    client_file="$(resolve_pgdg_file "postgresql-client-${PG_MAJOR}" "${index_gz}" || true)"
    libpq_file="$(resolve_pgdg_file "libpq5" "${index_gz}" || true)"
  else
    info "PGDG 索引下载失败，尝试固定地址回退"
  fi

  if [[ -n "${client_file}" && -n "${libpq_file}" ]]; then
    PG_CLIENT_DEB="${DOWNLOADS}/$(basename "${client_file}")"
    LIBPQ5_DEB="${DOWNLOADS}/$(basename "${libpq_file}")"
    download "${base}${client_file}" "${PG_CLIENT_DEB}"
    download "${base}${libpq_file}" "${LIBPQ5_DEB}"
    return 0
  fi

  # 已知可用的一组固定地址（仅 jammy / amd64 / PG 16）
  if [[ "${DEB_ARCH}" == "amd64" && "${PGDG_DIST}" == "jammy-pgdg" && "${PG_MAJOR}" == "16" ]]; then
    PG_CLIENT_DEB="${DOWNLOADS}/postgresql-client-16_16.16-1.pgdg22.04+1_amd64.deb"
    LIBPQ5_DEB="${DOWNLOADS}/libpq5_19.0-2.pgdg22.04+1_amd64.deb"
    download "${base}pool/main/p/postgresql-16/postgresql-client-16_16.16-1.pgdg22.04+1_amd64.deb" "${PG_CLIENT_DEB}"
    download "${base}pool/main/p/postgresql-19/libpq5_19.0-2.pgdg22.04+1_amd64.deb" "${LIBPQ5_DEB}"
    return 0
  fi

  die "无法解析 PGDG 包地址（${PGDG_DIST}/${DEB_ARCH}），请用 PG_CLIENT_DEB_URL / LIBPQ5_DEB_URL 指定下载地址"
}

install_pg() {
  local pg_bindir="${PG_PREFIX}/usr/lib/postgresql/${PG_MAJOR}/bin"
  if [[ "${FORCE}" != "1" && -x "${pg_bindir}/pg_dump" && -x "${pg_bindir}/psql" && -x "${pg_bindir}/pg_restore" ]]; then
    info "PostgreSQL ${PG_MAJOR} 客户端已安装: ${pg_bindir}（跳过；--force 重装）"
    return 0
  fi
  have dpkg-deb || die "缺少 dpkg-deb（Debian/Ubuntu 包工具），无法解包 PostgreSQL 客户端"
  resolve_pg_debs

  local staging="${PG_PREFIX}.staging.$$"
  rm -rf "${staging}"
  mkdir -p "${staging}"
  info "解包 $(basename "${PG_CLIENT_DEB}") + $(basename "${LIBPQ5_DEB}") -> ${PG_PREFIX}"
  dpkg-deb -x "${PG_CLIENT_DEB}" "${staging}"
  dpkg-deb -x "${LIBPQ5_DEB}" "${staging}"
  rm -rf "${PG_PREFIX}"
  mv "${staging}" "${PG_PREFIX}"
}

install_aws() {
  if [[ "${FORCE}" != "1" && -x "${AWS_DIST}" ]]; then
    info "AWS CLI v2 已安装: ${AWS_DIST}（跳过；--force 重装）"
    return 0
  fi
  local url="${AWSCLI_ZIP_URL:-https://awscli.amazonaws.com/awscli-exe-linux-${AWS_ARCH}.zip}"
  local zip="${DOWNLOADS}/awscli-exe-linux-${AWS_ARCH}.zip"
  download "${url}" "${zip}"

  local staging="${AWS_PREFIX}.staging.$$"
  rm -rf "${staging}"
  mkdir -p "${staging}"
  info "解压 $(basename "${zip}") -> ${AWS_PREFIX}"
  python3 - "${zip}" "${staging}" <<'PY'
import sys, zipfile

zip_path, dest = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(zip_path) as zf:
    zf.extractall(dest)
PY
  chmod +x "${staging}/aws/dist/aws"
  rm -rf "${AWS_PREFIX}"
  mv "${staging}" "${AWS_PREFIX}"
}

write_wrappers() {
  local pg_bindir="${PG_PREFIX}/usr/lib/postgresql/${PG_MAJOR}/bin"
  local libpq_so libpq_dir
  libpq_so="$(find "${PG_PREFIX}/usr/lib" -name 'libpq.so*' -type f -print -quit 2>/dev/null || true)"
  [[ -n "${libpq_so}" ]] || die "未在 ${PG_PREFIX}/usr/lib 下找到 libpq.so"
  libpq_dir="$(dirname "${libpq_so}")"

  mkdir -p "${TOOLS_BIN}" "${BIN_DIR}"
  local tool
  for tool in pg_dump psql pg_restore; do
    [[ -x "${pg_bindir}/${tool}" ]] || die "安装不完整，缺少 ${pg_bindir}/${tool}"
    cat > "${TOOLS_BIN}/${tool}" <<EOF
#!/bin/sh
LD_LIBRARY_PATH="${libpq_dir}\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH}"
export LD_LIBRARY_PATH
exec "${pg_bindir}/${tool}" "\$@"
EOF
    chmod +x "${TOOLS_BIN}/${tool}"
    ln -sf "${TOOLS_BIN}/${tool}" "${BIN_DIR}/${tool}"
  done

  [[ -x "${AWS_DIST}" ]] || die "安装不完整，缺少 ${AWS_DIST}"
  cat > "${TOOLS_BIN}/aws" <<EOF
#!/bin/sh
exec "${AWS_DIST}" "\$@"
EOF
  chmod +x "${TOOLS_BIN}/aws"
  ln -sf "${TOOLS_BIN}/aws" "${BIN_DIR}/aws"
}

verify_tools() {
  info "校验版本："
  "${TOOLS_BIN}/pg_dump" --version
  "${TOOLS_BIN}/psql" --version
  "${TOOLS_BIN}/pg_restore" --version
  "${TOOLS_BIN}/aws" --version 2>&1

  case ":${PATH}:" in
    *":${BIN_DIR}:"*) ;;
    *) info "注意：${BIN_DIR} 不在当前 PATH 中，请执行: export PATH=\"${BIN_DIR}:\$PATH\"" ;;
  esac
  info "完成。备份示例: bin/backup.sh --scope full --conf conf/platform.properties"
}

install_pg
install_aws
write_wrappers
verify_tools
