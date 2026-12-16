#!/usr/bin/env bash
# 构建 Vue 控制台：产物直接写进 lake-service/src/main/resources/static/ui
#   bin/build-ui.sh            npm install（缺 node_modules 时）+ vite build
#   bin/build-ui.sh --clean    先清 node_modules 再装
set -euo pipefail
cd "$(dirname "$0")/.."

UI_DIR="lake-ui"

find_node() {
  # 1) 显式指定优先：NODE_BIN=/path/to/node bin/build-ui.sh
  if [[ -n "${NODE_BIN:-}" && -x "${NODE_BIN}" ]]; then
    echo "${NODE_BIN}"; return 0
  fi
  # 2) PATH 上的 node（~/.local/bin、nvm、fnm、volta 一般靠这个进来）
  if command -v node >/dev/null 2>&1; then
    command -v node; return 0
  fi
  # 3) 常见安装位置兜底：非登录 shell（zsh/IDE/CI）里 ~/.local/bin 常常不在 PATH 上
  local cand
  for cand in \
    "${HOME}/.local/bin/node" \
    "${HOME}/.local/lib/node/bin/node" \
    "${HOME}"/.nvm/versions/node/*/bin/node \
    "${HOME}/.volta/bin/node" \
    "${HOME}/.asdf/shims/node" \
    "${HOME}"/.local/share/fnm/node-versions/*/installation/bin/node \
    "${HOME}"/.fnm/node-versions/*/installation/bin/node \
    /usr/local/bin/node \
    /opt/homebrew/bin/node \
    "${HOME}"/.workbuddy/binaries/node/versions/*/bin/node; do
    [[ -x "${cand}" ]] && { echo "${cand}"; return 0; }
  done
  return 1
}

NODE_BIN="$(find_node)" || {
  echo "找不到 node（需要 20.19+ / 22.12+）：装一个、把 node 加进 PATH，或用 NODE_BIN=/path/to/node 指定" >&2
  exit 1
}
NODE_DIR="$(dirname "${NODE_BIN}")"
echo "使用 node: $("${NODE_BIN}" -v) (${NODE_BIN})"

# npm/vite 的 shebang 是 `#!/usr/bin/env node`，只给绝对路径还不够，必须把 node 目录放进 PATH，
# 否则 node 不在 PATH 的机器上会报 `/usr/bin/env: "node": 没有那个文件或目录`
export PATH="${NODE_DIR}:${PATH}"

cd "${UI_DIR}"

if [[ "${1:-}" == "--clean" ]]; then
  rm -rf node_modules
fi

if [[ ! -d node_modules ]]; then
  # 默认走官方源；国内网络慢时可以 NPM_REGISTRY=https://registry.npmmirror.com bin/build-ui.sh
  "${NODE_DIR}/npm" install \
    --registry="${NPM_REGISTRY:-https://registry.npmjs.org}" \
    --no-audit --no-fund
fi

"${NODE_DIR}/npm" run build

echo
echo "产物：lake-service/src/main/resources/static/ui"
ls -1 ../lake-service/src/main/resources/static/ui
