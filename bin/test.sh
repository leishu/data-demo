#!/usr/bin/env bash
# 单模块测试：只要给了 -pl 就自动补 -am。
#
#   bin/test.sh                                     # 全 reactor 跑 test
#   bin/test.sh -pl platform-common                 # 最快的一轮（platform-common 单测都在这里）
#   bin/test.sh -pl lake-service -Dtest=BatchJobServiceTest
#                                                   # -Dtest 只命名单个类时，会自动补
#                                                   # -Dsurefire.failIfNoSpecifiedTests=false
#                                                   # 让上游模块「没匹配到」不算失败
#   bin/test.sh -pl spark-batch verify              # 显式给目标就按你的来
#
# 为什么要自动补 -am：`mvn -pl lake-service test` 会把 platform-common 解析成
# ~/.m2 里的**旧快照**。表现是编译期「找不到新增的类/方法」，或者更糟——编译过了但跑的是
# 上一次 install 的行为，报 NoClassDefFoundError / 断言对不上（12-10 的 RunSemantics 就是这么踩的）。
# 加了 -am 之后上游模块在同一个 reactor 里现编，target/classes 直接进 classpath，不用先 install。
set -euo pipefail
cd "$(dirname "$0")/.."

find_jdk21() {
  if [[ -n "${JAVA21_HOME:-}" && -x "${JAVA21_HOME}/bin/java" ]]; then
    echo "${JAVA21_HOME}"; return 0
  fi
  # CI / asdf / SDKMAN 通常只设 JAVA_HOME；只有确实是 21 才采用，避免把 JDK 11 当 21 用
  if [[ -n "${JAVA_HOME:-}" && -x "${JAVA_HOME}/bin/java" ]] \
      && "${JAVA_HOME}/bin/java" -version 2>&1 | grep -q '"21'; then
    echo "${JAVA_HOME}"; return 0
  fi
  local cand
  for cand in "${HOME}"/soft/jdk-21* /usr/lib/jvm/java-21-openjdk-*; do
    if [[ -x "${cand}/bin/java" ]] && "${cand}/bin/java" -version 2>&1 | grep -q '"21'; then
      echo "${cand}"; return 0
    fi
  done
  return 1
}

JAVA21="$(find_jdk21)" || {
  echo "找不到 JDK 21：export JAVA21_HOME=/path/to/jdk-21 后重试" >&2
  exit 1
}

REPO_ARGS=()
[[ -d "${HOME}/.m2/repository" ]] && REPO_ARGS+=("-Dmaven.repo.local=${HOME}/.m2/repository")

MVN_ARGS=("$@")
if [[ ${#MVN_ARGS[@]} -eq 0 ]]; then
  MVN_ARGS=(test)
fi

# 扫一遍参数：-pl 有没有配套的 -am；有没有显式的生命周期/插件目标。
HAS_PROJECTS=0
HAS_ALSO_MAKE=0
HAS_GOAL=0
EXPECT_VALUE=0
for arg in "${MVN_ARGS[@]}"; do
  if [[ "${EXPECT_VALUE}" -eq 1 ]]; then
    EXPECT_VALUE=0
    continue
  fi
  case "$arg" in
    -pl|--projects) HAS_PROJECTS=1; EXPECT_VALUE=1 ;;
    -pl=*|--projects=*) HAS_PROJECTS=1 ;;
    -am|--also-make|-amd|--also-make-dependents) HAS_ALSO_MAKE=1 ;;
    # 这些选项后面跟的是值，值本身不是目标；-Dxxx=yyy 走下面的 -* 分支
    -P|--activate-profiles|-f|--file|-s|--settings|-gs|--global-settings|\
    -T|--threads|-rf|--resume-from|-l|--log-file|-Dtest|-DfailIfNoTests)
      EXPECT_VALUE=1 ;;
    -*) ;;
    *) HAS_GOAL=1 ;;
  esac
done

if [[ "${HAS_PROJECTS}" -eq 1 && "${HAS_ALSO_MAKE}" -eq 0 ]]; then
  MVN_ARGS+=(-am)
  HAS_ALSO_MAKE=1
  echo "已自动补 -am：上游模块在同一次 reactor 里现编，不吃 ~/.m2 的旧快照"
fi

# -am + -Dtest=SomeTest 会互相打架：上游模块里没有这个类，surefire 报
# "No tests were executed" 直接把构建判失败。补一个开关让它对「没匹配到」宽容，
# 否则每次跑单方法测试都要手写一长串 -D。
if [[ "${HAS_ALSO_MAKE}" -eq 1 ]]; then
  HAS_TEST_FILTER=0
  HAS_NO_TEST_GUARD=0
  for arg in "${MVN_ARGS[@]}"; do
    case "$arg" in
      -Dtest=*|--test=*) HAS_TEST_FILTER=1 ;;
      -Dsurefire.failIfNoSpecifiedTests=*|--fail-if-no-specified-tests=*) HAS_NO_TEST_GUARD=1 ;;
    esac
  done
  if [[ "${HAS_TEST_FILTER}" -eq 1 && "${HAS_NO_TEST_GUARD}" -eq 0 ]]; then
    MVN_ARGS+=("-Dsurefire.failIfNoSpecifiedTests=false")
  fi
fi

# 只给了 -pl / -D 这类选项时补一个 test 目标，否则 mvn 报 "No goals have been specified"
[[ "${HAS_GOAL}" -eq 1 ]] || MVN_ARGS+=(test)

echo "使用 JDK: ${JAVA21}"
export JAVA_HOME="${JAVA21}"
export PATH="${JAVA21}/bin:${PATH}"

mvn -B "${REPO_ARGS[@]}" "${MVN_ARGS[@]}"
