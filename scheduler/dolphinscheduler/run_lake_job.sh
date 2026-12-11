#!/usr/bin/env bash
# DolphinScheduler 的 SHELL 任务入口：参数 = 作业名 + 业务日期 + 运行类型。
#
# 在 DS 的任务定义里可以这样传参：
#   ./scheduler/dolphinscheduler/run_lake_job.sh ingest ${bizdate}
#   ./scheduler/dolphinscheduler/run_lake_job.sh ingest ${bizdate} backfill
#   ./scheduler/dolphinscheduler/run_lake_job.sh maintain $(date -u +%F)
#
# 工作目录由脚本自己切到仓库根目录，不必在 DS 里额外配置。
set -euo pipefail

JOB="${1:-}"
DATE="${2:-}"
KIND="${3:-daily}"
if [[ -z "${JOB}" ]]; then
  echo "用法: run_lake_job.sh <job> [YYYY-MM-DD] [daily|backfill]" >&2
  exit 2
fi
if [[ "${KIND}" != "daily" && "${KIND}" != "backfill" ]]; then
  echo "运行类型必须是 daily 或 backfill: ${KIND}" >&2
  exit 2
fi
if [[ "${KIND}" == "backfill" && -z "${DATE}" ]]; then
  # backfill 不默认今天：漏传日期会静默回填「今天」，与 scheduled-batch.sh 的显式 --date 契约不一致
  echo "backfill 必须显式传业务日期（YYYY-MM-DD）" >&2
  exit 2
fi
DATE="${DATE:-$(date -u +%F)}"

cd "$(dirname "$0")/../.."
exec bin/scheduled-batch.sh --job "${JOB}" --date "${DATE}" --kind "${KIND}" --wait
