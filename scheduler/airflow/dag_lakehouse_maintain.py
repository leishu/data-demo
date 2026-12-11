"""Iceberg 维护作业：rewrite_data_files / rewrite_manifests / expire_snapshots。

刻意和每日 ingest/transform 分开调度（默认每周日凌晨 4 点）：
维护会重写数据文件并清理快照，不适合跟写入作业串在同一条链上抢资源。
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# 与每日/回填 DAG 同一套退出码策略：只有 RETRYABLE(3) 在命令内重试。
MAINTAIN_CMD = (
    'cd "$LAKEHOUSE_HOME" && '
    'for attempt in 1 2 3; do '
    '  bin/scheduled-batch.sh --job maintain --date "{{ ds }}" --kind daily --wait --timeout 5400; '
    '  code=$?; '
    '  if [ "$code" -ne 3 ] || [ "$attempt" -eq 3 ]; then exit "$code"; fi; '
    '  echo "RETRYABLE，$((attempt * 10)) 分钟后重试（第 $attempt 次）"; '
    '  sleep $((attempt * 600)); '
    'done'
)

with DAG(
    dag_id="lakehouse_maintain",
    description="Iceberg 表维护（单独调度，不和 ingest/transform 串跑）",
    schedule="0 4 * * 0",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "lakehouse",
        # 与每日/回填 DAG 一致：只有 scheduled-batch.sh 的 RETRYABLE(3) 才在命令内重试，
        # Airflow 层不按任务结果重试，避免 MANUAL/BLOCKING 被盲目重跑。
        "retries": 0,
        "retry_delay": timedelta(minutes=10),
        # 命令内最多 3 × 5400s + 10min + 20min ≈ 300min；超时要比它长
        "execution_timeout": timedelta(minutes=330),
    },
    tags=["lakehouse", "maintenance"],
) as dag:
    BashOperator(
        task_id="maintain",
        bash_command=MAINTAIN_CMD,
    )
