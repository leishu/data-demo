"""回填湖仓任务：readiness → ingest → transform → quality。

与日常 DAG 隔离：使用独立 pool（lake_backfill），与日常并行互不干扰。
同一逻辑日只允许一次回填：服务端唯一约束是 (job, logical_date, run_kind)，
重跑会命中已有运行记录，不会重复叠数；换日期才是新回填。

触发方式（Airflow CLI）：
  airflow dags trigger lakehouse_backfill \
    --conf '{"logical_date": "2026-11-01"}'

Worker 需要这些环境变量：
  LAKEHOUSE_HOME      仓库根目录
  LAKE_BASE_URL       lake-service 地址，默认 http://localhost:8088
  LAKE_SCHED_USER     默认 operator
  LAKE_SCHED_PASSWORD 默认 operator
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

# 只有退出码 3（RETRYABLE）重试；MANUAL/BLOCKING 立即返回。
LAKE_BACKFILL_CMD = (
    'cd "$LAKEHOUSE_HOME" && '
    'for attempt in 1 2 3; do '
    '  bin/scheduled-batch.sh --job %s --date "{{ params.logical_date }}" '
    '--kind backfill --wait --timeout 3600; '
    '  code=$?; '
    '  if [ "$code" -ne 3 ] || [ "$attempt" -eq 3 ]; then exit "$code"; fi; '
    '  echo "RETRYABLE，$((attempt * 10)) 分钟后重试（第 $attempt 次）"; '
    '  sleep $((attempt * 600)); '
    'done'
)

with DAG(
    dag_id="lakehouse_backfill",
    description="湖仓回填 readiness → ingest → transform → quality（独立 pool，与日常并行）",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "logical_date": Param(
            default="2026-12-01",
            type="string",
            description="回填逻辑日 YYYY-MM-DD",
        ),
    },
    default_args={
        "owner": "lakehouse",
        "retries": 0,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=120),
        "pool": "lake_backfill",
    },
    tags=["lakehouse", "batch", "backfill"],
) as dag:
    readiness = BashOperator(
        task_id="readiness",
        bash_command=LAKE_BACKFILL_CMD % "readiness",
    )
    ingest = BashOperator(
        task_id="ingest",
        bash_command=LAKE_BACKFILL_CMD % "ingest",
    )
    transform = BashOperator(
        task_id="transform",
        bash_command=LAKE_BACKFILL_CMD % "transform",
    )
    quality = BashOperator(
        task_id="quality",
        bash_command=LAKE_BACKFILL_CMD % "quality",
    )

    readiness >> ingest >> transform >> quality
