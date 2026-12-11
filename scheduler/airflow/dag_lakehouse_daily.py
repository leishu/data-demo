"""每日湖仓任务：readiness → ingest → transform → quality → publish。

作业不在 DAG 里直接跑 Spark，而是交给 lake-service 编排：
bin/scheduled-batch.sh 用 (job, 逻辑日期, 运行类型) 生成幂等键，同一天重试不会产生重复运行。
需要维护作业单独走 dag_lakehouse_maintain.py，不挂在这条链上。

退出码契约（scheduled-batch.sh）：
  0 成功 / 1 MANUAL / 2 参数错误 / 3 RETRYABLE / 4 BLOCKING
Airflow 重试策略：只有 RETRYABLE(3) 才重试。BashOperator 的 retries 不能按退出码条件生效，
所以在命令里做有上限的重试循环；Airflow 层 retries=0，避免 MANUAL/BLOCKING 也被重试。

Worker 需要这些环境变量（也可用 Airflow Connections / Variables 注入）：
  LAKEHOUSE_HOME      仓库根目录
  LAKE_BASE_URL       lake-service 地址，默认 http://localhost:8088
  LAKE_SCHED_USER     默认 operator
  LAKE_SCHED_PASSWORD 默认 operator
"""

import base64
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor

# 只有退出码 3（RETRYABLE）重试；1（MANUAL）/4（BLOCKING）立即返回。
LAKE_CMD = (
    'cd "$LAKEHOUSE_HOME" && '
    'for attempt in 1 2 3; do '
    '  bin/scheduled-batch.sh --job %s --date "{{ ds }}" --kind daily --wait --timeout 3600; '
    '  code=$?; '
    '  if [ "$code" -ne 3 ] || [ "$attempt" -eq 3 ]; then exit "$code"; fi; '
    '  echo "RETRYABLE，$((attempt * 5)) 分钟后重试（第 $attempt 次）"; '
    '  sleep $((attempt * 300)); '
    'done'
)


def _readiness_ready(**context):
    """返回 True 表示就绪；503/未就绪返回 False 让 Sensor 继续等待。"""
    base_url = os.environ.get("LAKE_BASE_URL", "http://localhost:8088")
    user = os.environ.get("LAKE_SCHED_USER", "operator")
    password = os.environ.get("LAKE_SCHED_PASSWORD", "operator")
    logical_date = context["ds"]
    url = f"{base_url}/api/batch/readiness/ingest?date={logical_date}"
    req = urllib.request.Request(url)
    credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
    req.add_header("Authorization", f"Basic {credentials}")
    req.add_header("Accept", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read())
            return bool(data.get("ready"))
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            # 查询引擎/网关暂时不可用：继续等，不要立刻把整条 DAG 判死
            return False
        raise AirflowException(f"读取就绪信号失败: HTTP {e.code}") from e
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        # 服务重启/网络抖动同样按「未就绪」重试，Sensor 到 timeout 才失败；
        # 直接抛异常会让一次连接拒绝就把整条 DAG 判死。
        return False


with DAG(
    dag_id="lakehouse_daily",
    description="湖仓每日 readiness → ingest → transform → quality → publish（经 lake-service 编排）",
    schedule="0 1 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "lakehouse",
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        # 必须覆盖命令内 3 次重试的最坏耗时：3 × 3600s + 5min + 10min ≈ 195min。
        # 设得比单次 --timeout 还短，Airflow 会在重试循环跑完前把任务杀掉。
        "execution_timeout": timedelta(minutes=210),
    },
    tags=["lakehouse", "batch"],
) as dag:
    # 先发布就绪信号：ops.data_readiness 没有生产者时，下游 readiness 永远等不到结果
    readiness_publish = BashOperator(
        task_id="readiness_publish",
        bash_command=LAKE_CMD % "readiness",
    )
    readiness = PythonSensor(
        task_id="readiness",
        python_callable=_readiness_ready,
        mode="reschedule",
        poke_interval=300,
        timeout=3600,
    )
    ingest = BashOperator(
        task_id="ingest",
        bash_command=LAKE_CMD % "ingest",
    )
    transform = BashOperator(
        task_id="transform",
        bash_command=LAKE_CMD % "transform",
    )
    # quality 不重试：BLOCKING 语义，失败即阻断下游
    quality = BashOperator(
        task_id="quality",
        bash_command=LAKE_CMD % "quality",
    )
    # publish 只在前置全成功时运行（默认 all_success）
    publish = BashOperator(
        task_id="publish",
        bash_command=LAKE_CMD % "show",
    )

    readiness_publish >> readiness >> ingest >> transform >> quality >> publish
