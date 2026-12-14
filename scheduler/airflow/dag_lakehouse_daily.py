"""每日湖仓任务：readiness → ingest → transform → quality → publish。

作业不在 DAG 里直接跑 Spark，而是交给 lake-service 编排：
bin/scheduled-batch.sh 用 (job, 逻辑日期, 运行类型) 生成幂等键，同一天重试不会产生重复运行。
需要维护作业单独走 dag_lakehouse_maintain.py，不挂在这条链上。

退出码契约（scheduled-batch.sh）：
  0 成功 / 1 MANUAL / 2 参数错误 / 3 RETRYABLE / 4 BLOCKING
Airflow 重试策略：只有 RETRYABLE(3) 才重试。BashOperator 的 retries 不能按退出码条件生效，
所以在命令里做有上限的重试循环；Airflow 层 retries=0，避免 MANUAL/BLOCKING 也被重试。

就绪信号是时间序列（ops.data_readiness 追加写，最新一条生效），不是一次性的开关：
Sensor 每次 poke 如果看到未就绪，会重新触发一次 readiness 作业，把落地区的最新状态
写成新信号。只读同一条旧信号的话，晚到的数据永远等不到 ready=true，最后只能超时。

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

# readiness 的报告对象：ingest 能不能入湖，取决于这条源在当天有没有落好数据
READINESS_SOURCE_JOB = "ingest"
# 记住本轮 poke 触发的 readiness runId，避免上一轮还没跑完又叠一个新作业
READINESS_RUN_KEY = "readiness_run_id"


def _request(method, path, logical_date=None):
    """调 lake-service。网络错误/服务端 5xx 返回 (None|5xx, {})，由调用方决定等还是失败。"""
    base_url = os.environ.get("LAKE_BASE_URL", "http://localhost:8088").rstrip("/")
    user = os.environ.get("LAKE_SCHED_USER", "operator")
    password = os.environ.get("LAKE_SCHED_PASSWORD", "operator")
    request = urllib.request.Request(f"{base_url}{path}", method=method)
    credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
    request.add_header("Authorization", f"Basic {credentials}")
    request.add_header("Accept", "application/json")
    if logical_date:
        # 提交类接口（POST /api/batch/{job}）把业务参数收拢进 JSON body；
        # 保留同名 header 以兼容尚未改造的旧端点。GET 不能带 body，只走 header。
        if method == "POST":
            payload = json.dumps({"logicalDate": logical_date, "runKind": "daily"}).encode()
            request.add_header("Content-Type", "application/json")
            request.data = payload
        request.add_header("X-Logical-Date", logical_date)
        request.add_header("X-Run-Kind", "daily")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read()
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            payload = json.loads(body) if body else {}
        except ValueError:
            payload = {}
        return e.code, payload
    except (urllib.error.URLError, TimeoutError, OSError):
        # 服务重启/网络抖动：按「暂时读不到」处理，Sensor 下一轮继续
        return None, {}


def _readiness_view(logical_date):
    status, view = _request(
        "GET", f"/api/batch/readiness/{READINESS_SOURCE_JOB}?date={logical_date}"
    )
    if status == 200:
        return view
    if status in (400, 401, 403):
        # 参数/鉴权错误重试也不会变好，直接让任务失败
        raise AirflowException(f"读取就绪信号失败: HTTP {status}")
    return None


def _run_result(run_id):
    """返回 (status, failureClass)；暂时读不到返回 (None, None)。"""
    status, detail = _request("GET", f"/api/batch/runs/{run_id}")
    if status == 200:
        run = detail.get("run") or {}
        return run.get("status"), run.get("failureClass")
    if status in (400, 401, 403, 404):
        raise AirflowException(f"读取 readiness 运行失败: HTTP {status}")
    return None, None


def _trigger_readiness(logical_date):
    """触发一次 readiness 检查；repeatable 作业不带幂等键，每次都是新运行。"""
    status, run = _request("POST", "/api/batch/readiness", logical_date)
    if status == 202:
        return run.get("id")
    if status in (400, 401, 403):
        raise AirflowException(f"触发 readiness 失败: HTTP {status}")
    # 429/5xx/网络错误：下一轮 poke 再试
    return None


def _readiness_ready(**context):
    """未就绪时重新生产一条就绪信号；返回 True 表示下游可以开始。"""
    logical_date = context["ds"]
    task_instance = context["ti"]

    pending = task_instance.xcom_pull(task_ids="readiness", key=READINESS_RUN_KEY)
    if pending:
        status, failure_class = _run_result(pending)
        if status is None or status in ("QUEUED", "RUNNING"):
            # 上一轮触发的作业还没结束，先不叠新的
            return False
        if status in ("FAILED", "TIMEOUT", "ABORTED") and failure_class in ("BLOCKING", "MANUAL"):
            # 参数/契约类失败重跑也不会变好，别把问题拖成 Sensor 超时
            raise AirflowException(
                f"readiness 失败（{status}/{failure_class}），runId={pending}"
            )
        task_instance.xcom_push(key=READINESS_RUN_KEY, value=None)

    view = _readiness_view(logical_date)
    if view is None:
        # 查询引擎/服务暂时不可用：读不到结论时先不触发，避免每轮都白跑一次 Spark
        return False
    if view.get("ready"):
        return True

    run_id = _trigger_readiness(logical_date)
    if run_id:
        task_instance.xcom_push(key=READINESS_RUN_KEY, value=run_id)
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
    # 就绪信号由 Sensor 自己生产：第一次 poke 先落一条，之后未就绪就每轮重跑一次，
    # 这样晚到的数据能在下一轮 poke 把信号翻成 ready=true。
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

    readiness >> ingest >> transform >> quality >> publish
