"""库存扫描：每 6 小时把落地库存刷一遍（`--job readiness-scan`）。

它不在 `lakehouse_daily` 那条链上，也不该在：库存是**观测链路**，不写业务表、不抢管道租约，
跑失败也不该挡住 ingest/transform/quality（§5.2.1）。单独一条 DAG 的好处是排期互不牵连——
白天出问题重跑日更，不会把库存扫描一起重放。

频率就是页面的数据新鲜度：一天只扫一次，"今日到达"就永远是一天前的快照。`0 */6 * * *`（4 次/天）
把滞后控制在 6 小时内；唯一的强时效点是 `D+1 06:00` 的到达期限，4 次/天足够在期限刚过时就看到红点。

成本是每个 `dt=` 目录一次 `listFiles`（不读文件内容）+ 每次 92 行写入，**不要**并进 `--job all`。

窗口（`--days`）由作业自己的默认值给（92 = 接口跨度的硬上限），DAG 不传日期：
库存扫描没有"检查哪一天"的概念，运行记录的 `logical_date` 只用于幂等键与审计，取 UTC 今天。
`readiness-scan` 在服务端是 repeatable，`scheduled-batch.sh` 因此不发 `Idempotency-Key`——
每次调度都是新运行，不会被当成上一次的重放（那会让第二天的库存永远停在第一次）。

退出码契约同 `bin/scheduled-batch.sh`（0 成功 / 1 MANUAL / 2 参数错 / 3 RETRYABLE / 4 BLOCKING），
只有 3 重试：路径配错（2）或落地区不可达被上游判定（4）重试也不会变好。

Worker 需要这些环境变量（与 dag_lakehouse_daily.py 一致）：
  LAKEHOUSE_HOME      仓库根目录（命令里 `cd "$LAKEHOUSE_HOME"`）
  LAKE_BASE_URL       lake-service 地址，默认 http://localhost:8088
  LAKE_SCHED_USER     默认 operator
  LAKE_SCHED_PASSWORD 默认 operator
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# 与 dag_lakehouse_daily.py 同一套重试写法：Airflow 的 retries 不能按退出码条件生效，
# 所以在命令里做有上限的重试循环（只对 3 = RETRYABLE），Airflow 层 retries=0。
SCAN_CMD = (
    'cd "$LAKEHOUSE_HOME" && '
    'for attempt in 1 2 3; do '
    '  bin/scheduled-batch.sh --job readiness-scan --wait --timeout 900; '
    '  code=$?; '
    '  if [ "$code" -ne 3 ] || [ "$attempt" -eq 3 ]; then exit "$code"; fi; '
    '  echo "RETRYABLE，$((attempt * 2)) 分钟后重试（第 $attempt 次）"; '
    '  sleep $((attempt * 120)); '
    'done'
)

with DAG(
    dag_id="lakehouse_inventory",
    description="落地库存扫描：每 6 小时刷新 ops.data_readiness 的 INVENTORY 行（页面 LANDING 矩阵的唯一事实源）",
    schedule="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "lakehouse",
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        # 命令内最坏耗时 3 × 900s + 2min + 4min ≈ 51min
        "execution_timeout": timedelta(minutes=60),
    },
    tags=["lakehouse", "obs"],
) as dag:
    BashOperator(
        task_id="readiness_scan",
        bash_command=SCAN_CMD,
    )
