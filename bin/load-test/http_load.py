"""HTTP 压测（可选工具，只依赖 Python 标准库，由 bin/load-test.sh 调用）。

打 /api/query，统计状态码与延迟分位；用户名/口令/SQL 走环境变量，避免出现在进程参数里：
LAKE_LOAD_TEST_USER / LAKE_LOAD_TEST_PASSWORD / LAKE_LOAD_TEST_SQL。
"""

import argparse
import base64
import concurrent.futures
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter


def parse_args():
    parser = argparse.ArgumentParser(description="lake-service 查询入口压测")
    parser.add_argument("--url", default="http://127.0.0.1:8088/api/query")
    parser.add_argument("--threads", type=int, default=32)
    parser.add_argument("--count", type=int, default=3, help="每个线程的请求数")
    return parser.parse_args()


def worker(url, auth_header, body, count):
    results = []
    for _ in range(count):
        request = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "Authorization": auth_header},
            method="POST",
        )
        begin = time.perf_counter()
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                status = response.status
                response.read()
        except urllib.error.HTTPError as error:
            status = error.code
            error.read()
        except Exception as error:  # 连接失败/超时按类型计数，不当作服务端状态码
            status = type(error).__name__
        results.append((status, (time.perf_counter() - begin) * 1000))
    return results


def percentile(sorted_latencies, fraction):
    if not sorted_latencies:
        return 0
    index = min(len(sorted_latencies) - 1, int(len(sorted_latencies) * fraction))
    return sorted_latencies[index]


def main():
    args = parse_args()
    user = os.environ.get("LAKE_LOAD_TEST_USER", "viewer")
    password = os.environ.get("LAKE_LOAD_TEST_PASSWORD", "viewer")
    sql = os.environ.get("LAKE_LOAD_TEST_SQL", "select 1")
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    auth_header = f"Basic {token}"
    body = json.dumps({"sql": sql, "maxRows": 1}).encode()

    begin = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as pool:
        futures = [
            pool.submit(worker, args.url, auth_header, body, args.count)
            for _ in range(args.threads)
        ]
        results = [item for future in futures for item in future.result()]
    elapsed = time.perf_counter() - begin

    statuses = Counter(status for status, _ in results)
    latencies = sorted(latency for _, latency in results)
    print(f"[http] url={args.url} threads={args.threads} count={args.count} sql={sql}")
    print(f"[http] total={len(results)} elapsed={elapsed:.2f}s statuses={dict(statuses)}")
    print(
        f"[http] p50={percentile(latencies, 0.5):.0f}ms "
        f"p95={percentile(latencies, 0.95):.0f}ms "
        f"p99={percentile(latencies, 0.99):.0f}ms "
        f"max={(latencies[-1] if latencies else 0):.0f}ms"
    )


if __name__ == "__main__":
    main()
