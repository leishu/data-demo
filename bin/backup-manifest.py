#!/usr/bin/env python3
"""冷备份 manifest 生成器（G03_DESIGN §3.2.2 / §5.1 块 2）。

只依赖 python3 标准库：通过 Trino HTTP 查询 Iceberg 的 snapshot / 行数 / 分区数 /
schema hash / gmv 口径，生成 manifest.json。刻意不依赖 JDK / Spark / Maven：
备份链路要能在被保护栈不可用时独立运行（G03_DESIGN §1.2）。

schema hash 的规范化必须与 spark-batch 的 RestoreVerifyJob 保持一致：
按列顺序拼接 "name:canonical_type\n" 后取 sha256（十六进制）。
canonical_type 规则见 canonical_type()：varchar/char/string -> string，
timestamp 家族归一为 timestamp / timestamp_ntz，integer -> int，real -> float，
varbinary -> binary，decimal(p,s) 去空格；其余小写去空白。
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.request


def canonical_type(raw: str) -> str:
    text = re.sub(r"\s+", " ", raw.strip().lower())
    if text.startswith("timestamp"):
        if "without time zone" in text or "ntz" in text:
            return "timestamp_ntz"
        return "timestamp"
    if text.startswith("varchar") or text.startswith("char") or text == "string":
        return "string"
    text = re.sub(r"\s*\(\s*", "(", text)
    text = re.sub(r"\s*,\s*", ",", text)
    text = re.sub(r"\s*\)", ")", text)
    aliases = {
        "integer": "int",
        "int": "int",
        "real": "float",
        "varbinary": "binary",
        "binary": "binary",
        "double precision": "double",
    }
    return aliases.get(text, text)


def schema_hash_from_describe(rows: list[list[object]]) -> str:
    lines = []
    for row in rows:
        name = str(row[0]).strip()
        col_type = canonical_type(str(row[1]))
        lines.append(f"{name}:{col_type}")
    payload = "\n".join(lines)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class TrinoClient:
    def __init__(self, base_url: str, user: str, catalog: str, schema: str):
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.catalog = catalog
        self.schema = schema

    def _open(self, url: str, data: bytes | None = None) -> dict:
        headers = {
            "X-Trino-User": self.user,
            "X-Trino-Catalog": self.catalog,
            "X-Trino-Schema": self.schema,
        }
        request = urllib.request.Request(url, data=data, headers=headers)
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)

    def query(self, sql: str) -> list[list[object]]:
        response = self._open(f"{self.base_url}/v1/statement", sql.encode("utf-8"))
        rows: list[list[object]] = []
        while True:
            rows.extend(response.get("data", []))
            next_uri = response.get("nextUri")
            if not next_uri:
                error = response.get("error")
                if error:
                    message = error.get("message", str(error))
                    raise RuntimeError(f"Trino 查询失败: {message} [SQL] {sql}")
                return rows
            response = self._open(next_uri)

    def info_version(self) -> str:
        try:
            info = self._open(f"{self.base_url}/v1/info")
            return str(info.get("nodeVersion", {}).get("version", "unknown"))
        except (urllib.error.URLError, TimeoutError, ValueError):
            return "unknown"


def table_ref(catalog: str, schema: str, table: str) -> str:
    return f'"{catalog}"."{schema}"."{table}"'


def meta_ref(catalog: str, schema: str, table: str, suffix: str) -> str:
    return f'"{catalog}"."{schema}"."{table}${suffix}"'


def relative_to_warehouse(metadata_location: str, warehouse_uri: str) -> str | None:
    """把 metadata_location 映射成备份 warehouse 内的相对路径；映射不了返回 None。"""
    def strip_scheme(uri: str) -> str:
        for prefix in ("file://", "s3a://", "s3://", "file:"):
            if uri.startswith(prefix):
                return uri[len(prefix):]
        return uri

    path = strip_scheme(str(metadata_location).strip())
    base = strip_scheme(str(warehouse_uri).strip()).rstrip("/")
    if not base:
        return None
    if path.startswith(base + "/"):
        return path[len(base) + 1:]
    return None


def check_metadata_locations(tables: list[dict], warehouse_uri: str, inventory_dir: str) -> None:
    """G03_DESIGN §3.2.4 第 8 步：manifest 里的 metadata_location 必须能在备份里找到。"""
    if not inventory_dir:
        return
    for entry in tables:
        location = entry.get("metadata_location")
        if not location:
            raise ValueError(f"表 {entry['table']} 没有 metadata_location，备份入口不完整")
        relative = relative_to_warehouse(location, warehouse_uri)
        if relative is None:
            # 源 URI 与 warehouse_uri 不同（换桶/外部表）时不做强制映射，避免误报
            continue
        full = os.path.join(inventory_dir, *relative.split("/"))
        if not os.path.isfile(full):
            raise ValueError(f"表 {entry['table']} 的 metadata_location 不在备份里: {relative}")


def inventory(inventory_dir: str) -> dict:
    entries = []
    total_bytes = 0
    for root, _dirs, files in os.walk(inventory_dir):
        for name in files:
            full = os.path.join(root, name)
            rel = os.path.relpath(full, inventory_dir).replace(os.sep, "/")
            size = os.path.getsize(full)
            entries.append((rel, size))
            total_bytes += size
    entries.sort()
    digest = hashlib.sha256()
    for rel, size in entries:
        digest.update(f"{rel}\t{size}\n".encode("utf-8"))
    return {"files": len(entries), "bytes": total_bytes, "sha256": digest.hexdigest()}


def build_table_entry(
        client: TrinoClient,
        catalog: str,
        schema: str,
        table: str) -> tuple[dict, dict]:
    fqn = table_ref(catalog, schema, table)
    locations = client.query(
        f'SELECT "file" FROM {meta_ref(catalog, schema, table, "metadata_log_entries")} '
        f'ORDER BY "timestamp" DESC LIMIT 1')
    metadata_location = str(locations[0][0]) if locations else None

    # 用 to_unixtime 而不是直接解析 Trino 的时间戳字符串：后者受会话时区影响，非 UTC 部署会失败。
    snapshots = client.query(
        f'SELECT snapshot_id, CAST(to_unixtime(committed_at) * 1000 AS BIGINT), summary '
        f'FROM {meta_ref(catalog, schema, table, "snapshots")} '
        f'ORDER BY committed_at DESC LIMIT 1')
    # 空表还没有任何快照：manifest 用 -1 表示「无快照」，restore-verify 据此跳过快照比对。
    snapshot_id = -1
    snapshot_ts_ms = None
    summary: dict = {}
    if snapshots:
        snapshot_id = int(snapshots[0][0])
        snapshot_ts_ms = int(snapshots[0][1])
        if isinstance(snapshots[0][2], dict):
            summary = snapshots[0][2]

    row_count = int(client.query(f"SELECT count(*) FROM {fqn}")[0][0])
    partition_count = int(client.query(f"SELECT count(*) FROM {meta_ref(catalog, schema, table, 'partitions')}")[0][0])
    describe_rows = client.query(f"DESCRIBE {fqn}")
    entry = {
        "table": f"{catalog}.{schema}.{table}",
        "metadata_location": metadata_location,
        "snapshot_id": snapshot_id,
        "snapshot_ts_ms": snapshot_ts_ms,
        "row_count": row_count,
        "partition_count": partition_count,
        "schema_hash": schema_hash_from_describe(describe_rows),
    }
    return entry, summary


def main() -> int:
    parser = argparse.ArgumentParser(description="生成冷备份 manifest.json（零 JVM，走 Trino HTTP）")
    parser.add_argument("--trino-url", required=True)
    parser.add_argument("--trino-user", default="demo")
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--database", default="lake")
    parser.add_argument("--catalog-type", default="unknown")
    parser.add_argument("--hive-uri", default="")
    parser.add_argument("--warehouse-uri", required=True)
    parser.add_argument("--tables", required=True, help="逗号分隔的 schema.table，例如 lake.bronze_orders,ops.batch_runs")
    parser.add_argument("--backup-id", required=True)
    parser.add_argument("--env", default="local")
    parser.add_argument("--started-ms", type=int, required=True)
    parser.add_argument("--finished-ms", type=int, required=True)
    parser.add_argument("--pg-dump", default="postgres/metastore.dump")
    parser.add_argument("--pg-sha256", required=True)
    parser.add_argument("--pg-version", default="unknown")
    parser.add_argument("--pg-started-ms", type=int, required=True)
    parser.add_argument("--pg-finished-ms", type=int, required=True)
    parser.add_argument("--hms-schema-version", default="unknown")
    parser.add_argument("--repo-commit", default="unknown")
    parser.add_argument("--lake-service-version", default="unknown")
    parser.add_argument("--inventory-dir", default="")
    parser.add_argument("--config-sha256", default="")
    parser.add_argument("--metric-table", default=None,
                        help="口径表 schema.table；默认 <database>.gold_daily_revenue")
    parser.add_argument("--retention-days", type=int, default=30)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    client = TrinoClient(args.trino_url, args.trino_user, args.catalog, args.database)
    tables = []
    engine_versions = {}
    for spec in [item.strip() for item in args.tables.split(",") if item.strip()]:
        if "." not in spec:
            raise ValueError(f"表必须以 schema.table 形式给出: {spec}")
        schema, table = spec.split(".", 1)
        entry, summary = build_table_entry(client, args.catalog, schema, table)
        tables.append(entry)
        if not engine_versions:
            engine_versions = summary

    check_metadata_locations(tables, args.warehouse_uri, args.inventory_dir)

    metric_spec = args.metric_table or f"{args.database}.gold_daily_revenue"
    if "." not in metric_spec:
        raise ValueError(f"--metric-table 必须是 schema.table 形式: {metric_spec}")
    metric_schema, metric_table = metric_spec.split(".", 1)
    gmv_rows = client.query(
        f"SELECT COALESCE(SUM(gmv), 0) FROM {table_ref(args.catalog, metric_schema, metric_table)}")
    gmv_raw = str(gmv_rows[0][0])
    # 与 SemanticCatalog 的 gmv 口径（SUM(gmv)）保持一致；最小实现只保留这一个口径。
    metrics = [
        {"name": "gmv", "sql_id": "semantic:gmv", "expected": float(gmv_raw), "tolerance": 0.0}
    ]

    finished_ms = args.finished_ms
    until = (dt.datetime.fromtimestamp(finished_ms / 1000, tz=dt.timezone.utc)
             + dt.timedelta(days=args.retention_days)).strftime("%Y-%m-%d")
    manifest = {
        "backup_id": args.backup_id,
        "env": args.env,
        "started_ms": args.started_ms,
        "finished_ms": finished_ms,
        "repo_commit": args.repo_commit,
        "versions": {
            "spark": str(engine_versions.get("engine-version", "unknown")),
            "iceberg": str(engine_versions.get("iceberg-version", "unknown")),
            "trino": client.info_version(),
            "postgres": args.pg_version,
            "lake_service": args.lake_service_version,
        },
        "catalog": {
            "type": args.catalog_type,
            "name": args.catalog,
            "database": args.database,
            "uri": args.hive_uri,
        },
        "warehouse_uri": args.warehouse_uri,
        "postgres": {
            "dump": args.pg_dump,
            "sha256": args.pg_sha256,
            "server_version": args.pg_version,
            "started_ms": args.pg_started_ms,
            "finished_ms": args.pg_finished_ms,
        },
        "metadata": {
            "metadata_id": args.backup_id,
            "source": "cold",
            "batch": args.backup_id,
            "dump": args.pg_dump,
            "sha256": args.pg_sha256,
            "hms_schema_version": args.hms_schema_version,
            "started_ms": args.pg_started_ms,
            "finished_ms": args.pg_finished_ms,
        },
        "tables": tables,
        "metrics": metrics,
        "object_inventory": inventory(args.inventory_dir) if args.inventory_dir else {"files": 0, "bytes": 0, "sha256": ""},
        "config_sha256": args.config_sha256,
        "retention": {"until": until, "legal_hold": False},
    }
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    tmp_path = f"{args.out}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    os.replace(tmp_path, args.out)
    print(f"[backup-manifest] tables={len(tables)} metrics=1 out={args.out}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - CLI 入口统一打印中文错误并退出非零
        print(f"[backup-manifest] 失败: {exc}", file=sys.stderr)
        sys.exit(1)
