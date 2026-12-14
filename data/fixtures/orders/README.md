# orders 契约夹具（测试替身，不是生产数据）

这个目录只放**显式标记的契约夹具**，由 `--job fixture-source --allow-fixture` 生成；
`IngestJob` 永远只读外部落地目录，不知道数据是谁写的。`fixture` 模式必须显式打开，
且只接受路径里含 `fixtures/` 段的本地目录；集群配置固定 `external + allow-fixture=false`。

## 目录布局

```
data/fixtures/orders/
└── dt=YYYY-MM-DD/
    └── part-*.parquet
```

- `dt`：上游约定的逻辑落地日（UTC 自然日）；入湖按 `event_time` 重新分区，两者故意不绑定。
- 格式：Parquet + snappy，`dt=` 目录整目录覆盖写（`df.write().mode("overwrite").parquet(...)`）。
- 写得干净不代表只有数据文件：Spark 提交时会写 `_SUCCESS`，本地文件系统还会生成 `.<part 文件名>.crc` 校验文件。
  两者都不是数据，入湖只认 `part-*.parquet`；做目录比对 / 统计文件数时要排除它们。
- 分区值只体现在 `dt=` 目录名上，不写进文件内容（不做隐藏分区列）。
- 生成：`bin/dev-batch.sh --job fixture-source --conf conf/platform.fixture.properties --days 7 --orders-per-day 2000`。
- 重投：同一天、同一 `--orders-per-day` 生成结果稳定（业务日期作随机种子），可用于「重投两次 silver 行数一致」验收。

## 已声明 schema（对应 bronze_orders 的落地列）

| 列 | 类型 | 可空 | 说明 |
|---|---|---|---|
| order_id | STRING | 否 | 业务主键，形如 `ORD-YYYY-MM-DD-NNNNNNN` |
| user_id | STRING | 否 | 用户号 |
| merchant_id | STRING | 否 | 商户号 |
| category | STRING | 否 | 3C / FASHION / GROCERY / HOME / BEAUTY |
| amount | DECIMAL(12,2) | 否 | 金额，单位元 |
| currency | STRING | 否 | 固定 CNY |
| status | STRING | 否 | PAID / REFUNDED / CANCELLED |
| event_time | TIMESTAMP | 否 | 业务发生时间；约 10% 落在前一天，验证按事件时间分区 |

`ingest_time` / `source_file` / `run_id` 由入湖作业生成，不属于上游 schema。
额外列（ADD COLUMN）由 `IngestJob` 自动 `ADD COLUMNS` 补进 bronze 并在当次写入；
缺列，或已存在的额外列被改类型，都会在写数据之前被 `IngestSchemaGuard` 拒绝。
