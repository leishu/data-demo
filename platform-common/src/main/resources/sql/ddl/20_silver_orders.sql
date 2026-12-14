-- Spark SQL / Iceberg —— DWD：与 ODS 同粒度，已清洗去重，追加派生列 is_refund / dt。
--
-- 分区是两个字段：days(event_time) 让事件时间窗口（质量检查、回填）裁剪，
-- dt 让「按业务日」的查询（管道日历的 silver 聚合、gold 重算的条件）真正裁剪。
-- dt 就派生自 event_time（UTC），两者取值一一对应，所以分区数不增加，只是把两种谓词都变成可裁剪。
-- 早期表只有 days(event_time)，由 InitJob 的 prepareSilverPartition 做分区演进；
-- 历史文件仍按老 spec 存放，随 maintain 的重写逐步收敛（只影响裁剪效率，不影响结果）。
CREATE TABLE IF NOT EXISTS ${catalog}.${database}.silver_orders (
  order_id     STRING      COMMENT '订单号(主键)',
  user_id      STRING      COMMENT '用户号',
  merchant_id  STRING      COMMENT '商户号',
  category     STRING      COMMENT '品类',
  amount       DECIMAL(12,2) COMMENT '订单金额',
  currency     STRING      COMMENT '币种',
  status       STRING      COMMENT 'PAID/REFUNDED/CANCELLED',
  is_refund    BOOLEAN     COMMENT '是否退款',
  dt           DATE        COMMENT '业务日期(UTC)',
  event_time   TIMESTAMP   COMMENT '业务发生时间',
  updated_at   TIMESTAMP   COMMENT '最后更新时间'
)
USING iceberg
PARTITIONED BY (days(event_time), dt)
TBLPROPERTIES (
${table_properties}
);
