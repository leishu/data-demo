-- Spark SQL / Iceberg —— ADS：按天 + 商户 + 品类 + 渠道聚合，天作为分区，支持按分区覆盖重算。
-- channel 由 silver 的 user_id 哈希派生（demo 口径，规则同 V2b：APP / MINI_APP / WEB）。
CREATE TABLE IF NOT EXISTS ${catalog}.${database}.gold_daily_revenue (
  dt             DATE        COMMENT '业务日期',
  merchant_id    STRING      COMMENT '商户号',
  category       STRING      COMMENT '品类',
  channel        STRING      COMMENT '下单渠道(按 user_id 哈希派生：APP/MINI_APP/WEB)',
  order_cnt      BIGINT      COMMENT '有效订单数',
  buyer_cnt      BIGINT      COMMENT '按 (dt, merchant_id, category, channel) 粒度统计的下单用户数；跨分组求和为下单人次，不是去重人数',
  gmv            DECIMAL(18,2) COMMENT '成交总额',
  refund_amount  DECIMAL(18,2) COMMENT '退款金额',
  net_revenue    DECIMAL(18,2) COMMENT '净收入=GMV-退款',
  updated_at     TIMESTAMP   COMMENT '最后更新时间'
)
USING iceberg
PARTITIONED BY (dt)
TBLPROPERTIES (
${table_properties}
);
