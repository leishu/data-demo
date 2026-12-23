-- 迁移 V14：gold 加 channel 列（纯元数据变更；老快照缺值列自动返回 NULL）。
-- 历史分区加列后 channel 为 NULL：gold 是聚合表，无法仅靠 UPDATE 拆分渠道，
-- 需要重跑 transform 覆盖对应日期窗口（由 silver 按 user_id 哈希派生重算），
-- 否则按 channel 分组/过滤时看不到旧分区数据。
-- 新装环境由基表 DDL（30_gold_daily_revenue.sql）直接带上该列，不跑本迁移。
-- 只能追加在末尾，不能写 AFTER category：Hive Metastore 的 alter_table 按位置校验
-- 已有列类型，把新列插到中段会让后续的 buyer_cnt/net_revenue 等列位置前移，直接报
-- "columns have types incompatible with the existing columns in their respective positions"。
-- 读侧 SQL 都显式列列名，列顺序不影响查询；基表 DDL 也把 channel 放在末尾保持一致。
ALTER TABLE ${gold_table} ADD COLUMNS (channel STRING COMMENT '下单渠道(按 user_id 哈希派生)');
