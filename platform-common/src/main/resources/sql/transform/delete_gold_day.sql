-- Spark SQL / Iceberg —— 空日重算：删掉 gold 的一个逻辑日分区。
-- INSERT OVERWRITE 是动态分区覆盖，结果 0 行时不会产生任何分区，旧分区会留下。
-- spike 已确认：Spark 4.1 + Iceberg 1.11 的静态分区覆盖在空结果下也不会删分区，
-- 所以空日必须显式 DELETE（见 IcebergPartitionOverwriteSpikeTest）。
-- 有作业租约保证同一管道串行；失败重跑会再次走这条分支，DELETE 幂等。
DELETE FROM ${gold_table} WHERE dt = ${gold_day};
