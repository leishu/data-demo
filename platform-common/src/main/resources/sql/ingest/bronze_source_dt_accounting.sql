-- 入湖账：按「上游落地日」汇总 bronze，回答「这一天入了几批、多少行、最后是谁写的」。
--
-- 为什么不是 count(*) 按 event_time 分组：bronze 是 INSERT 纯追加，同一天重投会整批再叠一份，
-- 按业务时间统计会把「重投」显示成「业务量增长」。批次从这里看——batch_cnt > 1 就是重投过，
-- 行数要配合 batch_cnt 和 distinct_orders 读，不能直接当业务量。
--
-- source_dt 为 NULL 的行是迁移前的历史数据（source_file 里没有 dt= 段），单独一行露出来，
-- 不并进任何一天，避免把无法归属的行算到某天头上。
SELECT source_dt,
       count(*) AS row_cnt,
       count(DISTINCT run_id) AS batch_cnt,
       count(DISTINCT order_id) AS distinct_orders,
       min(ingest_time) AS first_ingest,
       max(ingest_time) AS last_ingest,
       max_by(run_id, ingest_time) AS last_run_id
FROM ${bronze_table}
GROUP BY source_dt
ORDER BY source_dt DESC NULLS LAST
