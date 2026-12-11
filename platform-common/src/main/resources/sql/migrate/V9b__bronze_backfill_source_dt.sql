-- 迁移 V9b：从 source_file 回填历史行的 source_dt（CoW 会重写受影响的数据文件）。
-- 落地区路径形如 .../orders/dt=2026-11-12/part-xxx.parquet，用同一段正则解析；
-- 只更新 source_dt IS NULL 的行，可重复执行；解析不出 dt= 段的旧行保持 NULL，不猜。
UPDATE ${bronze_table}
SET source_dt = TRY_CAST(regexp_extract(source_file, '/dt=([0-9]{4}-[0-9]{2}-[0-9]{2})/', 1) AS DATE)
WHERE source_dt IS NULL AND source_file IS NOT NULL;
