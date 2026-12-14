-- 迁移 V12：bronze 增加 source_dt 身份分区（分区演进，纯元数据变更，不改写已有数据文件）。
-- 入湖账按「上游落地日」聚合（source_dt）、bronze -> silver 的 MERGE 按 event_time 窗口读，
-- 两个谓词各要一个分区字段：只留 days(event_time) 时入湖账全表扫描，只留 source_dt 时 MERGE 全表扫描。
-- source_dt 为 NULL 的历史行落进 null 分区，读侧本来就单独列一行（入湖账的未归属行），语义不变。
-- 只影响此后写入的文件；历史文件仍按老 spec 存放，由 maintain 的文件重写逐步收敛。
ALTER TABLE ${bronze_table} ADD PARTITION FIELD source_dt;
