-- 迁移 V11：silver 增加 dt 身份分区（分区演进，纯元数据变更，不改写已有数据文件）。
-- dt 就派生自 event_time（UTC），与 days(event_time) 取值一一对应，所以分区数不增加：
-- 多出来的只是「按 dt 的谓词也能裁剪」这件事——管道日历按 dt 聚合 silver 时不再全表扫描。
-- 保留 days(event_time)：质量检查按 event_time 半开区间读 silver，丢掉它会把 DQ 的日窗口变成全表扫描。
-- 只影响此后写入的文件；历史文件仍按老 spec 存放，由 maintain 的文件重写逐步收敛。
ALTER TABLE ${silver_table} ADD PARTITION FIELD dt;
