-- 迁移 V9：bronze 补 source_dt 列（上游落地日，ADD COLUMNS 是纯元数据变更，不改写数据文件）。
-- 加列前写入的历史行没有 source_dt，由 V9b 从 source_file 里的 /dt=YYYY-MM-DD/ 段回填；
-- source_file 里也没有 dt= 段的旧行（如早期自造数时代的行）保持 NULL，不猜。
ALTER TABLE ${bronze_table} ADD COLUMNS (source_dt DATE COMMENT '上游落地日(落地区 dt= 目录名)，入湖时生成');
