-- 迁移 V4：bronze 按上游新增列自动 ADD COLUMNS（纯元数据变更，不改写历史数据文件）。
-- ${columns} 由 IngestJob 按「上游有、bronze 没有」的列注入，每项形如 `col` TYPE。
ALTER TABLE ${bronze_table} ADD COLUMNS (${columns});
