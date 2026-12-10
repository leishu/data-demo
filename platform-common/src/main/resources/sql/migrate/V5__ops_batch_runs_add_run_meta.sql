-- 迁移 V5：ops.batch_runs 补逻辑日与运行类型列（ADD COLUMNS 是纯元数据操作）。
-- ${columns} 由 InitJob 按实际缺失的列注入；两列都在时本语句不执行。
ALTER TABLE ${batch_runs_table} ADD COLUMNS (${columns});
