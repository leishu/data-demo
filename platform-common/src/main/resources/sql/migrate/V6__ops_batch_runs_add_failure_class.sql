-- 迁移 V6：ops.batch_runs 补失败分级列（ADD COLUMNS 是纯元数据操作）。
-- ${columns} 由 InitJob 按实际缺失的列注入；列已在时本语句不执行。
ALTER TABLE ${batch_runs_table} ADD COLUMNS (${columns});
