-- 迁移 V8：ops.dq_results 补逻辑日列（ADD COLUMNS 是纯元数据操作）。
-- ${columns} 由 InitJob 按实际缺失的列注入；列已在时本语句不执行。
ALTER TABLE ${dq_results_table} ADD COLUMNS (${columns});
