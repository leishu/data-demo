-- 迁移 V7：ops.batch_runs 补运行序号列（ADD COLUMNS 是纯元数据操作）。
-- ${columns} 由 InitJob 按实际缺失的列注入；列已在时本语句不执行。
-- 老记录没有这一列，读取侧按 null 处理（归档是「每次运行一行」的事件流，run_id 才是主键）。
ALTER TABLE ${batch_runs_table} ADD COLUMNS (${columns});
