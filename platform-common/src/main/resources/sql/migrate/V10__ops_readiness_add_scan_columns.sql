-- 迁移 V10：ops.data_readiness 补库存扫描列（check_kind / bytes / arrived_ms / arrival_basis）。
-- 基表 DDL（55_ops_data_readiness.sql）已带这四列；本迁移服务「旧环境已建 8 列表」的升级路径。
-- 列定义按表专用（Migrations.readinessColumnDefinition），不进通用列注册表；
-- ${columns} 由 InitJob 按实际缺失的列注入，列已在时本语句不执行。
-- 老环境的历史行 check_kind 为 NULL，读侧已用「GATE OR NULL」兼容，不回填不猜。
ALTER TABLE ${data_readiness_table} ADD COLUMNS (${columns});
