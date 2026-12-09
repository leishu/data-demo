-- 入湖 INSERT：列清单与取值表达式由 IngestJob 按「源 schema ∩ bronze schema」注入。
-- 必须保持显式列（${columns} / ${expressions} 由调用方列全），不能用 * 或位置匹配：
-- bronze 被上游自动加列后，依赖完整 schema 的写法会直接挂。
INSERT INTO ${bronze_table} (${columns})
SELECT ${expressions} FROM raw_orders
