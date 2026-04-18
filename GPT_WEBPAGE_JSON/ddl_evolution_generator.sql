
-- Auto DDL Evolution Script (Snowflake)
-- Detect new columns and apply ALTER TABLE ADD COLUMN

-- Example pattern:
-- ALTER TABLE target_table ADD COLUMN IF NOT EXISTS column_name STRING;

-- Use metadata-driven automation to compare INFORMATION_SCHEMA.COLUMNS
-- with inferred JSON schema and generate ALTER statements dynamically.

