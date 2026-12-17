-- ============================================================================
-- AdventureWorks Lakehouse - Bronze-to-Silver Reconciliation Queries
-- Extracted from: notebooks/02_silver/02_AdventureWorks_Silver.py
--                 and automation/02_Silver_Refresh.py
-- Note: Standalone SQL reference for Databricks SQL Warehouse inspection.
-- ============================================================================

-- 1. Silver Validation Audit Log Summary (by validation run)
SELECT
    validation_run_id,
    COUNT(*) AS total_tables,
    SUM(bronze_count) AS bronze_records,
    SUM(silver_count) AS silver_records,
    SUM(ABS(difference)) AS total_difference,
    COUNT_IF(status = 'PASS') AS passed_tables,
    COUNT_IF(status = 'FAIL') AS failed_tables,
    MAX(validation_timestamp) AS validation_time
FROM adventureworks.audit.silver_validation_log
GROUP BY validation_run_id
ORDER BY validation_time DESC;

-- 2. Bronze Ingestion Audit Log Summary
SELECT
    validation_run_id,
    COUNT(*) AS total_tables,
    SUM(source_count) AS total_source_rows,
    SUM(target_count) AS total_target_rows,
    SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_tables,
    SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_tables
FROM adventureworks.audit.ingestion_log
GROUP BY validation_run_id;

-- 3. Bronze Refresh Log Inspection (Automation Runs)
SELECT
    run_id,
    target_table,
    source_file,
    source_count,
    target_count,
    operation_name,
    status,
    checked_at
FROM adventureworks.audit.bronze_refresh_log
ORDER BY checked_at DESC, target_table;

-- 4. Direct Bronze vs Silver Returns Reconciliation
SELECT
    'Bronze' AS layer,
    COUNT(*) AS total_records,
    SUM(TRY_CAST(ReturnQuantity AS INT)) AS total_quantity
FROM adventureworks.bronze.returns
UNION ALL
SELECT
    'Silver' AS layer,
    COUNT(*) AS total_records,
    SUM(ReturnQuantity) AS total_quantity
FROM adventureworks.silver.returns;
