-- ============================================================================
-- AdventureWorks Lakehouse - Silver-to-Gold Reconciliation Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
--                 and automation/05_Gold_Validation.py
-- Note: Standalone SQL reference for Databricks SQL Warehouse inspection.
-- ============================================================================

-- 1. Gold Validation Audit Log Summary (23 Automated Checks)
SELECT
    validation_run_id,
    check_type,
    COUNT(*) AS total_checks,
    COUNT_IF(status = 'PASS') AS passed,
    COUNT_IF(status = 'FAIL') AS failed,
    MAX(validation_timestamp) AS execution_time
FROM adventureworks.audit.gold_validation_log
GROUP BY
    validation_run_id,
    check_type
ORDER BY execution_time DESC, check_type;

-- 2. Detailed Gold Validation Results for Latest Run
SELECT
    check_type,
    table_name,
    check_name,
    expected_value,
    actual_value,
    status,
    validation_timestamp
FROM adventureworks.audit.gold_validation_log
QUALIFY validation_run_id = FIRST_VALUE(validation_run_id) OVER (ORDER BY validation_timestamp DESC)
ORDER BY check_type, table_name, check_name;

-- 3. Silver vs Gold Row-Count Reconciliation (Current Snapshot)
SELECT 'dim_date' AS table_name,
       (SELECT COUNT(*) FROM adventureworks.silver.calendar) AS silver_count,
       (SELECT COUNT(*) FROM adventureworks.gold.dim_date) AS gold_count
UNION ALL
SELECT 'dim_territory',
       (SELECT COUNT(*) FROM adventureworks.silver.territories),
       (SELECT COUNT(*) FROM adventureworks.gold.dim_territory)
UNION ALL
SELECT 'dim_product',
       (SELECT COUNT(*) FROM adventureworks.silver.products),
       (SELECT COUNT(*) FROM adventureworks.gold.dim_product)
UNION ALL
SELECT 'dim_customer (IsCurrent)',
       (SELECT COUNT(*) FROM adventureworks.silver.customers),
       (SELECT COUNT(*) FROM adventureworks.gold.dim_customer WHERE IsCurrent = true)
UNION ALL
SELECT 'fact_sales',
       (SELECT COUNT(*) FROM adventureworks.silver.sales),
       (SELECT COUNT(*) FROM adventureworks.gold.fact_sales)
UNION ALL
SELECT 'fact_returns',
       (SELECT COUNT(*) FROM adventureworks.silver.returns),
       (SELECT COUNT(*) FROM adventureworks.gold.fact_returns);
