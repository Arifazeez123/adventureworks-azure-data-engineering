-- ============================================================================
-- AdventureWorks Lakehouse - SCD Type 2 Audit & Verification Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
-- ============================================================================

-- 1. Customer Dimension SCD Type 2 Version Summary
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT CustomerKey) AS unique_customers,
    COUNT(DISTINCT CustomerSK) AS unique_surrogate_keys,
    COUNT_IF(IsCurrent = true) AS active_records,
    COUNT_IF(IsCurrent = false) AS historical_records,
    COUNT_IF(EffectiveTo IS NULL) AS open_records
FROM adventureworks.gold.dim_customer;

-- 2. Verify Exactly One Active Version per CustomerKey (Expected = 0 rows)
SELECT
    CustomerKey,
    COUNT_IF(IsCurrent = true) AS active_versions
FROM adventureworks.gold.dim_customer
GROUP BY CustomerKey
HAVING COUNT_IF(IsCurrent = true) <> 1;

-- 3. Sample SCD Type 2 Columns
SELECT
    CustomerKey,
    CustomerSK,
    FullName,
    AnnualIncome,
    IncomeGroup,
    EffectiveFrom,
    EffectiveTo,
    IsCurrent,
    RowHash
FROM adventureworks.gold.dim_customer
LIMIT 10;

-- 4. Delta Table History Inspection for Customer Dimension
DESCRIBE HISTORY adventureworks.gold.dim_customer;
