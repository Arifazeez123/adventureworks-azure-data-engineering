-- ============================================================================
-- AdventureWorks Lakehouse - Silver Quality & Referential Integrity Checks
-- Extracted from: notebooks/02_silver/02_AdventureWorks_Silver.py
-- Note: Standalone SQL reference for Databricks SQL Warehouse inspection.
-- ============================================================================

-- 1. Silver Sales Grain & Quantity Check
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT SalesOrderLineKey) AS unique_keys,
    SUM(OrderQuantity) AS total_units,
    MIN(OrderDate) AS first_order,
    MAX(OrderDate) AS last_order
FROM adventureworks.silver.sales;

-- 2. Silver Customers Summary & Data Quality Status
SELECT
    COUNT(*) AS total_customers,
    COUNT(DISTINCT CustomerKey) AS unique_customers,
    MIN(AnnualIncome) AS minimum_income,
    MAX(AnnualIncome) AS maximum_income,
    ROUND(AVG(AnnualIncome), 2) AS average_income,
    SUM(CASE WHEN HomeOwner THEN 1 ELSE 0 END) AS home_owners,
    SUM(CASE WHEN Gender = 'Unknown' THEN 1 ELSE 0 END) AS unknown_gender,
    SUM(CASE WHEN DataQualityStatus = 'PASS' THEN 1 ELSE 0 END) AS dq_pass_count
FROM adventureworks.silver.customers;

-- 3. Silver Products Summary
SELECT
    COUNT(*) AS total_products,
    COUNT(DISTINCT ProductKey) AS unique_products,
    COUNT(DISTINCT ProductSKU) AS unique_skus,
    MIN(ProductCost) AS minimum_cost,
    MAX(ProductCost) AS maximum_cost,
    MIN(ProductPrice) AS minimum_price,
    MAX(ProductPrice) AS maximum_price
FROM adventureworks.silver.products;

-- 4. Silver Calendar Continuity Summary
SELECT
    COUNT(*) AS total_days,
    COUNT(DISTINCT DateKey) AS unique_date_keys,
    MIN(`Date`) AS start_date,
    MAX(`Date`) AS end_date,
    COUNT(DISTINCT Year) AS total_years,
    COUNT(DISTINCT YearMonth) AS total_months,
    SUM(CASE WHEN IsWeekend THEN 1 ELSE 0 END) AS weekend_days,
    SUM(CASE WHEN IsWeekday THEN 1 ELSE 0 END) AS weekdays
FROM adventureworks.silver.calendar;

-- 5. Referential Integrity Check: Orphan Customers in Sales
SELECT COUNT(*) AS orphan_customers
FROM adventureworks.silver.sales s
LEFT ANTI JOIN adventureworks.silver.customers c
    ON s.CustomerKey = c.CustomerKey;

-- 6. Referential Integrity Check: Orphan Territories in Sales and Returns
SELECT
    'Sales' AS source_table,
    COUNT(*) AS orphan_records
FROM adventureworks.silver.sales s
LEFT ANTI JOIN adventureworks.silver.territories t
    ON s.TerritoryKey = t.TerritoryKey
UNION ALL
SELECT
    'Returns' AS source_table,
    COUNT(*) AS orphan_records
FROM adventureworks.silver.returns r
LEFT ANTI JOIN adventureworks.silver.territories t
    ON r.TerritoryKey = t.TerritoryKey;
