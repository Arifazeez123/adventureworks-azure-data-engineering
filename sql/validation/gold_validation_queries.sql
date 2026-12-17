-- ============================================================================
-- AdventureWorks Lakehouse - Gold Layer Validation & Integrity Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
--                 and automation/05_Gold_Validation.py
-- ============================================================================

-- 1. Dimension Uniqueness Check (dim_date & dim_territory)
SELECT
    'dim_date' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT DateKey) AS unique_keys
FROM adventureworks.gold.dim_date
UNION ALL
SELECT
    'dim_territory',
    COUNT(*),
    COUNT(DISTINCT TerritoryKey)
FROM adventureworks.gold.dim_territory;

-- 2. Seven Fact-to-Dimension Foreign Key Orphan Checks (Expected = 0)
SELECT 'fact_sales.CustomerSK -> dim_customer' AS relationship, COUNT(*) AS orphan_count
FROM adventureworks.gold.fact_sales f
LEFT ANTI JOIN adventureworks.gold.dim_customer d ON f.CustomerSK = d.CustomerSK
UNION ALL
SELECT 'fact_sales.ProductKey -> dim_product', COUNT(*)
FROM adventureworks.gold.fact_sales f
LEFT ANTI JOIN adventureworks.gold.dim_product d ON f.ProductKey = d.ProductKey
UNION ALL
SELECT 'fact_sales.TerritoryKey -> dim_territory', COUNT(*)
FROM adventureworks.gold.fact_sales f
LEFT ANTI JOIN adventureworks.gold.dim_territory d ON f.TerritoryKey = d.TerritoryKey
UNION ALL
SELECT 'fact_sales.OrderDateKey -> dim_date', COUNT(*)
FROM adventureworks.gold.fact_sales f
LEFT ANTI JOIN adventureworks.gold.dim_date d ON f.OrderDateKey = d.DateKey
UNION ALL
SELECT 'fact_returns.ProductKey -> dim_product', COUNT(*)
FROM adventureworks.gold.fact_returns f
LEFT ANTI JOIN adventureworks.gold.dim_product d ON f.ProductKey = d.ProductKey
UNION ALL
SELECT 'fact_returns.TerritoryKey -> dim_territory', COUNT(*)
FROM adventureworks.gold.fact_returns f
LEFT ANTI JOIN adventureworks.gold.dim_territory d ON f.TerritoryKey = d.TerritoryKey
UNION ALL
SELECT 'fact_returns.ReturnDateKey -> dim_date', COUNT(*)
FROM adventureworks.gold.fact_returns f
LEFT ANTI JOIN adventureworks.gold.dim_date d ON f.ReturnDateKey = d.DateKey;

-- 3. Financial Arithmetic Reconciliation on Fact Tables (Expected = 0 invalid rows)
SELECT
    'fact_sales' AS table_name,
    COUNT_IF(
        UnitPrice IS NULL OR UnitCost IS NULL OR OrderQuantity IS NULL OR OrderQuantity <= 0
        OR SalesAmount IS NULL OR TotalCost IS NULL OR GrossProfit IS NULL
        OR SalesAmount <> UnitPrice * OrderQuantity
        OR TotalCost <> UnitCost * OrderQuantity
        OR GrossProfit <> SalesAmount - TotalCost
    ) AS invalid_rows
FROM adventureworks.gold.fact_sales
UNION ALL
SELECT
    'fact_returns' AS table_name,
    COUNT_IF(
        UnitPrice IS NULL OR UnitCost IS NULL OR ReturnQuantity IS NULL OR ReturnQuantity <= 0
        OR EstimatedReturnAmount IS NULL OR EstimatedReturnCost IS NULL OR EstimatedReturnProfit IS NULL
        OR EstimatedReturnAmount <> UnitPrice * ReturnQuantity
        OR EstimatedReturnCost <> UnitCost * ReturnQuantity
        OR EstimatedReturnProfit <> EstimatedReturnAmount - EstimatedReturnCost
    ) AS invalid_rows
FROM adventureworks.gold.fact_returns;
