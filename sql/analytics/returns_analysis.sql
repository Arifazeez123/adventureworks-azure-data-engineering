-- ============================================================================
-- AdventureWorks Lakehouse - Returns Analysis Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
-- Note: Returns have no customer key or original order reference. Financial
--       values are estimated using catalog product prices and costs.
-- ============================================================================

-- 1. Overall Estimated Return Summary
SELECT
    COUNT(*) AS total_return_records,
    SUM(ReturnQuantity) AS total_units_returned,
    COUNT(DISTINCT ProductKey) AS products_returned,
    ROUND(SUM(EstimatedReturnAmount), 2) AS estimated_return_amount,
    ROUND(SUM(EstimatedReturnCost), 2) AS estimated_return_cost,
    ROUND(SUM(EstimatedReturnProfit), 2) AS estimated_return_profit
FROM adventureworks.gold.fact_returns;

-- 2. Overall Sales vs Returns Comparison (Never join facts directly)
WITH sales_summary AS (
    SELECT
        SUM(OrderQuantity) AS units_sold,
        SUM(SalesAmount) AS revenue,
        SUM(GrossProfit) AS gross_profit
    FROM adventureworks.gold.fact_sales
),
returns_summary AS (
    SELECT
        SUM(ReturnQuantity) AS units_returned,
        SUM(EstimatedReturnAmount) AS return_amount
    FROM adventureworks.gold.fact_returns
)
SELECT
    s.units_sold,
    r.units_returned,
    ROUND(r.units_returned * 100.0 / s.units_sold, 2) AS return_rate_pct,
    ROUND(s.revenue, 2) AS estimated_revenue,
    ROUND(r.return_amount, 2) AS estimated_return_value,
    ROUND(s.revenue - r.return_amount, 2) AS estimated_net_revenue
FROM sales_summary s
CROSS JOIN returns_summary r;

-- 3. Return Rate by Product Category
WITH sales AS (
    SELECT
        p.CategoryName,
        SUM(f.OrderQuantity) AS units_sold
    FROM adventureworks.gold.fact_sales f
    JOIN adventureworks.gold.dim_product p
        ON f.ProductKey = p.ProductKey
    GROUP BY p.CategoryName
),
returns AS (
    SELECT
        p.CategoryName,
        SUM(r.ReturnQuantity) AS units_returned
    FROM adventureworks.gold.fact_returns r
    JOIN adventureworks.gold.dim_product p
        ON r.ProductKey = p.ProductKey
    GROUP BY p.CategoryName
)
SELECT
    COALESCE(s.CategoryName, r.CategoryName) AS CategoryName,
    COALESCE(s.units_sold, 0) AS units_sold,
    COALESCE(r.units_returned, 0) AS units_returned,
    ROUND(
        TRY_DIVIDE(
            COALESCE(r.units_returned, 0) * 100.0,
            s.units_sold
        ),
        2
    ) AS return_rate_pct
FROM sales s
FULL OUTER JOIN returns r
    ON s.CategoryName = r.CategoryName
ORDER BY return_rate_pct DESC;
