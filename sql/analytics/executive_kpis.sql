-- ============================================================================
-- AdventureWorks Lakehouse - Executive KPI Verification Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
-- Note: Revenue, cost, and profit use current catalog ProductPrice/ProductCost.
-- ============================================================================

-- 1. Core Sales KPIs (Reconciles with Power BI Executive Overview)
SELECT
    COUNT(*) AS total_order_lines,
    COUNT(DISTINCT OrderNumber) AS total_orders,
    SUM(OrderQuantity) AS total_units,
    ROUND(SUM(SalesAmount), 2) AS total_revenue,
    ROUND(SUM(TotalCost), 2) AS total_cost,
    ROUND(SUM(GrossProfit), 2) AS total_profit,
    ROUND(SUM(GrossProfit) / SUM(SalesAmount) * 100, 2) AS profit_margin_pct
FROM adventureworks.gold.fact_sales;

-- 2. Geographic Sales Breakdown by Continent and Country
SELECT
    t.Continent,
    t.Country,
    SUM(f.OrderQuantity) AS total_units_sold,
    ROUND(SUM(f.SalesAmount), 2) AS total_revenue,
    ROUND(SUM(f.GrossProfit), 2) AS gross_profit
FROM adventureworks.gold.fact_sales f
INNER JOIN adventureworks.gold.dim_territory t
    ON f.TerritoryKey = t.TerritoryKey
GROUP BY t.Continent, t.Country
ORDER BY total_revenue DESC;
