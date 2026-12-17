-- ============================================================================
-- AdventureWorks Lakehouse - Product & Category Performance Queries
-- Extracted from: notebooks/03_gold/03_AdventureWorks_Gold.py
-- ============================================================================

-- 1. Product Catalog Overview by Category
SELECT
    CategoryName,
    COUNT(*) AS total_products,
    COUNT(DISTINCT SubcategoryName) AS total_subcategories,
    MIN(ProductPrice) AS min_price,
    MAX(ProductPrice) AS max_price,
    ROUND(AVG(UnitProfit), 2) AS avg_unit_profit
FROM adventureworks.gold.dim_product
GROUP BY CategoryName
ORDER BY total_products DESC;

-- 2. Sales Performance by Category
SELECT
    p.CategoryName,
    SUM(f.OrderQuantity) AS units_sold,
    ROUND(SUM(f.SalesAmount), 2) AS revenue,
    ROUND(SUM(f.TotalCost), 2) AS total_cost,
    ROUND(SUM(f.GrossProfit), 2) AS gross_profit,
    ROUND(SUM(f.GrossProfit) / SUM(f.SalesAmount) * 100, 2) AS profit_margin_pct
FROM adventureworks.gold.fact_sales f
INNER JOIN adventureworks.gold.dim_product p
    ON f.ProductKey = p.ProductKey
GROUP BY p.CategoryName
ORDER BY revenue DESC;

-- 3. Catalog Coverage: Sold vs Unsold Products by Category
SELECT
    p.CategoryName,
    COUNT(DISTINCT p.ProductKey) AS total_products,
    COUNT(DISTINCT f.ProductKey) AS products_sold,
    COUNT(DISTINCT p.ProductKey) - COUNT(DISTINCT f.ProductKey) AS unsold_products,
    COALESCE(SUM(f.OrderQuantity), 0) AS units_sold
FROM adventureworks.gold.dim_product p
LEFT JOIN adventureworks.gold.fact_sales f
    ON p.ProductKey = f.ProductKey
GROUP BY p.CategoryName
ORDER BY total_products DESC;
