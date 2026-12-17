# Power BI Semantic Model & Reporting Layer

Power BI Desktop connects to the **Azure Databricks SQL Warehouse** (`adventureworks.gold`) using **Import mode** across the six Gold star schema tables.

## Semantic Model & Relationships

![AdventureWorks Power BI Semantic Model](screenshots/powerbi_model.webp)

> **Model Screenshot Note:** `powerbi_model.webp` captures an intermediate checkpoint of the Model view where `dim_date` had not yet been linked. In the completed semantic model supporting the 5-page report, all **seven active, single-direction, one-to-many (`1:*`) relationships** are configured as listed below. The two fact tables are never joined directly.

| One Side (`1`) | Many Side (`*`) | Join Key | Cross-Filter Direction |
|---|---|---|---|
| `dim_customer[CustomerSK]` | `fact_sales[CustomerSK]` | `CustomerSK` | Single (`dim_customer` -> `fact_sales`) |
| `dim_date[DateKey]` | `fact_sales[OrderDateKey]` | `DateKey` -> `OrderDateKey` | Single (`dim_date` -> `fact_sales`) |
| `dim_date[DateKey]` | `fact_returns[ReturnDateKey]` | `DateKey` -> `ReturnDateKey` | Single (`dim_date` -> `fact_returns`) |
| `dim_product[ProductKey]` | `fact_sales[ProductKey]` | `ProductKey` | Single (`dim_product` -> `fact_sales`) |
| `dim_product[ProductKey]` | `fact_returns[ProductKey]` | `ProductKey` | Single (`dim_product` -> `fact_returns`) |
| `dim_territory[TerritoryKey]` | `fact_sales[TerritoryKey]` | `TerritoryKey` | Single (`dim_territory` -> `fact_sales`) |
| `dim_territory[TerritoryKey]` | `fact_returns[TerritoryKey]` | `TerritoryKey` | Single (`dim_territory` -> `fact_returns`) |

### Model Configuration Rules
- `dim_date[Date]` is marked as the official Date table for DAX time intelligence (`SAMEPERIODLASTYEAR`).
- `dim_date[MonthName]` is sorted by `dim_date[MonthNumber]`.
- `fact_sales[StockDate]` spans 2001–2004 (outside the January 2015 to June 2017 `dim_date` calendar) and is kept unlinked from `dim_date`.
- The reporting period spans **January 2015 to June 2017** (with 2017 ending on June 30, 2017), so YoY comparisons must use equivalent periods.

## Dashboard Pages (5-Page Report)

### 1. Executive Overview
KPI cards (`Total Revenue`, `Profit Margin`, `Gross Profit`, `Total Orders`, `Return Rate`), `Monthly Revenue Trend` vs `Revenue Previous Year`, `Top 10 Products by Revenue`, and `Total Revenue by Country`.

![Executive Overview](screenshots/01_executive_overview.png)

### 2. Product Analysis
Catalog & sales KPIs (`Total Products`, `Products Sold`, `Total Units Sold`, `Average Selling Price`, `Profit Per Unit`), `Total Revenue and Gross Profit by SubcategoryName`, `Product Performance` matrix (Category -> Subcategory drill-down), and `Top 10 Products by Revenue`.

![Product Analysis](screenshots/02_product_analysis.jpg)

### 3. Customer Analysis
Behavioural KPIs (`Active Customers`, `Repeat Customers`, `Repeat Customer Rate`, `Revenue per Customer`, `Orders per Customer`), `Total Revenue by IncomeGroup`, `Customer Distribution by Gender`, `Customer Behaviour Matrix` by `Occupation`, and `Active Customers by Education Level` with Year, Country, Gender, and IncomeGroup slicers.

![Customer Analysis](screenshots/03_customer_analysis.jpg)

### 4. Geographic Analysis
Customer KPIs, Bing Map (`Country` by `CategoryName`), `Revenue by Continent` donut chart, `Regional Performance Matrix`, and `Monthly Revenue by Continent` trend line.

![Geographic Analysis](screenshots/04_geographic_analysis.jpg)

### 5. Returns Analysis
Return KPIs (`Total Units Sold`, `Total Units Returned`, `Return Rate`, `Products Returned`, `Estimated Return Value`), `Most Returned Products`, Category Return Rate breakdown, `Category Performance Matrix` (with `Net Units`), and Monthly `Return Rate` vs `Return Rate PY` trend.

![Returns Analysis](screenshots/05_returns_analysis.jpg)

## Validated Business Metrics

| Metric | Validated Value | Calculation Basis |
|---|---|---|
| **Total Revenue** | `$24,914,586.82` | `SUM(fact_sales[SalesAmount])` using catalog `ProductPrice` |
| **Total Cost** | `$14,456,871.39` | `SUM(fact_sales[TotalCost])` using catalog `ProductCost` |
| **Gross Profit** | `$10,457,715.43` | `SUM(fact_sales[GrossProfit])` |
| **Profit Margin** | `41.97%` | `Gross Profit / Total Revenue` |
| **Total Orders** | `25,164` | `DISTINCTCOUNT(fact_sales[OrderNumber])` |
| **Total Order Lines** | `56,046` | `COUNTROWS(fact_sales)` |
| **Total Units Sold** | `84,174` | `SUM(fact_sales[OrderQuantity])` |
| **Total Units Returned** | `1,828` | `SUM(fact_returns[ReturnQuantity])` |
| **Return Rate** | `2.17%` | `Total Units Returned / Total Units Sold` |
| **Estimated Return Value** | `$765,277.84` | `SUM(fact_returns[EstimatedReturnAmount])` using catalog `ProductPrice` |
| **Active Customers** | `17,416` | Distinct purchasing customers (`CustomerKey`) |
| **Repeat Customer Rate** | `33.63%` | Customers with `Total Orders > 1` / `Active Customers` |
| **Total Products / Sold** | `293 / 130` | Catalog products vs distinct sold `ProductKey`s |

> **Important Analytical Caveat:** Returns records do not contain `CustomerKey`, `OrderNumber`, or actual refund amounts. Therefore, `fact_returns` measures are **estimated** from current catalog prices/costs, and customer-level return rates are intentionally omitted.

## Files in This Folder

- [`dax/measures.dax`](dax/measures.dax): Newly documented reference DAX measure definitions aligned with the validated Gold metrics and Power BI report outputs.
- [`screenshots/01_executive_overview.png`](screenshots/01_executive_overview.png) – [`05_returns_analysis.jpg`](screenshots/05_returns_analysis.jpg): Sanitized screenshots of all 5 Power BI report pages.
- [`screenshots/powerbi_model.webp`](screenshots/powerbi_model.webp): Sanitized Power BI Desktop Model view screenshot.
- **Excluded Binary**: `AdventureWorks_Analytics.pbix` is excluded via `.gitignore` because it embeds imported customer records and reflects an earlier checkpoint prior to saving all five visual report pages.
