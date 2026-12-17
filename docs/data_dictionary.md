# Data Dictionary

All column names and data types below are verified directly from the exported Parquet schema `manifest.json` and the Silver/Gold PySpark definitions.

## 1. Gold Dimensions

### `adventureworks.gold.dim_customer` (18,148 active rows; SCD Type 2)
| Column | Type | Description |
|---|---|---|
| `CustomerSK` | `STRING` (PK) | Surrogate key: `SHA-256(CustomerKey \| batch_id)` |
| `CustomerKey` | `INT` | Natural business key from source |
| `Prefix` | `STRING` | Standardized title (`Mr.`, `Mrs.`, `Ms.`, `Unknown`) |
| `FirstName` | `STRING` | Trimmed first name (Windows-1252 repaired) |
| `LastName` | `STRING` | Trimmed last name (Windows-1252 repaired) |
| `FullName` | `STRING` | `concat_ws(" ", FirstName, LastName)` |
| `BirthDate` | `DATE` | Parsed from `M/d/yyyy` |
| `MaritalStatus` | `STRING` | Standardized (`Married`, `Single`) |
| `Gender` | `STRING` | Standardized (`Male`, `Female`, `Unknown`) |
| `EmailAddress` | `STRING` | Lowercased, trimmed, Unicode-regex validated |
| `AnnualIncome` | `DECIMAL(12,2)` | Currency symbols (`$`, `,`) stripped and cast |
| `IncomeGroup` | `STRING` | Derived tier (`Low Income` <40k, `Middle Income` <80k, `High Income` <120k, `Premium Income` >=120k, `Unknown`) |
| `TotalChildren` | `INT` | Number of children (`>= 0`) |
| `HasChildren` | `BOOLEAN` | `TotalChildren > 0` |
| `EducationLevel` | `STRING` | Trimmed education tier |
| `Occupation` | `STRING` | Trimmed occupation category |
| `HomeOwner` | `BOOLEAN` | Converted from `Y`/`N` |
| `DataQualityStatus` | `STRING` | `PASS` or `REVIEW` based on Silver rules |
| `RowHash` | `STRING` | SHA-256 hash over 12 tracked SCD attributes |
| `EffectiveFrom` | `TIMESTAMP` | UTC timestamp when version became active |
| `EffectiveTo` | `TIMESTAMP` | Exclusive UTC end timestamp (`NULL` if active) |
| `IsCurrent` | `BOOLEAN` | `true` for active version, `false` for expired versions |
| `_gold_processed_at` | `TIMESTAMP` | Gold batch processing UTC timestamp |
| `_gold_batch_id` | `STRING` | Pipeline `run_id` / batch UUID |

### `adventureworks.gold.dim_product` (293 rows)
| Column | Type | Description |
|---|---|---|
| `ProductKey` | `INT` (PK) | Natural product key |
| `ProductSKU` | `STRING` | Unique Stock Keeping Unit |
| `ProductCategoryKey` | `INT` | Flattened category key |
| `CategoryName` | `STRING` | `Bikes`, `Components`, `Clothing`, `Accessories` |
| `ProductSubcategoryKey` | `INT` | Subcategory key |
| `SubcategoryName` | `STRING` | Trimmed subcategory name |
| `ProductName` | `STRING` | Trimmed product name |
| `ModelName` | `STRING` | Trimmed model name |
| `ProductDescription` | `STRING` | Trimmed description |
| `ProductColor` | `STRING` | `NA` normalized to `Unspecified` |
| `ProductSize` | `STRING` | `0` normalized to `Unspecified` |
| `ProductStyle` | `STRING` | `U`->`Unisex`, `M`->`Men`, `W`->`Women`, `0`->`Unspecified` |
| `ProductCost` | `DECIMAL(18,4)` | Catalog unit cost |
| `ProductPrice` | `DECIMAL(18,4)` | Catalog unit price |
| `UnitProfit` | `DECIMAL(19,4)` | `ProductPrice - ProductCost` |
| `ProfitMarginPct` | `DECIMAL(26,2)` | `round((UnitProfit / ProductPrice) * 100, 2)` |
| `MarkupPct` | `DECIMAL(26,2)` | `round((UnitProfit / ProductCost) * 100, 2)` |
| `_gold_processed_at` | `TIMESTAMP` | Gold batch processing UTC timestamp |
| `_gold_batch_id` | `STRING` | Pipeline `run_id` / batch UUID |

### `adventureworks.gold.dim_territory` (10 rows)
| Column | Type | Description |
|---|---|---|
| `TerritoryKey` | `INT` (PK) | Renamed from `SalesTerritoryKey` |
| `Region` | `STRING` | Sales region |
| `Country` | `STRING` | Country |
| `Continent` | `STRING` | Continent (`North America`, `Europe`, `Pacific`) |
| `TerritoryLabel` | `STRING` | `concat_ws(" - ", Country, Region)` |
| `_gold_processed_at` | `TIMESTAMP` | Gold batch processing UTC timestamp |
| `_gold_batch_id` | `STRING` | Pipeline `run_id` / batch UUID |

### `adventureworks.gold.dim_date` (912 rows; `2015-01-01` to `2017-06-30`)
| Column | Type | Description |
|---|---|---|
| `DateKey` | `INT` (PK) | Integer key in `yyyyMMdd` format |
| `Date` | `DATE` | Calendar date |
| `Year`, `Quarter`, `MonthNumber` | `INT` | Numeric calendar parts |
| `QuarterName`, `YearQuarter` | `STRING` | `Q1`..`Q4` and `YYYY-Q#` |
| `MonthName`, `MonthShort`, `MonthYear`, `YearMonth`, `YearMonthKey` | `STRING` / `INT` | Month display and sort keys |
| `DayOfMonth`, `DayOfWeek`, `DayName`, `DayOfYear`, `WeekOfYear` | `INT` / `STRING` | Day and week attributes |
| `IsWeekend`, `IsWeekday`, `IsMonthEnd` | `BOOLEAN` | Calendar flags |
| `MonthStartDate`, `MonthEndDate` | `DATE` | Month boundary dates |
| `_gold_processed_at`, `_gold_batch_id` | `TIMESTAMP` / `STRING` | Gold audit metadata |

## 2. Gold Facts

### `adventureworks.gold.fact_sales` (56,046 rows)
| Column | Type | Description |
|---|---|---|
| `SalesOrderLineKey` | `STRING` (PK) | Composite key `OrderNumber-OrderLineItem` |
| `OrderNumber` | `STRING` | Trimmed order identifier |
| `OrderLineItem` | `INT` | Line sequence number within order |
| `OrderDateKey` | `INT` (FK) | Links to `dim_date.DateKey` |
| `CustomerSK` | `STRING` (FK) | Links to `dim_customer.CustomerSK` via as-of UTC lookup |
| `ProductKey` | `INT` (FK) | Links to `dim_product.ProductKey` |
| `TerritoryKey` | `INT` (FK) | Links to `dim_territory.TerritoryKey` |
| `StockDate` | `DATE` | Source stock date (`2001–2004`; kept unlinked from `dim_date`) |
| `OrderQuantity` | `INT` | Units ordered (`> 0`) |
| `UnitPrice` | `DECIMAL(18,4)` | Catalog `ProductPrice` from `dim_product` |
| `UnitCost` | `DECIMAL(18,4)` | Catalog `ProductCost` from `dim_product` |
| `SalesAmount` | `DECIMAL(24,4)` | `OrderQuantity * UnitPrice` |
| `TotalCost` | `DECIMAL(24,4)` | `OrderQuantity * UnitCost` |
| `GrossProfit` | `DECIMAL(25,4)` | `SalesAmount - TotalCost` |
| `_gold_processed_at`, `_gold_batch_id` | `TIMESTAMP` / `STRING` | Gold audit metadata |

### `adventureworks.gold.fact_returns` (1,809 rows)
| Column | Type | Description |
|---|---|---|
| `ReturnDateKey` | `INT` (FK) | Links to `dim_date.DateKey` |
| `ProductKey` | `INT` (FK) | Links to `dim_product.ProductKey` |
| `TerritoryKey` | `INT` (FK) | Links to `dim_territory.TerritoryKey` |
| `ReturnQuantity` | `INT` | Units returned (`> 0`) |
| `UnitPrice` | `DECIMAL(18,4)` | Catalog `ProductPrice` from `dim_product` |
| `UnitCost` | `DECIMAL(18,4)` | Catalog `ProductCost` from `dim_product` |
| `EstimatedReturnAmount` | `DECIMAL(24,4)` | `ReturnQuantity * UnitPrice` (estimated catalog value) |
| `EstimatedReturnCost` | `DECIMAL(24,4)` | `ReturnQuantity * UnitCost` (estimated catalog cost) |
| `EstimatedReturnProfit` | `DECIMAL(25,4)` | `EstimatedReturnAmount - EstimatedReturnCost` |
| `_gold_processed_at`, `_gold_batch_id` | `TIMESTAMP` / `STRING` | Gold audit metadata |
