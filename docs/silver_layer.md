# Silver Layer Implementation

Source notebooks:
- Original development: [`notebooks/02_silver/02_AdventureWorks_Silver.py`](../notebooks/02_silver/02_AdventureWorks_Silver.py)
- Automated pipeline task: [`automation/02_Silver_Refresh.py`](../automation/02_Silver_Refresh.py)

## Purpose
The Silver layer transforms the 10 raw Bronze tables into **8 conformed, typed, and referentially validated Delta tables** in `adventureworks.silver`, maintaining exact row reconciliation against Bronze.

## Table Transformations

1. **`sales` (56,046 rows)**:
   - Combines `sales_2015`, `sales_2016`, and `sales_2017` using `unionByName`.
   - Parses `OrderDate` and `StockDate` (`M/d/yyyy` -> `DATE`), casts `ProductKey`, `CustomerKey`, `TerritoryKey`, `OrderLineItem`, `OrderQuantity` to `INT`, trims `OrderNumber`, and constructs composite key `SalesOrderLineKey = concat_ws("-", OrderNumber, OrderLineItem)`.
2. **`customers` (18,148 rows)**:
   - Repairs the 90 Windows-1252 encoding rows (in original notebook via Delta `MERGE` to Bronze; prevented upstream in automation).
   - Fills null `Prefix` with `"Unknown"` and normalizes via `initcap(trim(...))`.
   - Standardizes `Gender` (`M`->`Male`, `F`->`Female`, `NA`->`Unknown`; retains 130 `"Unknown"` rows), `MaritalStatus` (`M`->`Married`, `S`->`Single`), and `HomeOwner` (`Y`->`True`, `N`->`False`).
   - Strips `[$,]` from `AnnualIncome` and casts to `DECIMAL(12,2)`; parses `BirthDate` to `DATE`; casts `TotalChildren` to `INT`; lowercases/trims `EmailAddress`; derives `FullName`.
   - Adds row-level quality flags: `IsValidEmail` (Unicode regex `^[\p{L}\p{N}._%+-]+@[\p{L}\p{N}.-]+\.[\p{L}]{2,}$`), `IsValidIncome`, `IsValidBirthDate`, `IsValidChildrenCount`, and `DataQualityStatus` (`PASS`/`REVIEW`).
3. **`products` (293 rows), `product_categories` (4 rows), `product_subcategories` (37 rows)**:
   - Normalizes `ProductColor` (`NA`->`Unspecified`), `ProductSize` (`0`->`Unspecified`), `ProductStyle` (`U`->`Unisex`, `M`->`Men`, `W`->`Women`, `0`->`Unspecified`).
   - Trims text fields and casts `ProductCost`/`ProductPrice` to `DECIMAL(18,4)`.
4. **`returns` (1,809 rows)**:
   - Parses `ReturnDate` to `DATE` and casts `TerritoryKey`, `ProductKey`, `ReturnQuantity` to `INT`.
   - **Duplicate Preservation**: Source returns lack an order ID or return line key, and identical `(ReturnDate, ProductKey, TerritoryKey, ReturnQuantity)` combinations occur legitimately in source. All 1,809 rows are intentionally preserved without deduplication.
5. **`territories` (10 rows)**:
   - Renames `SalesTerritoryKey` -> `TerritoryKey`, casts to `INT`, and trims `Region`, `Country`, `Continent`.
6. **`calendar` (912 rows)**:
   - Parses `Date` and generates 21 calendar attributes (`DateKey`, `Year`, `Quarter`, `QuarterName`, `YearQuarter`, `MonthNumber`, `MonthName`, `MonthShort`, `MonthYear`, `YearMonth`, `YearMonthKey`, `DayOfMonth`, `DayOfWeek`, `DayName`, `WeekOfYear`, `DayOfYear`, `IsWeekend`, `IsWeekday`, `MonthStartDate`, `MonthEndDate`, `IsMonthEnd`).

## Pre-Write Validation & Reconciliation
In `02_Silver_Refresh.py`, `preflight()` validates all 8 tables (row counts, key uniqueness, business rules, `\ufffd` absence, continuous 912-day calendar span) and all **9 referential integrity links** before writing any Silver table. In `apply` mode, all 8 tables are overwritten with `_silver_processed_at` and `_silver_batch_id`, and counts are merged into `adventureworks.audit.silver_validation_log`.
