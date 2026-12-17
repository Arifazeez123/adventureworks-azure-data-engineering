# Gold Layer Implementation

Source notebooks:
- Original development: [`notebooks/03_gold/03_AdventureWorks_Gold.py`](../notebooks/03_gold/03_AdventureWorks_Gold.py)
- Automated pipeline tasks:
  - [`automation/03_Gold_Dimensions.py`](../automation/03_Gold_Dimensions.py)
  - [`automation/04_Gold_Facts.py`](../automation/04_Gold_Facts.py)
  - [`automation/05_Gold_Validation.py`](../automation/05_Gold_Validation.py)

## Purpose
The Gold layer delivers an analytics-ready **star schema** in `adventureworks.gold` consisting of **4 conformed dimensions** and **2 fact tables**, linked by **7 active relationships**.

## Dimensions (`03_Gold_Dimensions.py`)
1. **`dim_date` (912 rows)**: Projects the 22 calendar attributes from `silver.calendar` and writes via validated `overwrite`.
2. **`dim_territory` (10 rows)**: Projects territory hierarchy and derives `TerritoryLabel = Country - Region`; writes via validated `overwrite`.
3. **`dim_product` (293 rows)**: Flattens `silver.products` -> `silver.product_subcategories` -> `silver.product_categories` via `LEFT JOIN` and computes `UnitProfit` (`ProductPrice - ProductCost`), `ProfitMarginPct`, and `MarkupPct`; writes via validated `overwrite`.
4. **`dim_customer` (18,148 active rows)**: Derives `IncomeGroup` and `HasChildren`, computes SHA-256 `RowHash` across 12 SCD attributes, and maintains version history via atomic **SCD Type 2 `MERGE INTO`** (see [`scd_type_2.md`](scd_type_2.md)).

## Fact Tables (`04_Gold_Facts.py`)
1. **`fact_sales` (56,046 rows)**:
   - Resolves `CustomerSK` using an **as-of UTC date join** against `dim_customer` (`_version == 1` or `to_date(EffectiveFrom) <= OrderDate`, and `EffectiveTo IS NULL` or `to_date(EffectiveTo) > OrderDate`) so pre-tracking 2015–2017 orders map cleanly to the earliest known snapshot while future versions remain temporally accurate. *(Note: the original notebook used earliest version `RowNumber == 1`; the automation notebook upgraded this to the as-of UTC date lookup.)*
   - Joins `dim_product` (`UnitPrice`, `UnitCost`), `dim_date` (`OrderDateKey`), and validates `TerritoryKey`.
   - Calculates `SalesAmount = OrderQuantity * UnitPrice`, `TotalCost = OrderQuantity * UnitCost`, and `GrossProfit = SalesAmount - TotalCost` using catalog product prices and costs.
2. **`fact_returns` (1,809 rows)**:
   - Joins `dim_product`, `dim_date` (`ReturnDateKey`), and validates `TerritoryKey`.
   - Calculates `EstimatedReturnAmount`, `EstimatedReturnCost`, and `EstimatedReturnProfit` from catalog product prices and costs, preserving all 1,809 return occurrences.

## Automated Validation (`05_Gold_Validation.py`)
Runs 23 checks (`6 ROW_COUNT`, `7 FOREIGN_KEY`, `5 KEY`, `1 HISTORY`, `2 QUANTITY`, `2 FINANCIAL`), merges all results into `adventureworks.audit.gold_validation_log`, and fails the job if any check reports `FAIL`.
