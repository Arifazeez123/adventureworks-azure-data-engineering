# Bronze Layer Implementation

Source notebooks:
- Original development: [`notebooks/01_bronze/01_AdventureWorks_Bronze.py`](../notebooks/01_bronze/01_AdventureWorks_Bronze.py)
- Automated pipeline task: [`automation/01_Bronze_Refresh.py`](../automation/01_Bronze_Refresh.py)

## Purpose
The Bronze layer preserves the 10 raw AdventureWorks CSV snapshots as **Managed Delta Tables** in `adventureworks.bronze` with zero business transformations and all source columns stored as `STRING` (`inferSchema=False`).

## Metadata-Driven Ingestion Design
A `file_mapping` dictionary maps each source CSV in ADLS Gen2 (`abfss://transform@<your-storage-account>.dfs.core.windows.net/`) to its target Bronze table:

| Source File | Target Table | Rows |
|---|---|---:|
| `AdventureWorks_Calendar.csv` | `adventureworks.bronze.calendar` | 912 |
| `AdventureWorks_Customers.csv` | `adventureworks.bronze.customers` | 18,148 |
| `AdventureWorks_Product_Categories.csv` | `adventureworks.bronze.product_categories` | 4 |
| `AdventureWorks_Product_Subcategories.csv` | `adventureworks.bronze.product_subcategories` | 37 |
| `AdventureWorks_Products.csv` | `adventureworks.bronze.products` | 293 |
| `AdventureWorks_Returns.csv` | `adventureworks.bronze.returns` | 1,809 |
| `AdventureWorks_Sales_2015.csv` | `adventureworks.bronze.sales_2015` | 2,630 |
| `AdventureWorks_Sales_2016.csv` | `adventureworks.bronze.sales_2016` | 23,935 |
| `AdventureWorks_Sales_2017.csv` | `adventureworks.bronze.sales_2017` | 29,481 |
| `AdventureWorks_Territories.csv` | `adventureworks.bronze.territories` | 10 |

## Metadata Columns Added
Every Bronze record carries three lineage columns:
- `_ingestion_date` (`TIMESTAMP`): UTC ingestion timestamp (`current_timestamp()`).
- `_source_file` (`STRING`): Originating CSV filename.
- `_batch_id` (`STRING`): UUID (original) or job `run_id` (automation).

## Character Encoding Fix & Snapshot Refresh Strategy
1. **Windows-1252 Encoding Fix**: Initial UTF-8 ingestion damaged extended Latin characters in **90 rows** of `AdventureWorks_Customers.csv` (inserting `\ufffd`). This was resolved in Silver via Windows-1252 re-read + `MERGE INTO adventureworks.bronze.customers`, and codified directly in `01_Bronze_Refresh.py` via `encodings = {"AdventureWorks_Customers.csv": "windows-1252"}` plus a pre-write `\ufffd` scan.
2. **Snapshot Comparison Refresh (Not Incremental CDC)**: `01_Bronze_Refresh.py` reads the full CSV snapshot with `mode = FAILFAST`, checks column-set equality, and computes bidirectional `exceptAll` diffs (`source.exceptAll(previous)` and `previous.exceptAll(source)`) to preserve duplicate-row sensitivity. Tables with zero diffs are marked `UNCHANGED` (write skipped); changed tables are replaced via Delta `overwrite` (`REFRESH`); new tables use `CREATE`. Every table check/write is audited in `adventureworks.audit.bronze_refresh_log`.
