# Limitations & Future Improvements

## Current Limitations (Verified from Source Code)
1. **Snapshot Refresh Instead of Incremental CDC**: `01_Bronze_Refresh.py` reads full CSV snapshots and compares them with `exceptAll`, overwriting changed Bronze tables; `02_Silver_Refresh.py`, `03_Gold_Dimensions.py` (except `dim_customer`), and `04_Gold_Facts.py` perform full snapshot overwrites.
2. **Catalog-Price Financial Valuation**: Source `sales` and `returns` CSVs lack unit price, unit cost, and refund columns. All Gold amounts reflect current catalog `ProductPrice` and `ProductCost` from `dim_product`; a product price change would revalue historical orders on a full fact overwrite.
3. **No Customer-to-Return Linkage**: Source `AdventureWorks_Returns.csv` lacks `CustomerKey` and `OrderNumber`, preventing customer-level return rates or order-level net revenue reconciliation.
4. **Post-Hoc Customer SCD Tracking**: `dim_customer` SCD Type 2 began tracking changes at the initial Gold dimension load timestamp; historical customer attributes during **January 2015 to June 2017** are unknown, so orders in that period map to the earliest observed customer snapshot (`_version == 1`).
5. **Deletion Blocking on Customer Dimension**: `03_Gold_Dimensions.py` intentionally raises an error if an active customer disappears from an incoming snapshot rather than inferring soft deletes.
6. **Manual Job Trigger**: `AdventureWorks_End_To_End_Pipeline` runs on manual trigger (`preview` and `apply`) rather than a recurring production schedule.

## Proposed Future Enhancements
*(The capabilities below are **not** part of the current implementation and represent recommended next steps for production scale.)*

1. **Incremental Ingestion with Auto Loader (`cloudFiles`)**: Replace full-file `exceptAll` snapshot diffs with Databricks Auto Loader and checkpointing for high-volume incremental file arrival.
2. **Change Data Capture (CDC) & Watermark Loading**: Introduce watermark/CDC feeds (e.g., `APPLY CHANGES INTO` or Delta Change Data Feed) to avoid full Silver/Fact table overwrites.
3. **Slowly Changing Price History (SCD Type 2 on `dim_product`)**: Track historical `ProductPrice` and `ProductCost` changes so historical sales remain immutable when catalog prices change.
4. **Delta Live Tables (DLT) / Lakeflow Declarative Pipelines**: Migrate `preflight()` and `05_Gold_Validation.py` assertions into declarative DLT expectations with quarantine tables.
5. **Infrastructure as Code (Terraform) & CI/CD**: Manage the Resource Group, ADLS Gen2, Access Connector, Unity Catalog objects, and Databricks Asset Bundles (`job_config.yaml`) through Terraform and GitHub Actions.
6. **Automated Test Suite with Spark (`pytest` + `chispa`)**: Add local PySpark unit tests for transformation logic, `RowHash` stability, and SCD Type 2 merge edge cases in CI.
7. **Unity Catalog Metric Views & Row-Level Security**: Centralize KPI definitions in Unity Catalog Metric Views and add territory-based row-level security for regional BI consumers.
