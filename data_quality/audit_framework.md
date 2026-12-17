# Audit Framework (`adventureworks.audit`)

All pipeline observability logs are persisted as Managed Delta Tables inside the `adventureworks.audit` schema in Unity Catalog.

## Audit Tables

### 1. `adventureworks.audit.ingestion_log`
Populated by the initial Bronze ingestion notebook (`notebooks/01_bronze/01_AdventureWorks_Bronze.py`).
- **Columns**: `validation_run_id` (`STRING`), `batch_id` (`STRING`), `source_file` (`STRING`), `target_table` (`STRING`), `source_count` (`BIGINT`), `target_count` (`BIGINT`), `status` (`STRING`), `validation_timestamp` (`TIMESTAMP`).
- **Write Mode**: `append`.
- **Snapshot Rows Recorded**: 10 rows (one per Bronze table).

### 2. `adventureworks.audit.bronze_refresh_log`
Populated by the automated Bronze refresh task (`automation/01_Bronze_Refresh.py` when `mode == "apply"`). Kept separate from `ingestion_log` to preserve the original initial-load audit contract.
- **Columns**: `run_id` (`STRING`), `target_table` (`STRING`), `source_file` (`STRING`), `source_count` (`BIGINT`), `target_count` (`BIGINT`), `operation_name` (`STRING`: `CREATE`, `REFRESH`, or `UNCHANGED`), `status` (`STRING`: `PASS` or `FAIL`), `checked_at` (`TIMESTAMP`).
- **Write Mode**: `append` inside a `try ... finally` block so failures are also logged.
- **Snapshot Rows Recorded**: 10 rows.

### 3. `adventureworks.audit.silver_validation_log`
Populated by both `02_AdventureWorks_Silver.py` and `automation/02_Silver_Refresh.py` (`mode == "apply"`).
- **Columns**: `validation_run_id` (`STRING`), `table_name` (`STRING`), `bronze_count` (`BIGINT`), `silver_count` (`BIGINT`), `difference` (`BIGINT`), `status` (`STRING`: `PASS`, `FAIL`, or `ERROR`), `validation_timestamp` (`TIMESTAMP`).
- **Write Mode**: `MERGE INTO` keyed on `(validation_run_id, table_name)` for idempotent per-run auditing.
- **Snapshot Rows Recorded**: 16 rows (8 from initial notebook run + 8 from automated `apply` run).

### 4. `adventureworks.audit.gold_validation_log`
Populated by `03_AdventureWorks_Gold.py` (original 13 checks: 6 `ROW_COUNT` + 7 `FOREIGN_KEY`) and `automation/05_Gold_Validation.py` (expanded 23 checks across all 6 categories).
- **Columns**: `validation_run_id` (`STRING`), `gold_batch_id` (`STRING`), `check_type` (`STRING`), `table_name` (`STRING`), `check_name` (`STRING`), `expected_value` (`BIGINT`), `actual_value` (`BIGINT`), `status` (`STRING`), `validation_timestamp` (`TIMESTAMP`).
- **Write Mode**: `MERGE INTO` keyed on `(validation_run_id, check_type, table_name, check_name)`. Note: `05_Gold_Validation.py` logs all 23 check rows **before** raising `ValueError` on failures so failed runs remain auditable.
- **Snapshot Rows Recorded**: 36 rows (13 from initial exploratory validation + 23 from the automated `apply` pipeline run).

> **Development Test Artifact Note:** During initial development in `03_AdventureWorks_Gold.py`, a temporary test table `adventureworks.audit.dim_customer_scd_test` was created to verify SCD Type 2 updates and inserts on a 5-customer sample. It is excluded from production pipeline tasks and table exports.
