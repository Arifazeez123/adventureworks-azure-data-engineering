# Databricks Workflow Orchestration

See [`orchestration/README.md`](../orchestration/README.md) and the exported job definitions in [`orchestration/job_config.yaml`](../orchestration/job_config.yaml) and [`orchestration/job_config.json`](../orchestration/job_config.json).

## Refactoring from Development Notebooks to Production Tasks
The four exploratory notebooks in `notebooks/` were modularized into five single-responsibility automation notebooks in `automation/`:

| Exploratory Notebook | Automated Job Task(s) | Key Enhancements Added |
|---|---|---|
| `01_AdventureWorks_Bronze.py` | `01_Bronze_Refresh` | Parameterised `mode`/`run_id`, built-in `windows-1252` mapping for customers, `FAILFAST`, `\ufffd` guard, bidirectional `exceptAll` snapshot comparison, `audit.bronze_refresh_log`. |
| `02_AdventureWorks_Silver.py` | `02_Silver_Refresh` | Consolidated all 8 table transforms into a single `preflight()` + `publish()` workflow with 9 FK checks and `MERGE` audit logging before publishing. |
| `03_AdventureWorks_Gold.py` | `03_Gold_Dimensions`, `04_Gold_Facts`, `05_Gold_Validation` | Separated Dimensions, Facts, and Validation into distinct dependent tasks; upgraded `fact_sales` customer join to an as-of UTC date lookup; expanded Gold checks from 13 to 23. |

## Job Parameters & Rerun Behaviour
- **`mode`** (`preview` | `apply`, default `preview`): Controls whether Delta tables and audit tables are written.
- **`run_id`** (default `{{job.run_id}}`): Passed identically to all five tasks.
- **Rerun Behaviour**:
  - `01_Bronze_Refresh`: Re-compares all 10 CSV snapshots; skips unchanged tables (`UNCHANGED`), overwrites changed snapshots (`REFRESH`), and appends a new row per table to `bronze_refresh_log`.
  - `02_Silver_Refresh`: Runs `preflight()` across all 8 tables, overwrites all 8 Silver tables, and `MERGE`s audit rows on `(validation_run_id, table_name)`.
  - `03_Gold_Dimensions`: Requires a new `run_id` if customer attributes changed; otherwise idempotently overwrites `dim_date`, `dim_territory`, `dim_product` and runs a no-op SCD merge on `dim_customer`.
  - `04_Gold_Facts` & `05_Gold_Validation`: Recomputes facts and runs all 23 checks, upserting results into `gold_validation_log`.

## Recorded Execution Evidence
- **Preview Runs (2)**: Verified pre-write validation across all five tasks (`8m 00s` and `14m 28s`) with `mode=preview` and zero table writes.
- **Apply Run (1)**: Succeeded across all five tasks in `8m 54s` (`mode=apply`), persisting Bronze, Silver, Gold, and Audit tables and passing 23/23 Gold validation checks.
