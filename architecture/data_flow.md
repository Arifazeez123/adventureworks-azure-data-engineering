# End-to-End Data Flow

This document traces how data moves from raw CSV snapshots in ADLS Gen2 through Bronze, Silver, Gold, Audit, and Power BI, including parameter propagation and failure boundaries.

## Pipeline Execution & Control Flow

```mermaid
sequenceDiagram
    participant Job as Lakeflow Job (mode, run_id)
    participant ADLS as ADLS Gen2 (10 CSVs)
    participant B as 01_Bronze_Refresh
    participant S as 02_Silver_Refresh
    participant GD as 03_Gold_Dimensions
    participant GF as 04_Gold_Facts
    participant GV as 05_Gold_Validation
    participant Aud as audit.* Delta Logs
    participant BI as SQL Warehouse + Power BI

    Job->>B: Start (mode, run_id)
    B->>ADLS: Read 10 CSVs (FAILFAST, Windows-1252 for Customers)
    B->>B: Compare snapshots via EXCEPT ALL
    alt mode == apply and table changed
        B->>B: Overwrite/Create bronze.* Delta
    end
    B->>Aud: Append bronze_refresh_log (apply)

    Job->>S: Trigger on ALL_SUCCESS
    S->>S: Union sales_2015/16/17 + Clean & Cast
    S->>S: preflight(): check 8 tables + 9 FK links
    alt mode == apply
        S->>S: Overwrite 8 silver.* Delta tables
        S->>Aud: MERGE silver_validation_log
    end

    Job->>GD: Trigger on ALL_SUCCESS
    GD->>GD: validate_inputs() + RowHash + invalid_history()
    alt mode == apply
        GD->>GD: Atomic SCD2 MERGE on dim_customer
        GD->>GD: Overwrite dim_date, dim_territory, dim_product
    end

    Job->>GF: Trigger on ALL_SUCCESS
    GF->>GF: As-of CustomerSK lookup + catalog pricing math
    GF->>GF: validate_fact() on sales & returns
    alt mode == apply
        GF->>GF: Overwrite fact_sales & fact_returns
    end

    Job->>GV: Trigger on ALL_SUCCESS
    GV->>GV: Execute 23 checks across 6 categories
    alt mode == apply
        GV->>Aud: MERGE gold_validation_log
    end
    GV-->>Job: Raise error if any check == FAIL
    GF-->>BI: Import refresh via SQL Warehouse
```

## Preview vs. Apply Execution Modes

- **`preview` (Default)**:
  - Reads existing persisted upstream Delta tables (`bronze.*` for task 02, `silver.*` for task 03/04, `gold.*` for task 05).
  - Runs all schema comparisons, data quality assertions, SCD history checks, fact validations, and the 23 Gold checks in memory.
  - Writes **zero** data tables and **zero** audit log records.
  - Note: Because each task reads persisted upstream tables, `preview` validates against current persisted tables rather than simulating an end-to-end empty-catalog rebuild.
- **`apply`**:
  - Commits Delta table writes and audit log updates sequentially across tasks `01` through `05`.
  - Uses `run_id = {{job.run_id}}` so `_batch_id`, `_silver_batch_id`, `_gold_batch_id`, and all audit log entries correlate back to a single Databricks job run.
