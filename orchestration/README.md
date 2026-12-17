# Workflow Orchestration (`AdventureWorks_End_To_End_Pipeline`)

The productionized pipeline is orchestrated as a single **Databricks Lakeflow Job** named `AdventureWorks_End_To_End_Pipeline`, executing five sequential notebook tasks on **Serverless Compute** (`environment_version: "6"`).

## Configuration Files

| File | Source / Format | Purpose |
|---|---|---|
| [`job_config.yaml`](job_config.yaml) | Exported Databricks Job YAML (`resources.jobs`) | Exact Lakeflow Job definition with `environment_key: Default`, `queue.enabled: true`, and `performance_target: STANDARD`. |
| [`job_config.json`](job_config.json) | Reconstructed JSON Job Template | Portable Databricks Jobs API-compatible JSON representation with `max_concurrent_runs: 1` and explicit `run_if: ALL_SUCCESS` edges. |

## Task Dependency Graph

```mermaid
flowchart LR
    T1["01_Bronze_Refresh<br/>10 CSVs -> 10 Bronze Delta"] -->|ALL_SUCCESS| T2["02_Silver_Refresh<br/>10 Bronze -> 8 Silver Delta"]
    T2 -->|ALL_SUCCESS| T3["03_Gold_Dimensions<br/>SCD2 Merge + 3 Dim Overwrites"]
    T3 -->|ALL_SUCCESS| T4["04_Gold_Facts<br/>fact_sales + fact_returns"]
    T4 -->|ALL_SUCCESS| T5["05_Gold_Validation<br/>23 Checks -> audit.gold_validation_log"]
```

## Job Parameters

| Parameter | Default | Description |
|---|---|---|
| `mode` | `preview` | `preview` validates inputs and proposed changes without writing tables or audit logs; `apply` commits Delta writes and audit records. |
| `run_id` | `{{job.run_id}}` | Dynamic Databricks job run identifier propagated across all five tasks for end-to-end lineage (`_batch_id`, `_silver_batch_id`, `_gold_batch_id`, and audit logs). |

## Execution Behaviour & Verification

- **Refresh Strategy**: Snapshot-based full refresh with diff detection in Bronze (`exceptAll`), pre-write validation + full overwrite in Silver, SCD Type 2 `MERGE` + 3 dimension overwrites in Gold Dimensions, full overwrite of Gold Facts, and 23 post-write Gold checks.
- **Recorded Runs**: Two `preview` runs (`8m 00s` and `14m 28s`) and one full `apply` run (`8m 54s`) succeeded across all five tasks.
- **Operational Guardrails**: `max_concurrent_runs: 1` prevents concurrent writers on `dim_customer` SCD Type 2 merges; triggers remain unscheduled (manual execution).
