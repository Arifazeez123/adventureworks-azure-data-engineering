# Medallion Architecture

The lakehouse separates data refinement into three progressive layers—**Bronze**, **Silver**, and **Gold**—backed by an **Audit** schema for observability and reconciliation.

## Layer Progression Diagram

```mermaid
flowchart TB
    subgraph BRONZE["Bronze Layer (Raw Delta Snapshots)"]
        B1["sales_2015 (2,630)"]
        B2["sales_2016 (23,935)"]
        B3["sales_2017 (29,481)"]
        B4["customers (18,148)"]
        B5["products (293)"]
        B6["product_categories (4)"]
        B7["product_subcategories (37)"]
        B8["returns (1,809)"]
        B9["territories (10)"]
        B10["calendar (912)"]
    end

    subgraph SILVER["Silver Layer (Conformed & Validated)"]
        S1["sales (56,046)<br/>unionByName + SalesOrderLineKey"]
        S2["customers (18,148)<br/>Windows-1252 + DQ Flags"]
        S3["products (293)"]
        S4["product_categories (4)"]
        S5["product_subcategories (37)"]
        S6["returns (1,809)<br/>Duplicates Preserved"]
        S7["territories (10)"]
        S8["calendar (912)<br/>21 Date Attributes"]
    end

    subgraph GOLD["Gold Layer (Star Schema)"]
        G1["dim_customer (SCD Type 2)"]
        G2["dim_product (Flattened Hierarchy)"]
        G3["dim_territory"]
        G4["dim_date"]
        G5["fact_sales (56,046)"]
        G6["fact_returns (1,809)"]
    end

    B1 & B2 & B3 --> S1
    B4 --> S2
    B5 --> S3
    B6 --> S4
    B7 --> S5
    B8 --> S6
    B9 --> S7
    B10 --> S8

    S2 --> G1
    S3 & S4 & S5 --> G2
    S7 --> G3
    S8 --> G4
    S1 & G1 & G2 & G3 & G4 --> G5
    S6 & G2 & G3 & G4 --> G6
```

## Layer Responsibilities

| Layer | Schema | Write Strategy (Automation) | Key Guarantees |
|---|---|---|---|
| **Bronze** | `adventureworks.bronze` | Snapshot diff (`exceptAll`); `CREATE` or `overwrite` only when changed; `UNCHANGED` skips write. | Schema preserved as `STRING`; `FAILFAST` CSV parsing; `\ufffd` encoding check; tracking columns (`_ingestion_date`, `_source_file`, `_batch_id`). |
| **Silver** | `adventureworks.silver` | Pre-write validation (`preflight()`) followed by atomic per-table `overwrite`. | Explicit `try_cast` / `try_to_timestamp`; standardized categories & booleans; 9 FK checks; Bronze-to-Silver count reconciliation (77,259 total across 8 tables). |
| **Gold** | `adventureworks.gold` | `dim_customer` via atomic SCD Type 2 `MERGE`; remaining 3 dims and 2 facts via validated `overwrite`. | Star schema grain integrity; `CustomerSK` temporal linkage; catalog-price financial measures; 23 post-write automated checks. |
| **Audit** | `adventureworks.audit` | `append` (`ingestion_log`, `bronze_refresh_log`) and `MERGE` (`silver_validation_log`, `gold_validation_log`). | Run-level traceability by `run_id` / `validation_run_id` and pass/fail status gating. |
