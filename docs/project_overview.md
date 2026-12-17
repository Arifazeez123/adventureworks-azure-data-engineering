# Project Overview

## Executive Summary
**AdventureWorks Analytics** is an end-to-end batch retail analytics lakehouse built on **Microsoft Azure**, **Azure Data Lake Storage Gen2**, **Azure Databricks**, **Unity Catalog**, **Delta Lake**, and **Power BI Desktop**. The pipeline ingests 10 raw AdventureWorks CSV files, enforces schema typing, character-encoding repair, and referential integrity in Silver, builds a conformed star schema with **Slowly Changing Dimension Type 2 (SCD Type 2)** customer history in Gold, validates all outputs through **23 automated data quality checks**, and serves interactive executive and operational dashboards via a **Databricks SQL Warehouse**.

## Business Problem
Retail stakeholders needed a unified, trustworthy analytics platform across the **January 2015 to June 2017** reporting period (`2015-01-01` to `2017-06-30`), covering sales transactions, product returns, product hierarchies, sales territories, and customer demographics. Raw exports arrived as separate annual CSVs with untyped string columns, inconsistent categorical codes, currency formatting (`$`, `,`), character-encoding corruption in customer names/emails, and no historical attribute tracking or automated reconciliation.

## Objectives
1. **Governed Cloud Lakehouse**: Implement Unity Catalog (`adventureworks`) backed by ADLS Gen2 with Managed Identity and RBAC (no storage keys).
2. **Medallion Refinement**: Separate raw preservation (`bronze`), cleansing/standardization (`silver`), and star-schema modelling (`gold`).
3. **Historical Customer Tracking**: Track changes across 12 customer attributes via SHA-256 `RowHash` and atomic SCD Type 2 `MERGE INTO`.
4. **Automated Orchestration & Quality Gating**: Refactor exploratory notebooks into 5 parameterised Serverless Databricks Job tasks (`preview` / `apply`) with persistent Delta audit logs.
5. **Verified BI Serving**: Deliver a 5-page Power BI semantic model reconciled end-to-end against Gold SQL totals.

## Scope & Boundaries
- **Implemented**: Batch snapshot processing, Delta Lake ACID tables, Unity Catalog governance, 5-task Lakeflow Job orchestration, 23 automated Gold checks, and 5-page Power BI reporting.
- **Not Implemented (Proposed Future Enhancements)**: Streaming / Auto Loader, CDC / incremental watermarks, Delta Live Tables (DLT), Terraform IaC, CI/CD, and scheduled production triggers.
- **Execution Verification**: Validated end-to-end across two `preview` runs and one full `apply` run (`8m 54s`) with 23/23 Gold quality checks passing.
