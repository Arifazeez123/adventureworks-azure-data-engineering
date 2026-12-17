# AdventureWorks End-to-End Azure Data Engineering Pipeline

![Microsoft Azure](https://img.shields.io/badge/Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS_Gen2-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

An end-to-end batch retail analytics lakehouse built on **Microsoft Azure**, **ADLS Gen2**, **Azure Databricks (Serverless)**, **Unity Catalog**, **Delta Lake**, and **Power BI Desktop**, transforming AdventureWorks retail data (**January 2015 to June 2017**) into a governed star schema with **Slowly Changing Dimension Type 2** history, automated quality gating, and executive BI dashboards.

---

## Project Highlights

- **10** source CSV datasets ingested via metadata-driven PySpark
- **10** Bronze Managed Delta tables with raw schema preservation & lineage
- **8** Silver Managed Delta tables with encoding repair & referential checks
- **6** Gold Managed Delta tables modeled as a conformed star schema
- **4** audit tables tracking ingestion, refresh, and validation gates
- **56,046** sales order lines (`$24.91M` revenue, `41.97%` gross margin)
- **23** automated Gold quality checks (`23/23` passed, `0` failed)
- **5** orchestrated Databricks workflow tasks (`preview` / `apply` modes)
- **5** Power BI dashboard pages reconciled end-to-end with Gold SQL

---

## Project Overview

Raw retail extracts arrived across 10 untyped CSV files spanning **January 2015 to June 2017**—split across three annual sales exports, mixed encodings (`Windows-1252` in customer records), currency-formatted text, inconsistent categorical codes, and unlinked product hierarchies.

### Objectives
- Provision a governed lakehouse using **Unity Catalog** (`adventureworks`), **ADLS Gen2**, **Managed Identity**, and **Azure RBAC**.
- Implement **Bronze → Silver → Gold** Delta Lake layers with full batch auditability (`adventureworks.audit`).
- Track historical customer changes via **SCD Type 2** (`RowHash` + atomic Delta `MERGE INTO`).
- Orchestrate **5 parameterised Databricks Workflow tasks** and serve KPIs to **Power BI Desktop** via a **Databricks SQL Warehouse**.

Further reading: [Project Overview](docs/project_overview.md) | [Infrastructure Setup](docs/infrastructure_setup.md)

---

## Technology Stack

| Layer | Technologies |
|---|---|
| **Cloud & Security** | Microsoft Azure, Resource Group, ADLS Gen2, Databricks Access Connector, Managed Identity, Azure RBAC |
| **Governance & Storage** | Unity Catalog (`adventureworks`: `bronze`, `silver`, `gold`, `audit`), Storage Credentials, External Locations, Managed Delta Tables |
| **Compute & Processing** | Azure Databricks Serverless Compute, PySpark, Spark SQL, Python |
| **Orchestration** | Databricks Jobs / Workflows (`AdventureWorks_End_To_End_Pipeline`) |
| **Serving & BI** | Databricks SQL Warehouse, Power BI Desktop (Import mode), DAX |

---

## Architecture

### End-to-End Lakehouse Architecture

```mermaid
flowchart LR
    subgraph SRC["Source Layer"]
        CSV["10 AdventureWorks CSVs<br/>(UTF-8 + Windows-1252)"]
    end

    subgraph AZ["Azure Storage & Governance"]
        ADLS["ADLS Gen2 Storage"]
        IAM["Managed Identity +<br/>Access Connector + RBAC"]
        UC["Unity Catalog<br/>(adventureworks)"]
    end

    subgraph DBX["Azure Databricks Serverless Pipeline"]
        B["01_Bronze_Refresh<br/>10 Delta Tables"]
        S["02_Silver_Refresh<br/>8 Delta Tables"]
        GD["03_Gold_Dimensions<br/>4 Dimensions + SCD2"]
        GF["04_Gold_Facts<br/>2 Fact Tables"]
        GV["05_Gold_Validation<br/>23 Automated Checks"]
        AUD["adventureworks.audit<br/>4 Audit Delta Tables"]
    end

    subgraph BI["Serving & BI"]
        SQLW["Databricks SQL Warehouse"]
        PBI["Power BI Desktop<br/>(Import Mode, 5 Pages)"]
    end

    CSV --> ADLS
    IAM -.->|"Storage Credential &<br/>External Location"| ADLS
    ADLS --> B --> S --> GD --> GF --> GV
    B -.-> AUD
    S -.-> AUD
    GV -.-> AUD
    UC --- DBX
    GF --> SQLW --> PBI
```

Deep dive: [System Architecture](architecture/system_architecture.md) | [End-to-End Data Flow](architecture/data_flow.md)

### Medallion Architecture

```mermaid
flowchart TB
    subgraph BRONZE["Bronze Layer (adventureworks.bronze)"]
        B_SALES["sales_2015 (2,630)<br/>sales_2016 (23,935)<br/>sales_2017 (29,481)"]
        B_CUST["customers (18,148)"]
        B_PROD["products (293)<br/>product_categories (4)<br/>product_subcategories (37)"]
        B_OTH["returns (1,809)<br/>territories (10)<br/>calendar (912)"]
    end

    subgraph SILVER["Silver Layer (adventureworks.silver)"]
        S_SALES["sales (56,046)<br/>unionByName + SalesOrderLineKey"]
        S_CUST["customers (18,148)<br/>Windows-1252 + DQ Flags"]
        S_PROD["products (293) +<br/>categories (4) + subcategories (37)"]
        S_OTH["returns (1,809) +<br/>territories (10) + calendar (912)"]
    end

    subgraph GOLD["Gold Layer (adventureworks.gold)"]
        G_DIMS["dim_customer (SCD Type 2)<br/>dim_product | dim_territory | dim_date"]
        G_FACTS["fact_sales (56,046)<br/>fact_returns (1,809)"]
    end

    B_SALES --> S_SALES
    B_CUST --> S_CUST
    B_PROD --> S_PROD
    B_OTH --> S_OTH
    S_CUST & S_PROD & S_OTH --> G_DIMS
    S_SALES & S_OTH & G_DIMS --> G_FACTS
```

Deep dive: [Medallion Architecture](architecture/medallion_architecture.md)

---

## Medallion Pipeline Summary

- **Dataset (`January 2015 – June 2017`)**: 10 CSV files covering 912 continuous calendar days (`2015-01-01` to `2017-06-30`), `56,046` sales order lines, `1,809` return occurrences, `18,148` customers, `293` products, and `10` territories. See [Sample Data Guide](sample_data/README.md) and [Data Dictionary](docs/data_dictionary.md).
- **Bronze Layer ([`docs/bronze_layer.md`](docs/bronze_layer.md))**: Metadata-driven ingestion preserving raw strings (`inferSchema=False`) with `_ingestion_date`, `_source_file`, and `_batch_id`, `Windows-1252` handling for customers, `FAILFAST` parsing, and bidirectional `exceptAll` snapshot diffing.
- **Silver Layer ([`docs/silver_layer.md`](docs/silver_layer.md))**: Combines 2015–2017 sales via `unionByName`, repairs 90 customer encoding records, standardizes types/categories, preserves duplicate-sensitive returns, and enforces pre-write table + 9 FK checks (**8/8** Bronze-to-Silver reconciliations passed).
- **Gold Layer ([`docs/gold_layer.md`](docs/gold_layer.md))**: Builds 4 dimensions (flattened `dim_product` hierarchy + SCD Type 2 `dim_customer`) and 2 fact tables (`fact_sales`, `fact_returns`) using catalog `ProductPrice` and `ProductCost` (with `Estimated*` return financials).

### Dimensional Model (Star Schema)

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : "CustomerSK"
    dim_product ||--o{ fact_sales : "ProductKey"
    dim_territory ||--o{ fact_sales : "TerritoryKey"
    dim_date ||--o{ fact_sales : "OrderDateKey -> DateKey"

    dim_product ||--o{ fact_returns : "ProductKey"
    dim_territory ||--o{ fact_returns : "TerritoryKey"
    dim_date ||--o{ fact_returns : "ReturnDateKey -> DateKey"

    dim_customer {
        string CustomerSK PK
        int CustomerKey
        string FullName
        string IncomeGroup
        string RowHash
        timestamp EffectiveFrom
        timestamp EffectiveTo
        boolean IsCurrent
    }
    dim_product {
        int ProductKey PK
        string CategoryName
        string SubcategoryName
        decimal ProductCost
        decimal ProductPrice
        decimal UnitProfit
    }
    dim_territory {
        int TerritoryKey PK
        string Region
        string Country
        string Continent
    }
    dim_date {
        int DateKey PK
        date Date
        int Year
        string MonthName
    }
    fact_sales {
        string SalesOrderLineKey PK
        string CustomerSK FK
        int ProductKey FK
        int TerritoryKey FK
        int OrderDateKey FK
        int OrderQuantity
        decimal SalesAmount
        decimal GrossProfit
    }
    fact_returns {
        int ProductKey FK
        int TerritoryKey FK
        int ReturnDateKey FK
        int ReturnQuantity
        decimal EstimatedReturnAmount
    }
```

Deep dive: [Star Schema Design](architecture/star_schema.md)

### SCD Type 2 (`dim_customer`)

Customer history across 12 attributes is tracked via a SHA-256 `RowHash`, surrogate version keys (`CustomerSK`), and a single atomic Delta `MERGE INTO`. `fact_sales` joins `dim_customer` using an as-of UTC date lookup so January 2015–June 2017 orders map cleanly to the earliest known snapshot (`_version == 1`).

```mermaid
flowchart TD
    A["Silver Customers + Derived Segments"] --> B["SHA-256 RowHash over 12 SCD Columns"]
    B --> C["Compare vs Active dim_customer"]
    C --> D["Stage 1: All Rows with MergeKey = CustomerKey<br/>Stage 2: Changed Rows with MergeKey = NULL"]
    D --> E["Atomic Delta MERGE INTO dim_customer"]
    E -->|"WHEN MATCHED & RowHash Differs"| F["Expire Old Version<br/>IsCurrent = false, EffectiveTo = EffectiveFrom"]
    E -->|"WHEN NOT MATCHED"| G["Insert Active Version<br/>IsCurrent = true, EffectiveTo = NULL"]
    F & G --> H["Window Check: invalid_history == 0"]
```

Deep dive: [SCD Type 2 Implementation](docs/scd_type_2.md)

---

## Orchestration & Data Quality

The pipeline runs as a 5-task **Databricks Lakeflow Job** (`AdventureWorks_End_To_End_Pipeline`) on Serverless Compute with `mode` (`preview`/`apply`) and `run_id` (`{{job.run_id}}`) parameters, completing a full `apply` run in **8m 54s**.

```mermaid
flowchart LR
    T1["01_Bronze_Refresh"] -->|ALL_SUCCESS| T2["02_Silver_Refresh"]
    T2 -->|ALL_SUCCESS| T3["03_Gold_Dimensions"]
    T3 -->|ALL_SUCCESS| T4["04_Gold_Facts"]
    T4 -->|ALL_SUCCESS| T5["05_Gold_Validation"]
```

| Audit / Quality Component | Scope & Outcome | Details |
|---|---|---|
| `adventureworks.audit` (4 Tables) | `ingestion_log`, `bronze_refresh_log`, `silver_validation_log`, `gold_validation_log` | [Audit Framework](data_quality/audit_framework.md) |
| **Gold Validation Suite** | **23/23 Passed, 0 Failed** (`6 ROW_COUNT`, `7 FOREIGN_KEY`, `5 KEY`, `1 HISTORY`, `2 QUANTITY`, `2 FINANCIAL`) | [Validation Framework](data_quality/validation_framework.md) \| [Results](data_quality/validation_results.md) |
| **Workflow Configuration** | Exported YAML & JSON definitions + execution guide | [Orchestration Guide](orchestration/README.md) \| [Workflow Docs](docs/orchestration.md) |

---

## Power BI Dashboards & Key Metrics

Power BI Desktop connects to `adventureworks.gold` via the Databricks SQL Warehouse in **Import mode** across 6 tables and 7 active single-direction `1:*` relationships ([Semantic Model & DAX](powerbi/README.md) | [DAX Measures](powerbi/dax/measures.dax) | [Business Insights](docs/business_insights.md)).

| Metric | Validated Value | Metric | Validated Value |
|---|---:|---|---:|
| **Total Revenue** | `$24,914,586.82` | **Total Units Returned** | `1,828` |
| **Total Cost** | `$14,456,871.39` | **Return Rate** | `2.17%` |
| **Gross Profit** | `$10,457,715.43` | **Estimated Return Value** | `$765,277.84` |
| **Profit Margin** | `41.97%` | **Active Customers** | `17,416` |
| **Total Orders / Lines** | `25,164` / `56,046` | **Repeat Customer Rate** | `33.63%` |
| **Total Units Sold** | `84,174` | **Products Total / Sold** | `293` / `130` |

### 1. Executive Overview
![Executive Overview](powerbi/screenshots/01_executive_overview.png)

### 2. Product Analysis
![Product Analysis](powerbi/screenshots/02_product_analysis.jpg)

### 3. Customer Analysis
![Customer Analysis](powerbi/screenshots/03_customer_analysis.jpg)

### 4. Geographic Analysis
![Geographic Analysis](powerbi/screenshots/04_geographic_analysis.jpg)

### 5. Returns Analysis
![Returns Analysis](powerbi/screenshots/05_returns_analysis.jpg)

---

## Engineering Challenges & Solutions

- **90 Corrupted Customer Records**: Fixed `Windows-1252` encoding mismatch via Delta `MERGE` and enforced `windows-1252` + `\ufffd` abort checks in Bronze refresh.
- **Unicode Email Validation**: Upgraded regex to `\p{L}\p{N}` classes so international names pass Silver quality checks.
- **Duplicate-Sensitive Returns**: Used bidirectional `exceptAll` in Bronze and preserved all `1,809` return occurrences in Silver/Gold.
- **Atomic SCD2 & Pre-Tracking Orders**: Combined expiry/insert in one `MERGE INTO` and joined 2015–2017 sales via as-of UTC date lookup.

Full details: [Challenges & Solutions](docs/challenges_and_solutions.md)

---

## Project Structure

```text
adventureworks-azure-data-engineering/
├── README.md
├── .gitignore
├── requirements.txt
├── architecture/                   # System, Medallion, Star Schema & Data Flow docs
├── automation/                     # 5 modular Lakeflow Job notebooks (01..05)
├── data_quality/                   # Validation framework, 23-check results & audit docs
├── docs/                           # Technical layer guides, data dictionary & setup
├── notebooks/                      # Original exploratory notebooks (00_setup..03_gold)
├── orchestration/                  # Databricks Job YAML & JSON configs + guide
├── powerbi/                        # 5 dashboard screenshots, model view, DAX & guide
├── sample_data/                    # Source CSV schema & encoding guide
├── sql/                            # Standalone SQL validation, reconciliation & KPI scripts
└── tests/                          # Local repository QA & sanitization checks
```

---

## Setup, Limitations & Future Enhancements

- **Setup Guide**: Follow [`docs/setup_guide.md`](docs/setup_guide.md) to configure ADLS Gen2, Unity Catalog, Databricks Jobs, and Power BI.
- **Limitations**: Snapshot-based batch refresh (not CDC/streaming), catalog-price financial valuation, no customer ID on returns, and manual job triggering.
- **Future Enhancements**: Auto Loader (`cloudFiles`), Delta Change Data Feed / incremental watermarks, `dim_product` price-history SCD2, Delta Live Tables expectations, Terraform + CI/CD, and Spark `pytest` unit tests. See [`docs/future_improvements.md`](docs/future_improvements.md).

---

## Author

**Muhammed Arif**  
B.Tech in Artificial Intelligence and Data Science | Aspiring Junior Data Engineer
