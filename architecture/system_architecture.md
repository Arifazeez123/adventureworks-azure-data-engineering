# System Architecture

The **AdventureWorks Analytics Lakehouse** implements a batch Medallion Architecture on Microsoft Azure, separating cloud object storage (ADLS Gen2), governed metadata and tables (Unity Catalog + Delta Lake), serverless PySpark/SQL compute (Azure Databricks), automated orchestration (Databricks Lakeflow Jobs), and semantic analytics (Power BI Desktop).

## End-to-End Architecture Diagram

```mermaid
flowchart LR
    subgraph SRC["Source Layer"]
        CSV["10 Raw CSV Files<br/>(UTF-8 + Windows-1252)"]
    end

    subgraph AZ["Azure Storage & Governance"]
        ADLS["ADLS Gen2<br/>(abfss://transform@storage)"]
        RBAC["Managed Identity +<br/>Access Connector + RBAC"]
        UC["Unity Catalog<br/>Catalog: adventureworks"]
    end

    subgraph DBX["Azure Databricks Serverless Lakehouse"]
        B["01_Bronze_Refresh<br/>10 Delta Tables (bronze.*)"]
        S["02_Silver_Refresh<br/>8 Delta Tables (silver.*)"]
        GD["03_Gold_Dimensions<br/>4 Dimensions + SCD2 (gold.*)"]
        GF["04_Gold_Facts<br/>2 Fact Tables (gold.*)"]
        GV["05_Gold_Validation<br/>23 Automated Checks"]
        AUD["Audit Schema (audit.*)<br/>4 Delta Audit Log Tables"]
    end

    subgraph BI["Serving & Business Intelligence"]
        SQLW["Databricks SQL Warehouse"]
        PBI["Power BI Desktop<br/>(Import Mode, 7 Relationships)"]
        RPT["5-Page Executive &<br/>Analytical Dashboards"]
    end

    CSV --> ADLS
    RBAC -.->|Storage Credential &<br/>External Location| ADLS
    ADLS --> B
    B --> S --> GD --> GF --> GV
    B -.-> AUD
    S -.-> AUD
    GV -.-> AUD
    UC --- DBX
    GF --> SQLW --> PBI --> RPT
```

## Azure Infrastructure Components

| Component | Role in Architecture |
|---|---|
| **Azure Resource Group** | Logical boundary grouping storage, Databricks workspace, and access connector resources. |
| **Azure Data Lake Storage Gen2 (ADLS Gen2)** | Stores the 10 raw source CSVs (`transform` container) and acts as the managed storage root for the `adventureworks` Unity Catalog. |
| **Azure Databricks Access Connector & Managed Identity** | Passwordless authentication bridge enabling Unity Catalog to access ADLS Gen2 via Azure RBAC without storage account keys. |
| **Unity Catalog (`adventureworks`)** | Central governance layer managing **Storage Credentials**, **External Locations**, and four schemas (`bronze`, `silver`, `gold`, `audit`) of **Managed Delta Tables**. |
| **Databricks Serverless Compute** | Runs all five orchestrated notebook tasks (`environment_version: "6"`) without manual cluster provisioning. |
| **Databricks SQL Warehouse** | Serves governed Gold tables (`adventureworks.gold.*`) to SQL queries and Power BI Desktop via Import mode. |

## Unity Catalog Layout

| Schema | Objects | Purpose |
|---|---|---|
| `adventureworks.bronze` | 10 Managed Delta Tables | Raw string-typed source snapshots with `_ingestion_date`, `_source_file`, `_batch_id`. |
| `adventureworks.silver` | 8 Managed Delta Tables | Cleansed, typed, standardized, and referentially validated tables. |
| `adventureworks.gold` | 6 Managed Delta Tables | 4 Dimensions (`dim_customer`, `dim_product`, `dim_date`, `dim_territory`) and 2 Facts (`fact_sales`, `fact_returns`). |
| `adventureworks.audit` | 4 Audit Log Tables | `ingestion_log`, `bronze_refresh_log`, `silver_validation_log`, `gold_validation_log` (plus development SCD test table `dim_customer_scd_test`). |
